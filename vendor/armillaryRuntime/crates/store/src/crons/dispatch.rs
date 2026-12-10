use super::*;

impl Store {
    /// Scan uses a supplied clock for deterministic scheduling and restart tests.
    pub async fn tickCrons(&self, now: u64) -> Result<()> {
        let now = i64::try_from(now)
            .map_err(|_| Fault::new("cron.time", "Timestamp exceeds storage bounds"))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let expired=sqlx::query("SELECT * FROM sessionCrons WHERE state IN ('scheduled','missed','blocked') AND expiresMs>0 AND expiresMs<=?")
            .bind(now).fetch_all(&mut **transaction).await.map_err(database)?;
        for row in expired {
            let (id, session): (String, String) = (row.get("id"), row.get("sessionId"));
            sqlx::query("UPDATE sessionCrons SET state='expired',nextMs=NULL WHERE id=?")
                .bind(&id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            stateEvent(&mut transaction, &session, &id, "expired").await?;
        }
        // Exclude busy owners before LIMIT so they cannot starve other Sessions.
        let rows=sqlx::query("SELECT c.* FROM sessionCrons c JOIN sessions s ON s.id=c.sessionId WHERE c.state='scheduled' AND c.nextMs<=? AND s.state='active' AND NOT EXISTS(SELECT 1 FROM runs r WHERE r.sessionId=s.id AND r.state IN ('queued','running','awaitingPermission')) AND NOT EXISTS(SELECT 1 FROM inputQueueBlocks b WHERE b.sessionId=s.id) AND NOT EXISTS(SELECT 1 FROM sessionInputs i WHERE i.sessionId=s.id AND i.state='pending' AND json_extract(i.source,'$.taskId')=c.id) AND (SELECT COUNT(*) FROM sessionInputs i WHERE i.sessionId=s.id AND i.state='pending')<100 ORDER BY c.nextMs,c.ordinal LIMIT 100")
            .bind(now).fetch_all(&mut **transaction).await.map_err(database)?;
        for row in rows {
            let (id, session): (String, String) = (row.get("id"), row.get("sessionId"));
            // Each task is decided alone: one whose record cannot be read is
            // blocked with that fault and the remaining tasks still fire.
            let blocked = match rowView(&row) {
                Err(unreadable) => unreadable,
                Ok(task) => match fireTransaction(&mut transaction, &task, now as u64).await {
                    Ok(()) => continue,
                    Err(error) if error.code == "input.capacity" => continue,
                    Err(error) if error.code.starts_with("storage.") => return Err(error),
                    Err(error) => error,
                },
            };
            sqlx::query("UPDATE sessionCrons SET state='blocked',error=? WHERE id=?")
                .bind(encode(&blocked.errorInfo(&id))?)
                .bind(&id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            stateEvent(&mut transaction, &session, &id, "blocked").await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn decideCron(
        &self,
        session: &str,
        task: &str,
        request: &SessionCronDecision,
        now: u64,
    ) -> Result<SessionCronView> {
        validate("SessionCronDecision", &json!(request))
            .map_err(|error| Fault::new("cron.decision", error))?;
        let guard = self.write.lock().await;
        let view = self.cron(session, task).await?;
        if let Some(decision) = &view.decision {
            if decision == &request.action {
                return Ok(view);
            }
            return Err(Fault::new(
                "cron.decisionConflict",
                "Task already has another review decision",
            ));
        }
        if view.state != "missed" {
            return Err(Fault::new(
                "cron.stateConflict",
                "Only missed one-shot tasks accept review",
            ));
        }
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        let state: String = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
            .bind(session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if !matches!(state.as_str(), "active" | "paused" | "pausing") {
            return Err(Fault::new("session.notActive", "Owner Session is closed"));
        }
        if view.expiresAtUnixMs != 0 && view.expiresAtUnixMs <= now {
            return Err(Fault::new("cron.expired", "Task has expired"));
        }
        if request.action == "run" {
            fireTransaction(&mut transaction, &view, now).await?;
        } else {
            sqlx::query("UPDATE sessionCrons SET state='deleted',nextMs=NULL WHERE id=?")
                .bind(task)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            stateEvent(&mut transaction, session, task, "deleted").await?;
        }
        sqlx::query("UPDATE sessionCrons SET decision=? WHERE id=?")
            .bind(&request.action)
            .bind(task)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.cron(session, task).await
    }
}
async fn fireTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    task: &SessionCronView,
    now: u64,
) -> Result<()> {
    if task.timezoneDatabaseVersion != calendar::TZDB_VERSION {
        return Err(Fault::new(
            "cron.timezoneChanged",
            "Timezone database changed; review and recreate task",
        ));
    }
    let nominal = task
        .nextDueUnixMs
        .ok_or_else(|| Fault::new("cron.stateConflict", "Task has no pending occurrence"))?;
    let next = if task.recurring {
        calendar::next(&task.request.cron, &task.request.timezone, &task.fold, now)?
    } else {
        None
    };
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sessionInputs WHERE sessionId=? AND state='pending'",
    )
    .bind(&task.sessionId)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if count >= crate::limits::SESSION_PENDING_INPUTS {
        return Err(crate::inputs::capacity());
    }
    let input = id();
    let request = SessionInputRequest {
        skill: task.request.skill.clone(),
        input: task.request.prompt.clone(),
        attachments: None,
        priority: InputPriority::Later,
        compactionWindow: None,
        whenOnline: None,
    };
    let source = InputSource {
        kind: "sessionCron".into(),
        taskId: task.id.clone(),
        nominalUnixMs: nominal,
    };
    sqlx::query("INSERT INTO sessionInputs(id,sessionId,idemKey,request,state,source,actor,authority,admittedAccess) SELECT ?,?,?,?,'pending',?,?,authority,admittedAccess FROM sessionCrons WHERE id=?")
        .bind(&input).bind(&task.sessionId).bind(format!("cron:{}:{nominal}",task.id)).bind(encode(&request)?).bind(encode(&source)?).bind(encode(&ExecutionActor::Host(HostActor {kind:"host".into(),task:"sessionCron".into()}))?).bind(&task.id)
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query("INSERT INTO sessionCronFires(id,sessionId,taskId,nominalMs,acceptedMs,inputId) VALUES(?,?,?,?,?,?)")
        .bind(id()).bind(&task.sessionId).bind(&task.id).bind(nominal as i64).bind(now as i64).bind(&input).execute(&mut **transaction).await.map_err(database)?;
    let (state, error) = if !task.recurring {
        ("completed", None)
    } else if next.is_some() {
        ("scheduled", None)
    } else {
        (
            "blocked",
            Some(Fault::new(
                "cron.noMatch",
                format!(
                    "No next match within {} elapsed days",
                    armillaryCore::calendar::HORIZON_DAYS
                ),
            )),
        )
    };
    sqlx::query(
        "UPDATE sessionCrons SET state=?,nextMs=?,lastFiredMs=?,lastInputId=?,error=? WHERE id=?",
    )
    .bind(state)
    .bind(next.map(|value| value as i64))
    .bind(now as i64)
    .bind(&input)
    .bind(
        error
            .as_ref()
            .map(|error| encode(&error.errorInfo(&task.id)))
            .transpose()?,
    )
    .bind(&task.id)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    eventTransaction(
        transaction,
        &task.sessionId,
        None,
        None,
        "extension.input.accepted",
        json!({"inputId":input,"priority":"later","source":source}),
    )
    .await?;
    stateEvent(transaction, &task.sessionId, &task.id, state).await
}
