use super::*;

impl Store {
    /// Scan uses a supplied clock for deterministic scheduling and restart tests.
    pub async fn tickCrons(&self, now: u64) -> Result<()> {
        let now = i64::try_from(now)
            .map_err(|_| Fault::new("cron.time", "Timestamp exceeds storage bounds"))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let expired=sqlx::query("SELECT * FROM SessionCrons WHERE State IN ('scheduled','missed','blocked') AND ExpiresMs>0 AND ExpiresMs<=?")
            .bind(now).fetch_all(&mut **transaction).await.map_err(database)?;
        for row in expired {
            let (id, session): (String, String) = (row.get("Id"), row.get("SessionId"));
            sqlx::query("UPDATE SessionCrons SET State='expired',NextMs=NULL WHERE Id=?")
                .bind(&id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            stateEvent(&mut transaction, &session, &id, "expired").await?;
        }
        // Exclude busy owners before LIMIT so they cannot starve other Sessions.
        let rows=sqlx::query("SELECT c.* FROM SessionCrons c JOIN Sessions s ON s.Id=c.SessionId WHERE c.State='scheduled' AND c.NextMs<=? AND s.State='active' AND NOT EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=s.Id AND r.State IN ('queued','running','awaitingPermission')) AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id) AND NOT EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='pending' AND json_extract(i.Source,'$.taskId')=c.Id) AND (SELECT COUNT(*) FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='pending')<100 ORDER BY c.NextMs,c.Ordinal LIMIT 100")
            .bind(now).fetch_all(&mut **transaction).await.map_err(database)?;
        for row in rows {
            let (id, session): (String, String) = (row.get("Id"), row.get("SessionId"));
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
            sqlx::query("UPDATE SessionCrons SET State='blocked',Error=? WHERE Id=?")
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
        ValidateDocument("SessionCronDecision", &json!(request))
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
        let state: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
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
            sqlx::query("UPDATE SessionCrons SET State='deleted',NextMs=NULL WHERE Id=?")
                .bind(task)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            stateEvent(&mut transaction, session, task, "deleted").await?;
        }
        sqlx::query("UPDATE SessionCrons SET Decision=? WHERE Id=?")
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
    if task.timezoneDatabaseVersion != Calendar::TZDB_VERSION {
        return Err(Fault::new(
            "cron.timezoneChanged",
            "Timezone database changed; review and recreate task",
        ));
    }
    let nominal = task
        .nextDueUnixMs
        .ok_or_else(|| Fault::new("cron.stateConflict", "Task has no pending occurrence"))?;
    let next = if task.recurring {
        Calendar::next(&task.request.cron, &task.request.timezone, &task.fold, now)?
    } else {
        None
    };
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='pending'",
    )
    .bind(&task.sessionId)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if count >= crate::Limits::SESSION_PENDING_INPUTS {
        return Err(crate::Inputs::capacity());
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
    sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Source,Actor,Authority,AdmittedAccess) SELECT ?,?,?,?,'pending',?,?,Authority,AdmittedAccess FROM SessionCrons WHERE Id=?")
        .bind(&input).bind(&task.sessionId).bind(format!("cron:{}:{nominal}",task.id)).bind(encode(&request)?).bind(encode(&source)?).bind(encode(&ExecutionActor::Host(HostActor {kind:"host".into(),task:"sessionCron".into()}))?).bind(&task.id)
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query("INSERT INTO SessionCronFires(Id,SessionId,TaskId,NominalMs,AcceptedMs,InputId) VALUES(?,?,?,?,?,?)")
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
                    ArmillaryCore::Calendar::HORIZON_DAYS
                ),
            )),
        )
    };
    sqlx::query(
        "UPDATE SessionCrons SET State=?,NextMs=?,LastFiredMs=?,LastInputId=?,Error=? WHERE Id=?",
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
