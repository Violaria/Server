use super::*;
use armillaryCore::{calendar, sessionCron};
mod dispatch;
mod recovery;

fn rowView(row: &SqliteRow) -> Result<SessionCronView> {
    Ok(SessionCronView {
        id: row.get("id"),
        sessionId: row.get("sessionId"),
        request: decode(&row.get::<String, _>("request"))?,
        state: row.get("state"),
        recurring: row.get::<i64, _>("recurring") != 0,
        durable: row.get::<i64, _>("durable") != 0,
        fold: row.get("fold"),
        expiresAtUnixMs: row.get::<i64, _>("expiresMs") as u64,
        createdAtUnixMs: row.get::<i64, _>("createdMs") as u64,
        timezoneDatabaseVersion: row.get("tzdbVersion"),
        nextDueUnixMs: row
            .get::<Option<i64>, _>("nextMs")
            .map(|number| number as u64),
        lastFiredAtUnixMs: row
            .get::<Option<i64>, _>("lastFiredMs")
            .map(|number| number as u64),
        lastInputId: row.get("lastInputId"),
        decision: row.get("decision"),
        error: row
            .get::<Option<String>, _>("error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
async fn stateEvent(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    task: &str,
    state: &str,
) -> Result<()> {
    eventTransaction(
        transaction,
        session,
        None,
        None,
        "extension.cron.state",
        json!({"taskId":task,"state":state}),
    )
    .await
}
impl Store {
    pub async fn cron(&self, session: &str, task: &str) -> Result<SessionCronView> {
        let row = sqlx::query("SELECT * FROM sessionCrons WHERE sessionId=? AND id=?")
            .bind(session)
            .bind(task)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("cron.notFound", "Task does not exist in this Session"))?;
        rowView(&row)
    }
    pub async fn crons(&self, session: &str) -> Result<SessionCronList> {
        self.session(session).await?;
        let items=sqlx::query("SELECT * FROM sessionCrons WHERE sessionId=? AND state IN ('scheduled','missed','blocked') ORDER BY ordinal")
            .bind(session).fetch_all(&self.pool).await.map_err(database)?.iter().map(rowView).collect::<Result<_>>()?;
        let recent=sqlx::query("SELECT * FROM sessionCrons WHERE sessionId=? AND state NOT IN ('scheduled','missed','blocked') ORDER BY ordinal DESC LIMIT 50")
            .bind(session).fetch_all(&self.pool).await.map_err(database)?.iter().map(rowView).collect::<Result<_>>()?;
        Ok(SessionCronList { items, recent })
    }
    pub async fn lookupCron(
        &self,
        session: &str,
        key: &str,
        request: &SessionCronRequest,
    ) -> Result<Option<SessionCronView>> {
        crate::requireIdempotencyKey(key)?;
        sqlx::query("SELECT * FROM sessionCrons WHERE sessionId=? AND idemKey=?")
            .bind(session)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .map(|row| {
                let view = rowView(&row)?;
                if &view.request != request {
                    return Err(Fault::new(
                        "idempotency.conflict",
                        "Cron key already belongs to another request",
                    ));
                }
                Ok(view)
            })
            .transpose()
    }
    pub async fn createCron(
        &self,
        session: &str,
        key: &str,
        request: &SessionCronRequest,
        now: u64,
        run: Option<&str>,
    ) -> Result<SessionCronView> {
        self.createCronFrom(session, key, request, now, run, None)
            .await
    }
    pub async fn createCronFrom(
        &self,
        session: &str,
        key: &str,
        request: &SessionCronRequest,
        now: u64,
        run: Option<&str>,
        caller: Option<&armillaryCore::principals::Caller>,
    ) -> Result<SessionCronView> {
        let guard = self.write.lock().await;
        if self.anonymousSession(session).await? {
            return Err(crate::sessionRemoval::anonymousRefusal());
        }
        if let Some(view) = self.lookupCron(session, key, request).await? {
            return Ok(view);
        }
        let snapshot = self.sessionSnapshot(session).await?;
        armillaryCore::skills::selected(
            &snapshot,
            &request.prompt,
            request.skill.as_ref(),
            session,
            true,
        )?;
        let timing = sessionCron::resolve(request, now)?;
        if timing.expires > i64::MAX as u64 {
            return Err(Fault::new("cron.time", "Expiry is outside storage bounds"));
        }
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("active" | "paused" | "pausing") => (),
            _ => {
                return Err(Fault::new(
                    "session.notActive",
                    "Session is closing or closed",
                ));
            }
        }
        if let Some(run) = run {
            activeRun(&mut transaction, session, run).await?;
        }
        let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM sessionCrons WHERE sessionId=? AND state IN ('scheduled','missed','blocked')")
            .bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
        if count >= 50 {
            return Err(Fault::new(
                "cron.capacity",
                "Session already has 50 live Cron tasks",
            ));
        }
        let (authority, access) = if let Some(run) = run {
            let row =
                sqlx::query("SELECT authority,admittedAccess FROM runs WHERE id=? AND sessionId=?")
                    .bind(run)
                    .bind(session)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            (row.get("authority"), row.get("admittedAccess"))
        } else {
            (
                caller.map(|c| encode(&c.actor())).transpose()?,
                caller.and_then(|c| c.access()).map(encode).transpose()?,
            )
        };
        let id = id();
        sqlx::query("INSERT INTO sessionCrons(id,sessionId,idemKey,request,state,recurring,durable,fold,expiresMs,createdMs,nextMs,tzdbVersion,authority,admittedAccess) VALUES(?,?,?,?,'scheduled',?,?,?,?,?,?,?,?,?)")
            .bind(&id).bind(session).bind(key).bind(encode(request)?).bind(timing.recurring).bind(timing.durable).bind(&timing.fold)
            .bind(timing.expires as i64).bind(now as i64).bind(timing.next as i64).bind(calendar::TZDB_VERSION).bind(authority).bind(access)
            .execute(&mut **transaction).await.map_err(database)?;
        stateEvent(&mut transaction, session, &id, "scheduled").await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.cron(session, &id).await
    }
    pub async fn deleteCron(
        &self,
        session: &str,
        task: &str,
        run: Option<&str>,
    ) -> Result<SessionCronView> {
        let guard = self.write.lock().await;
        let view = self.cron(session, task).await?;
        if !matches!(view.state.as_str(), "scheduled" | "missed" | "blocked") {
            return Ok(view);
        }
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        if let Some(run) = run {
            activeRun(&mut transaction, session, run).await?;
        }
        sqlx::query("UPDATE sessionCrons SET state='deleted',nextMs=NULL WHERE id=?")
            .bind(task)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        stateEvent(&mut transaction, session, task, "deleted").await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.cron(session, task).await
    }
    pub async fn cronFires(
        &self,
        session: &str,
        task: &str,
        before: Option<u64>,
    ) -> Result<SessionCronFirePage> {
        self.cron(session, task).await?;
        let before = beforeBound(before);
        let rows=sqlx::query("SELECT * FROM sessionCronFires WHERE sessionId=? AND taskId=? AND ordinal<? ORDER BY ordinal DESC LIMIT ?")
            .bind(session).bind(task).bind(before).bind(crate::limits::HISTORY_PAGE as i64 + 1).fetch_all(&self.pool).await.map_err(database)?;
        let more = rows.len() > crate::limits::HISTORY_PAGE;
        let items: Vec<SessionCronFire> = rows
            .iter()
            .take(crate::limits::HISTORY_PAGE)
            .map(|row| SessionCronFire {
                id: row.get("id"),
                sessionId: row.get("sessionId"),
                taskId: row.get("taskId"),
                nominalUnixMs: row.get::<i64, _>("nominalMs") as u64,
                acceptedAtUnixMs: row.get::<i64, _>("acceptedMs") as u64,
                inputId: row.get("inputId"),
                cursor: row.get::<i64, _>("ordinal").to_string(),
            })
            .collect();
        let before = if more {
            items.last().map(|value| value.cursor.clone())
        } else {
            None
        };
        Ok(SessionCronFirePage { items, before })
    }
}
async fn activeRun(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<()> {
    let valid:i64=sqlx::query_scalar("SELECT COUNT(*) FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? AND r.sessionId=? AND r.state='running' AND s.state='active' AND NOT EXISTS(SELECT 1 FROM runCancelIntents ci WHERE ci.runId=r.id)")
        .bind(run).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    if valid == 0 {
        return Err(Fault::new(
            "cron.ownerInactive",
            "Cron mutation requires its active main Run",
        ));
    }
    Ok(())
}
pub(super) async fn closeCronsTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<()> {
    let tasks:Vec<String>=sqlx::query_scalar("SELECT id FROM sessionCrons WHERE sessionId=? AND state IN ('scheduled','missed','blocked')")
        .bind(session).fetch_all(&mut **transaction).await.map_err(database)?;
    sqlx::query("UPDATE sessionCrons SET state='deleted',nextMs=NULL WHERE sessionId=? AND state IN ('scheduled','missed','blocked')")
        .bind(session).execute(&mut **transaction).await.map_err(database)?;
    for task in tasks {
        stateEvent(transaction, session, &task, "deleted").await?;
    }
    Ok(())
}

/// Records a cancel intent for every Run matched by `$scope` that can still
/// act: an active Run, or an interrupted or failed Run that still owns a
/// provider attempt or summary program which may be executing.
macro_rules! cancelRuns {
    ($scope:literal) => {
        concat!(
            "INSERT OR IGNORE INTO runCancelIntents(runId) SELECT id FROM runs WHERE ",
            $scope,
            "=? AND (state IN ('queued','running','awaitingPermission') OR (state IN ('interrupted','failed') AND (EXISTS(SELECT 1 FROM gatewayCalls c JOIN gatewayAttempts a ON a.callId=c.id WHERE c.ownerRun=runs.id AND a.state IN ('dispatched','streaming','uncertain')) OR EXISTS(SELECT 1 FROM summaryPrograms p WHERE p.runId=runs.id AND p.state='active'))))"
        )
    };
}

impl Store {
    /// Serialize cancellation with schedules and remote inference recovery.
    /// An interrupted/failed Run can still own a possibly executing provider job.
    pub async fn requestRunCancel(&self, run: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let view = self.run(run).await?;
        let changed = sqlx::query(cancelRuns!("id"))
            .bind(run)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        if changed.rows_affected() == 1 {
            eventTransaction(
                &mut transaction,
                &view.sessionId,
                Some(run),
                None,
                "extension.run.cancelRequested",
                json!({}),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn requestSessionRunCancel(&self, session: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query(cancelRuns!("sessionId"))
            .bind(session)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
