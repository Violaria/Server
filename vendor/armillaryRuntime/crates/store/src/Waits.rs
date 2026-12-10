//! Durable waits are scheduler checkpoints, never detached sleeping tasks.
use super::*;
use ArmillaryCore::Workflow::NodeContext;

pub(super) fn nowMs() -> Result<i64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(database)
        .and_then(|duration| i64::try_from(duration.as_millis()).map_err(database))
}
fn view(row: &SqliteRow) -> Result<WorkflowWait> {
    Ok(WorkflowWait {
        stepPath: row.get("StepPath"),
        kind: row.get("Kind"),
        state: row.get("State"),
        deadlineUnixMs: row.get::<i64, _>("DeadlineMs") as u64,
        wakeUnixMs: row
            .get::<Option<i64>, _>("WakeMs")
            .map(|value| value as u64),
        signal: row.get("Signal"),
        idempotencyKey: row.get("IdempotencyKey"),
        payload: row
            .get::<Option<String>, _>("Payload")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
async fn changed(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    job: &str,
    path: &str,
) -> Result<()> {
    eventTransaction(
        transaction,
        session,
        None,
        None,
        "extension.job.workflowWait",
        json!({"jobId":job,"stepPath":path}),
    )
    .await?;
    Ok(())
}
impl Store {
    pub async fn workflowWaits(&self, session: &str, job: &str) -> Result<Vec<WorkflowWait>> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&self.pool)
                .await
                .map_err(database)?;
        if !exists {
            return Err(Fault::new(
                "job.notFound",
                "Job is absent or belongs to another Session",
            ));
        }
        sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? ORDER BY StepPath")
            .bind(job)
            .fetch_all(&self.pool)
            .await
            .map_err(database)?
            .iter()
            .map(view)
            .collect()
    }
    pub async fn workflowScopeRemaining(
        &self,
        job: &str,
        path: &str,
        seconds: u64,
    ) -> Result<Duration> {
        if path.is_empty() {
            return Ok(Duration::from_secs(seconds));
        }
        let started:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s',min(StartedAt)) AS INTEGER)*1000+CAST(substr(strftime('%f',min(StartedAt)),4,3) AS INTEGER) FROM WorkflowSteps WHERE JobId=? AND substr(StepPath,1,length(?)+1)=?||'/'").bind(job).bind(path).bind(path).fetch_one(&self.pool).await.map_err(database)?;
        let Some(started) = started else {
            return Ok(Duration::from_secs(seconds));
        };
        let now = nowMs()?;
        let deadline = started + seconds as i64 * 1000;
        if now < started || now >= deadline {
            return Err(Fault::new(
                "workflow.timeout",
                "Original scope deadline expired or clock moved backwards",
            ));
        }
        Ok(Duration::from_millis((deadline - now) as u64))
    }
    pub async fn workflowStepRemaining(
        &self,
        job: &str,
        path: &str,
        seconds: u64,
    ) -> Result<Duration> {
        let started:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s',min(StartedAt)) AS INTEGER)*1000+CAST(substr(strftime('%f',min(StartedAt)),4,3) AS INTEGER) FROM WorkflowSteps WHERE JobId=? AND StepPath=?").bind(job).bind(path).fetch_one(&self.pool).await.map_err(database)?;
        let started =
            started.ok_or_else(|| Fault::new("workflow.checkpoint", "Step has no reservation"))?;
        let now = nowMs()?;
        let deadline = started + seconds as i64 * 1000;
        if now < started || now >= deadline {
            return Err(Fault::new(
                "workflow.stepTimeout",
                "Original step deadline expired or clock moved backwards",
            ));
        }
        Ok(Duration::from_millis((deadline - now) as u64))
    }
    pub async fn pollWorkflowWait(
        &self,
        context: &NodeContext,
        config: &Value,
        input: &Value,
    ) -> Result<Value> {
        let session = &context.session.sessionId;
        let job = &context.workflowId;
        let path = &context.stepPath;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN WorkflowSteps w ON w.JobId=j.Id WHERE j.Id=? AND j.SessionId=? AND j.State='running' AND j.CancelRequested=0 AND s.State IN ('active','paused','pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='running')").bind(job).bind(session).bind(path).bind(context.attempt as i64).fetch_one(&mut **transaction).await.map_err(database)?;
        if !owned {
            return Err(Fault::new(
                "workflow.ownerInactive",
                "Wait no longer has an executing owner",
            ));
        }
        let now = nowMs()?;
        let deadline = now
            + context
                .deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis()
                .min(i64::MAX as u128) as i64;
        let seconds = config.get("seconds").and_then(Value::as_u64);
        let signal = config.get("signal").and_then(Value::as_str);
        let inserted=sqlx::query("INSERT OR IGNORE INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs,WakeMs,Signal) VALUES(?,?,?,'waiting',?,?,?,?,?,?)")
            .bind(job).bind(path).bind(if seconds.is_some(){"timer"}else{"signal"}).bind(encode(config)?).bind(encode(input)?).bind(now).bind(deadline).bind(seconds.map(|seconds|now+seconds as i64*1000)).bind(signal).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        let row = sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=?")
            .bind(job)
            .bind(path)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if decode::<Value>(row.get("Config"))? != *config
            || decode::<Value>(row.get("Input"))? != *input
        {
            return Err(Fault::new(
                "workflow.waitChanged",
                "Wait configuration or input changed",
            ));
        }
        let state: String = row.get("State");
        let ready = state == "ready"
            || row
                .get::<Option<i64>, _>("WakeMs")
                .is_some_and(|wake| wake <= now);
        let expired = now >= row.get::<i64, _>("DeadlineMs").min(deadline)
            || now < row.get::<i64, _>("CreatedMs");
        let result = if state == "completed" {
            Ok(decode(row.get::<String, _>("Payload").as_str())?)
        } else if state == "cancelled" {
            Err(Fault::cancelled())
        } else if expired || state == "expired" {
            sqlx::query("UPDATE WorkflowWaits SET State='expired' WHERE JobId=? AND StepPath=?")
                .bind(job)
                .bind(path)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            Err(Fault::new(
                "workflow.waitTimeout",
                "Wait deadline expired or clock moved backwards",
            ))
        } else if ready {
            let output = if seconds.is_some() {
                input.clone()
            } else {
                decode(row.get::<String, _>("Payload").as_str())?
            };
            sqlx::query(
                "UPDATE WorkflowWaits SET State='completed',Payload=? WHERE JobId=? AND StepPath=?",
            )
            .bind(encode(&output)?)
            .bind(job)
            .bind(path)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
            Ok(output)
        } else {
            Err(Fault::new(
                "workflow.waiting",
                "Workflow is waiting for a durable wakeup",
            ))
        };
        if inserted || result.as_ref().is_ok() || expired {
            changed(&mut transaction, session, job, path).await?;
        }
        transaction.commit().await.map_err(database)?;
        result
    }
    pub async fn signalWorkflow(
        &self,
        session: &str,
        job: &str,
        request: &WorkflowSignalRequest,
    ) -> Result<WorkflowWait> {
        ValidateDocument("WorkflowSignalRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        ArmillaryCore::Workflow::bounded(&request.payload)?;
        if request.idempotencyKey.trim().is_empty() {
            return Err(Fault::new(
                "workflow.signalKey",
                "Signal key must not be blank",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row=sqlx::query("SELECT w.*,j.State AS JobState,j.CancelRequested,s.State AS SessionState FROM WorkflowWaits w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE j.SessionId=? AND j.Id=? AND w.StepPath=?").bind(session).bind(job).bind(&request.stepPath).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("workflow.waitNotFound","Owned workflow wait is absent"))?;
        let previous = view(&row)?;
        if previous.kind != "signal" || previous.signal.as_deref() != Some(&request.signal) {
            return Err(Fault::new(
                "workflow.signalName",
                "Signal does not match this wait",
            ));
        }
        if let Some(key) = &previous.idempotencyKey {
            if key == &request.idempotencyKey
                && row
                    .get::<Option<String>, _>("Payload")
                    .map(|encoded| decode::<Value>(&encoded))
                    .transpose()?
                    .as_ref()
                    == Some(&request.payload)
            {
                return Ok(previous);
            }
            return Err(Fault::new(
                "workflow.signalConflict",
                "This wait already accepted another signal",
            ));
        }
        let now = nowMs()?;
        if previous.state != "waiting"
            || now >= row.get::<i64, _>("DeadlineMs")
            || now < row.get::<i64, _>("CreatedMs")
            || row.get::<i64, _>("CancelRequested") != 0
            || !matches!(
                row.get::<String, _>("JobState").as_str(),
                "running" | "waiting"
            )
            || !matches!(
                row.get::<String, _>("SessionState").as_str(),
                "active" | "paused" | "pausing"
            )
        {
            return Err(Fault::new(
                "workflow.signalState",
                "Wait is expired, cancelled or no longer accepting signals",
            ));
        }
        sqlx::query("UPDATE WorkflowWaits SET State='ready',IdempotencyKey=?,Payload=? WHERE JobId=? AND StepPath=?").bind(&request.idempotencyKey).bind(encode(&request.payload)?).bind(job).bind(&request.stepPath).execute(&mut **transaction).await.map_err(database)?;
        changed(&mut transaction, session, job, &request.stepPath).await?;
        let result = view(
            &sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=?")
                .bind(job)
                .bind(&request.stepPath)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?,
        )?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn parkWorkflow(&self, session: &str, job: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let count=sqlx::query("UPDATE Jobs SET State='waiting',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow' AND State='running' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State IN ('active','paused','pausing')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=Jobs.Id) AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State IN ('waiting','ready'))").bind(job).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if count != 1 {
            return Err(Fault::new(
                "workflow.parkState",
                "Workflow cannot park in its current state",
            ));
        }
        Jobs::stateEvent(&mut transaction, job).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Waiting workflow Jobs with a due or ready wait, keyed by Job ID.
    pub async fn dueWorkflows(&self) -> Result<Vec<ScanRow<JobSummary>>> {
        let now = nowMs()?;
        let rows = sqlx::query("SELECT j.* FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.State='waiting' AND s.State='active' AND j.CancelRequested=0 AND EXISTS(SELECT 1 FROM WorkflowWaits w WHERE w.JobId=j.Id AND w.State IN ('waiting','ready') AND (w.State='ready' OR w.WakeMs<=? OR w.DeadlineMs<=? OR w.CreatedMs>?)) ORDER BY j.Ordinal LIMIT 64").bind(now).bind(now).bind(now).fetch_all(&self.pool).await.map_err(database)?;
        Ok(rows
            .iter()
            .map(|row| ScanRow {
                key: row.get("Id"),
                record: Jobs::summary(row),
            })
            .collect())
    }
    pub async fn queueWorkflowWakeup(&self, session: &str, job: &str) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let count=sqlx::query("UPDATE Jobs SET State='queued',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='waiting' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('running','awaitingPermission','completed','interrupted')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=Jobs.Id)").bind(job).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if count != 1 {
            return Err(Fault::new(
                "workflow.wakeupState",
                "Workflow cannot wake in its current state",
            ));
        }
        Jobs::stateEvent(&mut transaction, job).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.job(session, job).await
    }
}
