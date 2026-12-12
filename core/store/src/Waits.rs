//! Durable waits are scheduler checkpoints, never detached sleeping tasks.
use super::*;
use ArmillaryServerPorts::Workflow::NodeContext;

pub(super) fn NowMs() -> Result<i64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(Database)
        .and_then(|Duration| i64::try_from(Duration.as_millis()).map_err(Database))
}
fn View(Row: &SqliteRow) -> Result<WorkflowWait> {
    Ok(WorkflowWait {
        StepPath: Row.get("StepPath"),
        Kind: Row.get("Kind"),
        State: Row.get("State"),
        DeadlineUnixMs: Row.get::<i64, _>("DeadlineMs") as u64,
        WakeUnixMs: Row
            .get::<Option<i64>, _>("WakeMs")
            .map(|Value| Value as u64),
        Signal: Row.get("Signal"),
        IdempotencyKey: Row.get("IdempotencyKey"),
        Payload: Row
            .get::<Option<String>, _>("Payload")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
    })
}
async fn Changed(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Job: &str,
    Path: &str,
) -> Result<()> {
    EventTransaction(
        Transaction,
        Session,
        None,
        None,
        "Extension.Job.WorkflowWait",
        json!({"JobId":Job,"StepPath":Path}),
    )
    .await?;
    Ok(())
}
impl Store {
    pub async fn WorkflowWaits(&self, Session: &str, Job: &str) -> Result<Vec<WorkflowWait>> {
        let Exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(Job)
                .bind(Session)
                .fetch_one(&self.Pool)
                .await
                .map_err(Database)?;
        if !Exists {
            return Err(Fault::New(
                "Job.NotFound",
                "Job is absent or belongs to another Session",
            ));
        }
        sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? ORDER BY StepPath")
            .bind(Job)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?
            .iter()
            .map(View)
            .collect()
    }
    pub async fn WorkflowScopeRemaining(
        &self,
        Job: &str,
        Path: &str,
        Seconds: u64,
    ) -> Result<Duration> {
        if Path.is_empty() {
            return Ok(Duration::from_secs(Seconds));
        }
        let Started:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s',min(StartedAt)) AS INTEGER)*1000+CAST(substr(strftime('%f',min(StartedAt)),4,3) AS INTEGER) FROM WorkflowSteps WHERE JobId=? AND substr(StepPath,1,length(?)+1)=?||'/'").bind(Job).bind(Path).bind(Path).fetch_one(&self.Pool).await.map_err(Database)?;
        let Some(Started) = Started else {
            return Ok(Duration::from_secs(Seconds));
        };
        let Now = NowMs()?;
        let Deadline = Started + Seconds as i64 * 1000;
        if Now < Started || Now >= Deadline {
            return Err(Fault::New(
                "Workflow.Timeout",
                "Original scope deadline expired or clock moved backwards",
            ));
        }
        Ok(Duration::from_millis((Deadline - Now) as u64))
    }
    pub async fn WorkflowStepRemaining(
        &self,
        Job: &str,
        Path: &str,
        Seconds: u64,
    ) -> Result<Duration> {
        let Started:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s',min(StartedAt)) AS INTEGER)*1000+CAST(substr(strftime('%f',min(StartedAt)),4,3) AS INTEGER) FROM WorkflowSteps WHERE JobId=? AND StepPath=?").bind(Job).bind(Path).fetch_one(&self.Pool).await.map_err(Database)?;
        let Started =
            Started.ok_or_else(|| Fault::New("Workflow.Checkpoint", "Step has no reservation"))?;
        let Now = NowMs()?;
        let Deadline = Started + Seconds as i64 * 1000;
        if Now < Started || Now >= Deadline {
            return Err(Fault::New(
                "Workflow.StepTimeout",
                "Original step deadline expired or clock moved backwards",
            ));
        }
        Ok(Duration::from_millis((Deadline - Now) as u64))
    }
    pub async fn PollWorkflowWait(
        &self,
        Context: &NodeContext,
        Config: &Value,
        Input: &Value,
    ) -> Result<Value> {
        let Session = &Context.Session.SessionId;
        let Job = &Context.WorkflowId;
        let Path = &Context.StepPath;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN WorkflowSteps w ON w.JobId=j.Id WHERE j.Id=? AND j.SessionId=? AND j.State='Running' AND j.CancelRequested=0 AND s.State IN ('Active','Paused','Pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='Running')").bind(Job).bind(Session).bind(Path).bind(Context.Attempt as i64).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Owned {
            return Err(Fault::New(
                "Workflow.OwnerInactive",
                "Wait no longer has an executing owner",
            ));
        }
        let Now = NowMs()?;
        let Deadline = Now
            + Context
                .Deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis()
                .min(i64::MAX as u128) as i64;
        let Seconds = Config.get("Seconds").and_then(Value::as_u64);
        let Signal = Config.get("Signal").and_then(Value::as_str);
        let Inserted=sqlx::query("INSERT OR IGNORE INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs,WakeMs,Signal) VALUES(?,?,?,'Waiting',?,?,?,?,?,?)")
            .bind(Job).bind(Path).bind(if Seconds.is_some(){"Timer"}else{"Signal"}).bind(Encode(Config)?).bind(Encode(Input)?).bind(Now).bind(Deadline).bind(Seconds.map(|Seconds|Now+Seconds as i64*1000)).bind(Signal).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()>0;
        let Row = sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=?")
            .bind(Job)
            .bind(Path)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Decode::<Value>(Row.get("Config"))? != *Config
            || Decode::<Value>(Row.get("Input"))? != *Input
        {
            return Err(Fault::New(
                "Workflow.WaitChanged",
                "Wait configuration or input changed",
            ));
        }
        let State: String = Row.get("State");
        let Ready = State == "Ready"
            || Row
                .get::<Option<i64>, _>("WakeMs")
                .is_some_and(|Wake| Wake <= Now);
        let Expired = Now >= Row.get::<i64, _>("DeadlineMs").min(Deadline)
            || Now < Row.get::<i64, _>("CreatedMs");
        let Result = if State == "Completed" {
            Ok(Decode(Row.get::<String, _>("Payload").as_str())?)
        } else if State == "Cancelled" {
            Err(Fault::Cancelled())
        } else if Expired || State == "Expired" {
            sqlx::query("UPDATE WorkflowWaits SET State='Expired' WHERE JobId=? AND StepPath=?")
                .bind(Job)
                .bind(Path)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            Err(Fault::New(
                "Workflow.WaitTimeout",
                "Wait deadline expired or clock moved backwards",
            ))
        } else if Ready {
            let Output = if Seconds.is_some() {
                Input.clone()
            } else {
                Decode(Row.get::<String, _>("Payload").as_str())?
            };
            sqlx::query(
                "UPDATE WorkflowWaits SET State='Completed',Payload=? WHERE JobId=? AND StepPath=?",
            )
            .bind(Encode(&Output)?)
            .bind(Job)
            .bind(Path)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
            Ok(Output)
        } else {
            Err(Fault::New(
                "Workflow.Waiting",
                "Workflow is waiting for a durable wakeup",
            ))
        };
        if Inserted || Result.as_ref().is_ok() || Expired {
            Changed(&mut Transaction, Session, Job, Path).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Result
    }
    pub async fn SignalWorkflow(
        &self,
        Session: &str,
        Job: &str,
        Request: &WorkflowSignalRequest,
    ) -> Result<WorkflowWait> {
        ValidateDocument("WorkflowSignalRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        ArmillaryServerPorts::Workflow::Bounded(&Request.Payload)?;
        if Request.IdempotencyKey.trim().is_empty() {
            return Err(Fault::New(
                "Workflow.SignalKey",
                "Signal key must not be blank",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row=sqlx::query("SELECT w.*,j.State AS JobState,j.CancelRequested,s.State AS SessionState FROM WorkflowWaits w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE j.SessionId=? AND j.Id=? AND w.StepPath=?").bind(Session).bind(Job).bind(&Request.StepPath).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(||Fault::New("Workflow.WaitNotFound","Owned workflow wait is absent"))?;
        let Previous = View(&Row)?;
        if Previous.Kind != "Signal" || Previous.Signal.as_deref() != Some(&Request.Signal) {
            return Err(Fault::New(
                "Workflow.SignalName",
                "Signal does not match this wait",
            ));
        }
        if let Some(Key) = &Previous.IdempotencyKey {
            if Key == &Request.IdempotencyKey
                && Row
                    .get::<Option<String>, _>("Payload")
                    .map(|Encoded| Decode::<Value>(&Encoded))
                    .transpose()?
                    .as_ref()
                    == Some(&Request.Payload)
            {
                return Ok(Previous);
            }
            return Err(Fault::New(
                "Workflow.SignalConflict",
                "This wait already accepted another signal",
            ));
        }
        let Now = NowMs()?;
        if Previous.State != "Waiting"
            || Now >= Row.get::<i64, _>("DeadlineMs")
            || Now < Row.get::<i64, _>("CreatedMs")
            || Row.get::<i64, _>("CancelRequested") != 0
            || !matches!(
                Row.get::<String, _>("JobState").as_str(),
                "Running" | "Waiting"
            )
            || !matches!(
                Row.get::<String, _>("SessionState").as_str(),
                "Active" | "Paused" | "Pausing"
            )
        {
            return Err(Fault::New(
                "Workflow.SignalState",
                "Wait is expired, cancelled or no longer accepting signals",
            ));
        }
        sqlx::query("UPDATE WorkflowWaits SET State='Ready',IdempotencyKey=?,Payload=? WHERE JobId=? AND StepPath=?").bind(&Request.IdempotencyKey).bind(Encode(&Request.Payload)?).bind(Job).bind(&Request.StepPath).execute(&mut **Transaction).await.map_err(Database)?;
        Changed(&mut Transaction, Session, Job, &Request.StepPath).await?;
        let Result = View(
            &sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=?")
                .bind(Job)
                .bind(&Request.StepPath)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?,
        )?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn ParkWorkflow(&self, Session: &str, Job: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Count=sqlx::query("UPDATE Jobs SET State='Waiting',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow' AND State='Running' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State IN ('Active','Paused','Pausing')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='Running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=Jobs.Id) AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State IN ('Waiting','Ready'))").bind(Job).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Count != 1 {
            return Err(Fault::New(
                "Workflow.ParkState",
                "Workflow cannot park in its current state",
            ));
        }
        Jobs::StateEvent(&mut Transaction, Job).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Waiting workflow Jobs with a due or ready wait, keyed by Job ID.
    pub async fn DueWorkflows(&self) -> Result<Vec<ScanRow<JobSummary>>> {
        let Now = NowMs()?;
        let Rows = sqlx::query("SELECT j.* FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.State='Waiting' AND s.State='Active' AND j.CancelRequested=0 AND EXISTS(SELECT 1 FROM WorkflowWaits w WHERE w.JobId=j.Id AND w.State IN ('Waiting','Ready') AND (w.State='Ready' OR w.WakeMs<=? OR w.DeadlineMs<=? OR w.CreatedMs>?)) ORDER BY j.Ordinal LIMIT 64").bind(Now).bind(Now).bind(Now).fetch_all(&self.Pool).await.map_err(Database)?;
        Ok(Rows
            .iter()
            .map(|Row| ScanRow {
                Key: Row.get("Id"),
                Record: Jobs::Summary(Row),
            })
            .collect())
    }
    pub async fn QueueWorkflowWakeup(&self, Session: &str, Job: &str) -> Result<JobView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Count=sqlx::query("UPDATE Jobs SET State='Queued',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='Waiting' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='Active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('Running','AwaitingPermission','Completed','Interrupted')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='Running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=Jobs.Id)").bind(Job).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Count != 1 {
            return Err(Fault::New(
                "Workflow.WakeupState",
                "Workflow cannot wake in its current state",
            ));
        }
        Jobs::StateEvent(&mut Transaction, Job).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Job(Session, Job).await
    }
}
