//! Retry decisions and waits commit with their failed attempt; dispatch claims them once.
use super::*;
use ArmillaryServerPorts::Workflow::NodeContext;

pub(super) async fn Claim(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: &str,
    Path: &str,
    Attempt: u64,
) -> Result<()> {
    let Row =
        sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=? AND Kind='Retry'")
            .bind(Job)
            .bind(Path)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(());
    };
    let Observation: WorkflowRetryObservation = Decode(Row.get("Config"))?;
    let Now = crate::MemoryFederation::NowMs() as i64;
    if Row.get::<String, _>("State") == "Completed" && Attempt > Observation.FailedAttempt {
        return Ok(());
    }
    // A Job that failed on a timeout expired this pending retry with its other
    // waits. Explicit recovery is a new decision that supersedes it; the shared
    // attempt budget and the step's own deadline still bound the new attempt.
    if Row.get::<String, _>("State") == "Expired" && Observation.FailedAttempt + 1 == Attempt {
        sqlx::query("UPDATE WorkflowWaits SET State='Completed' WHERE JobId=? AND StepPath=? AND Kind='Retry' AND State='Expired'")
            .bind(Job).bind(Path).execute(&mut **Transaction).await.map_err(Database)?;
        return Ok(());
    }
    if Observation.FailedAttempt + 1 != Attempt || Row.get::<String, _>("State") != "Waiting" {
        return Err(Fault::New(
            "Workflow.RetryConflict",
            "Retry has already been claimed or its attempt changed",
        ));
    }
    if Now < Row.get::<i64, _>("CreatedMs") || Now >= Row.get::<i64, _>("DeadlineMs") {
        return Err(Fault::New(
            "Workflow.StepTimeout",
            "Original retry deadline expired or the clock moved backwards",
        ));
    }
    if Now < Row.get::<i64, _>("WakeMs") {
        return Err(Fault::New(
            "Workflow.Waiting",
            "Retry backoff has not elapsed",
        ));
    }
    sqlx::query("UPDATE WorkflowWaits SET State='Completed' WHERE JobId=? AND StepPath=? AND Kind='Retry' AND State='Waiting'")
        .bind(Job).bind(Path).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}

pub(super) async fn Schedule(
    Transaction: &mut Transaction<'_, Sqlite>,
    Context: &NodeContext,
    Observation: &WorkflowRetryObservation,
) -> Result<()> {
    ValidateDocument("WorkflowRetryObservation", &json!(Observation))
        .map_err(|Error| Fault::New("Workflow.RetryConflict", Error))?;
    if Observation.FailedAttempt != Context.Attempt
        || Observation.Certainty == WorkflowExecutionCertainty::Unknown
    {
        return Err(Fault::New(
            "Workflow.RetryConflict",
            "Retry lacks a confirmed failed attempt",
        ));
    }
    let Input: Option<String> = sqlx::query_scalar("SELECT w.Input FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE j.Id=? AND j.SessionId=? AND j.State='Running' AND j.CancelRequested=0 AND s.State IN ('Active','Paused','Pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='Failed'")
        .bind(&Context.WorkflowId).bind(&Context.Session.SessionId).bind(&Context.StepPath).bind(Context.Attempt as i64)
        .fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let Input =
        Input.ok_or_else(|| Fault::New("Workflow.OwnerInactive", "Retry lost its owner"))?;
    let Now = crate::MemoryFederation::NowMs();
    let Remaining = Context
        .Deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis() as u64;
    let Deadline = Now.saturating_add(Remaining);
    if Observation.NextEligibleUnixMs >= Deadline {
        return Err(Fault::New(
            "Workflow.StepTimeout",
            "Retry cannot fit within the original deadline",
        ));
    }
    let Count = sqlx::query("INSERT INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs,WakeMs) VALUES(?,?,'Retry','Waiting',?,?,?,?,?) ON CONFLICT(JobId,StepPath) DO UPDATE SET Kind='Retry',State='Waiting',Input=excluded.Input,Config=excluded.Config,CreatedMs=excluded.CreatedMs,DeadlineMs=min(WorkflowWaits.DeadlineMs,excluded.DeadlineMs),WakeMs=excluded.WakeMs WHERE (WorkflowWaits.Kind='Retry' AND WorkflowWaits.State='Completed' AND WorkflowWaits.Input=excluded.Input) OR (WorkflowWaits.Kind='Approval' AND WorkflowWaits.State IN ('Completed','Expired'))")
        .bind(&Context.WorkflowId).bind(&Context.StepPath).bind(Encode(Observation)?).bind(Input).bind(Now as i64).bind(Deadline as i64).bind(Observation.NextEligibleUnixMs as i64)
        .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Count != 1 {
        return Err(Fault::New(
            "Workflow.RetryConflict",
            "A different wait owns this step",
        ));
    }
    sqlx::query("UPDATE WorkflowSteps SET Retry=? WHERE JobId=? AND StepPath=? AND Attempt=? AND State='Failed'")
        .bind(Encode(Observation)?).bind(&Context.WorkflowId).bind(&Context.StepPath).bind(Context.Attempt as i64)
        .execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}

impl Store {
    pub async fn RetryWorkflowStep(
        &self,
        Context: &NodeContext,
        Failure: &Fault,
        Observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        self.FinishWorkflowStepWithRetry(
            &Context.Session.SessionId,
            &Context.WorkflowId,
            &Context.StepPath,
            Context.Attempt,
            &Err(Failure.clone()),
            Some((Context, Observation)),
        )
        .await
    }
    /// All prior dispatches must have known results or durable proof of non-execution.
    pub async fn WorkflowRetryCertainty(
        &self,
        Context: &NodeContext,
    ) -> Result<WorkflowExecutionCertainty> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(&Context.WorkflowId)
                .bind(&Context.Session.SessionId)
                .fetch_one(&mut *Transaction)
                .await
                .map_err(Database)?;
        if !Owned {
            return Err(Fault::New("Workflow.NotFound", "Owned workflow is absent"));
        }
        let Unknown: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND ((SideEffect!='None') OR (Kind='Tool' AND Dispatched=1 AND Result IS NULL)))")
            .bind(&Context.WorkflowId).bind(&Context.StepPath).fetch_one(&mut *Transaction).await.map_err(Database)?;
        if Unknown {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        let Attempts: Vec<String> = sqlx::query_scalar("SELECT a.Body FROM GatewayAttempts a JOIN WorkflowActivities w ON w.JobId=a.WorkflowJob AND w.StepPath=a.WorkflowStep AND w.Id=a.WorkflowSample AND w.Kind='Model' WHERE w.JobId=? AND w.StepPath=? AND w.Result IS NULL")
            .bind(&Context.WorkflowId).bind(&Context.StepPath).fetch_all(&mut *Transaction).await.map_err(Database)?;
        for Body in Attempts {
            let Attempt: GatewayAttempt = Decode(&Body)?;
            if Attempt.DispatchEvidence != GatewayDispatchEvidence::NotSent {
                return Ok(WorkflowExecutionCertainty::Unknown);
            }
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(WorkflowExecutionCertainty::Failed)
    }
}
