//! Retry decisions and waits commit with their failed attempt; dispatch claims them once.
use super::*;
use ArmillaryCore::Workflow::NodeContext;

pub(super) async fn claim(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    path: &str,
    attempt: u64,
) -> Result<()> {
    let row =
        sqlx::query("SELECT * FROM WorkflowWaits WHERE JobId=? AND StepPath=? AND Kind='retry'")
            .bind(job)
            .bind(path)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let Some(row) = row else {
        return Ok(());
    };
    let observation: WorkflowRetryObservation = decode(row.get("Config"))?;
    let now = crate::MemoryFederation::nowMs() as i64;
    if row.get::<String, _>("State") == "completed" && attempt > observation.failedAttempt {
        return Ok(());
    }
    // A Job that failed on a timeout expired this pending retry with its other
    // waits. Explicit recovery is a new decision that supersedes it; the shared
    // attempt budget and the step's own deadline still bound the new attempt.
    if row.get::<String, _>("State") == "expired" && observation.failedAttempt + 1 == attempt {
        sqlx::query("UPDATE WorkflowWaits SET State='completed' WHERE JobId=? AND StepPath=? AND Kind='retry' AND State='expired'")
            .bind(job).bind(path).execute(&mut **transaction).await.map_err(database)?;
        return Ok(());
    }
    if observation.failedAttempt + 1 != attempt || row.get::<String, _>("State") != "waiting" {
        return Err(Fault::new(
            "workflow.retryConflict",
            "Retry has already been claimed or its attempt changed",
        ));
    }
    if now < row.get::<i64, _>("CreatedMs") || now >= row.get::<i64, _>("DeadlineMs") {
        return Err(Fault::new(
            "workflow.stepTimeout",
            "Original retry deadline expired or the clock moved backwards",
        ));
    }
    if now < row.get::<i64, _>("WakeMs") {
        return Err(Fault::new(
            "workflow.waiting",
            "Retry backoff has not elapsed",
        ));
    }
    sqlx::query("UPDATE WorkflowWaits SET State='completed' WHERE JobId=? AND StepPath=? AND Kind='retry' AND State='waiting'")
        .bind(job).bind(path).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

pub(super) async fn schedule(
    transaction: &mut Transaction<'_, Sqlite>,
    context: &NodeContext,
    observation: &WorkflowRetryObservation,
) -> Result<()> {
    ValidateDocument("WorkflowRetryObservation", &json!(observation))
        .map_err(|error| Fault::new("workflow.retryConflict", error))?;
    if observation.failedAttempt != context.attempt
        || observation.certainty == WorkflowExecutionCertainty::Unknown
    {
        return Err(Fault::new(
            "workflow.retryConflict",
            "Retry lacks a confirmed failed attempt",
        ));
    }
    let input: Option<String> = sqlx::query_scalar("SELECT w.Input FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE j.Id=? AND j.SessionId=? AND j.State='running' AND j.CancelRequested=0 AND s.State IN ('active','paused','pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='failed'")
        .bind(&context.workflowId).bind(&context.session.sessionId).bind(&context.stepPath).bind(context.attempt as i64)
        .fetch_optional(&mut **transaction).await.map_err(database)?;
    let input =
        input.ok_or_else(|| Fault::new("workflow.ownerInactive", "Retry lost its owner"))?;
    let now = crate::MemoryFederation::nowMs();
    let remaining = context
        .deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis() as u64;
    let deadline = now.saturating_add(remaining);
    if observation.nextEligibleUnixMs >= deadline {
        return Err(Fault::new(
            "workflow.stepTimeout",
            "Retry cannot fit within the original deadline",
        ));
    }
    let count = sqlx::query("INSERT INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs,WakeMs) VALUES(?,?,'retry','waiting',?,?,?,?,?) ON CONFLICT(JobId,StepPath) DO UPDATE SET Kind='retry',State='waiting',Input=excluded.Input,Config=excluded.Config,CreatedMs=excluded.CreatedMs,DeadlineMs=min(WorkflowWaits.DeadlineMs,excluded.DeadlineMs),WakeMs=excluded.WakeMs WHERE (WorkflowWaits.Kind='retry' AND WorkflowWaits.State='completed' AND WorkflowWaits.Input=excluded.Input) OR (WorkflowWaits.Kind='approval' AND WorkflowWaits.State IN ('completed','expired'))")
        .bind(&context.workflowId).bind(&context.stepPath).bind(encode(observation)?).bind(input).bind(now as i64).bind(deadline as i64).bind(observation.nextEligibleUnixMs as i64)
        .execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if count != 1 {
        return Err(Fault::new(
            "workflow.retryConflict",
            "A different wait owns this step",
        ));
    }
    sqlx::query("UPDATE WorkflowSteps SET Retry=? WHERE JobId=? AND StepPath=? AND Attempt=? AND State='failed'")
        .bind(encode(observation)?).bind(&context.workflowId).bind(&context.stepPath).bind(context.attempt as i64)
        .execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

impl Store {
    pub async fn retryWorkflowStep(
        &self,
        context: &NodeContext,
        failure: &Fault,
        observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        self.finishWorkflowStepWithRetry(
            &context.session.sessionId,
            &context.workflowId,
            &context.stepPath,
            context.attempt,
            &Err(failure.clone()),
            Some((context, observation)),
        )
        .await
    }
    /// All prior dispatches must have known results or durable proof of non-execution.
    pub async fn workflowRetryCertainty(
        &self,
        context: &NodeContext,
    ) -> Result<WorkflowExecutionCertainty> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(&context.workflowId)
                .bind(&context.session.sessionId)
                .fetch_one(&mut *transaction)
                .await
                .map_err(database)?;
        if !owned {
            return Err(Fault::new("workflow.notFound", "Owned workflow is absent"));
        }
        let unknown: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND ((SideEffect!='none') OR (Kind='tool' AND Dispatched=1 AND Result IS NULL)))")
            .bind(&context.workflowId).bind(&context.stepPath).fetch_one(&mut *transaction).await.map_err(database)?;
        if unknown {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        let attempts: Vec<String> = sqlx::query_scalar("SELECT a.Body FROM GatewayAttempts a JOIN WorkflowActivities w ON w.JobId=a.WorkflowJob AND w.StepPath=a.WorkflowStep AND w.Id=a.WorkflowSample AND w.Kind='model' WHERE w.JobId=? AND w.StepPath=? AND w.Result IS NULL")
            .bind(&context.workflowId).bind(&context.stepPath).fetch_all(&mut *transaction).await.map_err(database)?;
        for body in attempts {
            let attempt: GatewayAttempt = decode(&body)?;
            if attempt.dispatchEvidence != GatewayDispatchEvidence::NotSent {
                return Ok(WorkflowExecutionCertainty::Unknown);
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(WorkflowExecutionCertainty::Failed)
    }
}
