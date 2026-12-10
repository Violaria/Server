//! Retry decisions and waits commit with their failed attempt; dispatch claims them once.
use super::*;
use armillaryCore::workflow::NodeContext;

pub(super) async fn claim(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    path: &str,
    attempt: u64,
) -> Result<()> {
    let row =
        sqlx::query("SELECT * FROM workflowWaits WHERE jobId=? AND stepPath=? AND kind='retry'")
            .bind(job)
            .bind(path)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let Some(row) = row else {
        return Ok(());
    };
    let observation: WorkflowRetryObservation = decode(row.get("config"))?;
    let now = crate::memoryFederation::nowMs() as i64;
    if row.get::<String, _>("state") == "completed" && attempt > observation.failedAttempt {
        return Ok(());
    }
    // A Job that failed on a timeout expired this pending retry with its other
    // waits. Explicit recovery is a new decision that supersedes it; the shared
    // attempt budget and the step's own deadline still bound the new attempt.
    if row.get::<String, _>("state") == "expired" && observation.failedAttempt + 1 == attempt {
        sqlx::query("UPDATE workflowWaits SET state='completed' WHERE jobId=? AND stepPath=? AND kind='retry' AND state='expired'")
            .bind(job).bind(path).execute(&mut **transaction).await.map_err(database)?;
        return Ok(());
    }
    if observation.failedAttempt + 1 != attempt || row.get::<String, _>("state") != "waiting" {
        return Err(Fault::new(
            "workflow.retryConflict",
            "Retry has already been claimed or its attempt changed",
        ));
    }
    if now < row.get::<i64, _>("createdMs") || now >= row.get::<i64, _>("deadlineMs") {
        return Err(Fault::new(
            "workflow.stepTimeout",
            "Original retry deadline expired or the clock moved backwards",
        ));
    }
    if now < row.get::<i64, _>("wakeMs") {
        return Err(Fault::new(
            "workflow.waiting",
            "Retry backoff has not elapsed",
        ));
    }
    sqlx::query("UPDATE workflowWaits SET state='completed' WHERE jobId=? AND stepPath=? AND kind='retry' AND state='waiting'")
        .bind(job).bind(path).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

pub(super) async fn schedule(
    transaction: &mut Transaction<'_, Sqlite>,
    context: &NodeContext,
    observation: &WorkflowRetryObservation,
) -> Result<()> {
    validate("WorkflowRetryObservation", &json!(observation))
        .map_err(|error| Fault::new("workflow.retryConflict", error))?;
    if observation.failedAttempt != context.attempt
        || observation.certainty == WorkflowExecutionCertainty::Unknown
    {
        return Err(Fault::new(
            "workflow.retryConflict",
            "Retry lacks a confirmed failed attempt",
        ));
    }
    let input: Option<String> = sqlx::query_scalar("SELECT w.input FROM workflowSteps w JOIN jobs j ON j.id=w.jobId JOIN sessions s ON s.id=j.sessionId WHERE j.id=? AND j.sessionId=? AND j.state='running' AND j.cancelRequested=0 AND s.state IN ('active','paused','pausing') AND w.stepPath=? AND w.attempt=? AND w.state='failed'")
        .bind(&context.workflowId).bind(&context.session.sessionId).bind(&context.stepPath).bind(context.attempt as i64)
        .fetch_optional(&mut **transaction).await.map_err(database)?;
    let input =
        input.ok_or_else(|| Fault::new("workflow.ownerInactive", "Retry lost its owner"))?;
    let now = crate::memoryFederation::nowMs();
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
    let count = sqlx::query("INSERT INTO workflowWaits(jobId,stepPath,kind,state,config,input,createdMs,deadlineMs,wakeMs) VALUES(?,?,'retry','waiting',?,?,?,?,?) ON CONFLICT(jobId,stepPath) DO UPDATE SET kind='retry',state='waiting',input=excluded.input,config=excluded.config,createdMs=excluded.createdMs,deadlineMs=min(workflowWaits.deadlineMs,excluded.deadlineMs),wakeMs=excluded.wakeMs WHERE (workflowWaits.kind='retry' AND workflowWaits.state='completed' AND workflowWaits.input=excluded.input) OR (workflowWaits.kind='approval' AND workflowWaits.state IN ('completed','expired'))")
        .bind(&context.workflowId).bind(&context.stepPath).bind(encode(observation)?).bind(input).bind(now as i64).bind(deadline as i64).bind(observation.nextEligibleUnixMs as i64)
        .execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if count != 1 {
        return Err(Fault::new(
            "workflow.retryConflict",
            "A different wait owns this step",
        ));
    }
    sqlx::query("UPDATE workflowSteps SET retry=? WHERE jobId=? AND stepPath=? AND attempt=? AND state='failed'")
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
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND sessionId=?)")
                .bind(&context.workflowId)
                .bind(&context.session.sessionId)
                .fetch_one(&mut *transaction)
                .await
                .map_err(database)?;
        if !owned {
            return Err(Fault::new("workflow.notFound", "Owned workflow is absent"));
        }
        let unknown: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workflowActivities WHERE jobId=? AND stepPath=? AND ((sideEffect!='none') OR (kind='tool' AND dispatched=1 AND result IS NULL)))")
            .bind(&context.workflowId).bind(&context.stepPath).fetch_one(&mut *transaction).await.map_err(database)?;
        if unknown {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        let attempts: Vec<String> = sqlx::query_scalar("SELECT a.body FROM gatewayAttempts a JOIN workflowActivities w ON w.jobId=a.workflowJob AND w.stepPath=a.workflowStep AND w.id=a.workflowSample AND w.kind='model' WHERE w.jobId=? AND w.stepPath=? AND w.result IS NULL")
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
