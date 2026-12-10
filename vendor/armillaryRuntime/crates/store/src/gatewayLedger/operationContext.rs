//! Freeze recovery authority before creation, never at the time of a late reply.
use super::*;
use armillaryCore::gateway::operations::{RemoteOperation, RemoteOperationAccess};

fn isBackground(attempt: &GatewayAttempt) -> bool {
    attempt.decision.target.profile.as_deref() == Some("background")
}
fn conflict(message: &str) -> Fault {
    Fault::new("model.operationContext", message)
}
async fn source(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
) -> Result<String> {
    let messages = match owner {
        GatewayCallOwner::Run(owner) => {
            crate::compaction::projection(transaction, &owner.sessionId).await?
        }
        GatewayCallOwner::Agent(owner) => {
            crate::agents::projection(transaction, &owner.agentId).await?
        }
        GatewayCallOwner::Workflow(owner) => {
            let rows: Vec<String> = sqlx::query_scalar(
                "SELECT body FROM workflowMessages WHERE jobId=? AND stepPath=? ORDER BY ordinal",
            )
            .bind(&owner.jobId)
            .bind(&owner.stepId)
            .fetch_all(&mut **transaction)
            .await
            .map_err(database)?;
            rows.iter()
                .map(|encoded| decode(encoded))
                .collect::<Result<Vec<Message>>>()?
        }
        _ => {
            return Err(conflict(
                "Background inference requires an execution journal",
            ));
        }
    };
    Ok(armillaryCore::compaction::sourceDigest(&messages))
}
pub(super) async fn prepare(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    attempt: &GatewayAttempt,
) -> Result<()> {
    if !isBackground(attempt)
        || !matches!(
            call.spec.intent.purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Ok(());
    }
    let deadline = if let Some(reference) = &attempt.executionBudget {
        let budget = crate::budgets::state(transaction, &reference.accountId).await?;
        budget.deadline()?;
        u64::try_from(budget.deadlineAt.timestamp_millis()).map_err(database)?
    } else if let Some(reference) = &attempt.workflowBudget {
        let deadline: Option<i64> = sqlx::query_scalar("SELECT modelDeadlineMs FROM workflowActivities WHERE jobId=? AND stepPath=? AND id=? AND kind='model'")
            .bind(&reference.jobId).bind(&reference.stepId).bind(&reference.reservationId).fetch_one(&mut **transaction).await.map_err(database)?;
        deadline.ok_or_else(|| conflict("Workflow sampling has no original deadline"))? as u64
    } else {
        return Err(conflict(
            "Background inference requires an original sampling reservation",
        ));
    };
    if deadline <= crate::memoryFederation::nowMs() {
        return Err(Fault::new(
            "budget.timeout",
            "Original operation deadline expired",
        ));
    }
    let source = source(transaction, &call.spec.intent.owner).await?;
    sqlx::query(
        "INSERT INTO gatewayOperationContexts(attemptId,sourceDigest,deadlineMs) VALUES(?,?,?)",
    )
    .bind(&attempt.attemptId)
    .bind(source)
    .bind(deadline as i64)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(())
}
/// Called before a first send and before every retrieval. It cannot refresh time.
pub(super) async fn check(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    attempt: &GatewayAttempt,
) -> Result<Option<u64>> {
    if !isBackground(attempt)
        || !matches!(
            call.spec.intent.purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT sourceDigest,deadlineMs FROM gatewayOperationContexts WHERE attemptId=?",
    )
    .bind(&attempt.attemptId)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?
    .ok_or_else(|| conflict("Remote operation has no recovery context"))?;
    let deadline = row.get::<i64, _>("deadlineMs") as u64;
    if deadline <= crate::memoryFederation::nowMs() {
        return Err(Fault::new(
            "budget.timeout",
            "Original operation deadline expired",
        ));
    }
    if row.get::<String, _>("sourceDigest") != source(transaction, &call.spec.intent.owner).await? {
        return Err(conflict(
            "Inference source changed since original admission",
        ));
    }
    Ok(Some(deadline))
}
pub(super) async fn authorize(
    store: &Store,
    id: &str,
    authority: &DispatchAuthority,
) -> Result<RemoteOperationAccess> {
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let access = authorizeTransaction(store, &mut transaction, id, authority).await?;
    transaction.commit().await.map_err(database)?;
    Ok(access)
}
pub(super) async fn authorizeTransaction(
    store: &Store,
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
    authority: &DispatchAuthority,
) -> Result<RemoteOperationAccess> {
    authorizeTransactionMode(store, transaction, id, authority, false).await
}
async fn authorizeTransactionMode(
    store: &Store,
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
    authority: &DispatchAuthority,
    replay: bool,
) -> Result<RemoteOperationAccess> {
    let attempt = attemptTransaction(transaction, id).await?;
    let mut call = callTransaction(transaction, &attempt.callId).await?;
    if call.spec.intent.owner != authority.owner {
        return Err(Fault::new(
            "gateway.owner",
            "Remote inference belongs to another journal",
        ));
    }
    if operations::ownerCancelled(transaction, &call.spec.intent.owner).await? {
        return Err(Fault::cancelled());
    }
    call.spec.intent.executionFence = authority.fence.clone();
    execution::authorize(transaction, &call.spec.intent).await?;
    execution::checkWorkspace(transaction, &call).await?;
    currentTarget(transaction, &attempt.decision).await?;
    if !matches!(
        attempt.state,
        GatewayAttemptState::Dispatched
            | GatewayAttemptState::Streaming
            | GatewayAttemptState::Uncertain
    ) {
        return Err(conflict("Remote inference is not pending"));
    }
    let accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayResponses WHERE attemptId=?)")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if accepted && !replay {
        return Err(conflict(
            "Replay the saved result instead of querying again",
        ));
    }
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let operation: RemoteOperation = decode(
        &body.ok_or_else(|| conflict("Remote identity is unknown; creation cannot be repeated"))?,
    )?;
    if operation.cancelReason.is_some() {
        return Err(Fault::cancelled());
    }
    let deadline = check(transaction, &call, &attempt)
        .await?
        .ok_or_else(|| conflict("Inference profile has no background recovery authority"))?;
    let budget = attempt
        .executionBudget
        .clone()
        .map(ExecutionReservation::Account)
        .or_else(|| {
            attempt
                .workflowBudget
                .clone()
                .map(ExecutionReservation::Workflow)
        });
    execution::reserve(store, transaction, &call, &budget, &attempt.decision).await?;
    Ok(RemoteOperationAccess {
        operation,
        deadlineUnixMs: deadline,
    })
}

impl Store {
    pub async fn authorizeRemoteReplay(
        &self,
        id: &str,
        authority: &DispatchAuthority,
    ) -> Result<()> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        authorizeTransactionMode(self, &mut transaction, id, authority, true).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
