use super::*;
use armillaryCore::gateway::operations::{
    DEADLINE_ELAPSED, OWNER_CANCELLED, RemoteOperation, validateProgress, validateSuccessor,
};

pub(super) async fn checkpoint(
    store: &Store,
    id: &str,
    operation: &ModelOperationResult,
    timestamp: u64,
) -> Result<()> {
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    checkpointTransaction(&mut transaction, id, operation, timestamp, false).await?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
pub(super) async fn checkpointTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
    operation: &ModelOperationResult,
    timestamp: u64,
    framed: bool,
) -> Result<()> {
    validateProgress(operation)?;
    if timestamp > armillaryCore::limits::EXACT_INTEGER {
        return Err(invalid("Invalid operation timestamp"));
    }
    let attempt = attemptTransaction(transaction, id).await?;
    let call = callTransaction(transaction, &attempt.callId).await?;
    let target = &attempt.decision.target;
    let origin = &operation.origin;
    let (_, binding) = armillaryCore::gateway::targetReference(&target.target);
    if !matches!(target.target, GatewayTargetRef::Model(_))
        || origin.instance != target.instance
        || origin.binding != *binding
        || origin.driver != target.driver
        || target.model.as_deref() != Some(origin.model.as_str())
        || target.profile.as_deref() != Some(origin.profile.as_str())
        || matches!(&call.spec.intent.owner, GatewayCallOwner::Run(owner) if owner.runId != origin.runId)
        || !matches!(
            call.spec.intent.purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Err(invalid(
            "Remote operation differs from its frozen inference target",
        ));
    }
    if !matches!(
        attempt.state,
        GatewayAttemptState::Dispatched
            | GatewayAttemptState::Streaming
            | GatewayAttemptState::Uncertain
    ) || attempt
        .dispatchedAtUnixMs
        .is_none_or(|sent| timestamp < sent)
    {
        return Err(invalid(
            "Remote operation requires an unsettled dispatched attempt",
        ));
    }
    let accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayResponses WHERE attemptId=?)")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if accepted {
        return Err(invalid("A final inference receipt cannot become pending"));
    }
    let taken: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayRemoteOperations WHERE attemptId<>? AND json_extract(body,'$.operation.origin.instance.id')=? AND json_extract(body,'$.operation.origin.instance.revision')=? AND json_extract(body,'$.operation.remoteId')=?)")
        .bind(id).bind(&origin.instance.id).bind(origin.instance.revision as i64)
        .bind(&operation.remoteId).fetch_one(&mut **transaction).await.map_err(database)?;
    if taken {
        return Err(invalid(
            "Remote identity already belongs to another inference attempt",
        ));
    }
    let prior: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let prior: Option<RemoteOperation> = prior.as_deref().map(decode).transpose()?;
    if let Some(prior) = &prior {
        validateSuccessor(prior, operation)?;
        if !framed && prior.operation.cursor != operation.cursor {
            let hasFrames: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM gatewayOperationFrames WHERE attemptId=?)",
            )
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            if hasFrames {
                return Err(invalid("Native stream cursor requires an atomic frame"));
            }
        }

        if timestamp < prior.updatedAtUnixMs {
            return Err(invalid(
                "Remote operation progress predates its durable receipt",
            ));
        }
    }
    let mut cancelReason = prior.and_then(|operation| operation.cancelReason);
    if cancelReason.is_none() && ownerCancelled(transaction, &call.spec.intent.owner).await? {
        cancelReason = Some(OWNER_CANCELLED.into());
    }
    let value = RemoteOperation {
        attemptId: id.into(),
        operation: operation.clone(),
        cancelReason,
        updatedAtUnixMs: timestamp,
    };
    // Receipt persistence is allowed after owner cancellation: otherwise a racing
    // create reply loses the only identity that can cancel/reconcile its liability.
    // This does not authorize polling or execution, which must check the owner.
    sqlx::query("INSERT INTO gatewayRemoteOperations(attemptId,body) VALUES(?,?) ON CONFLICT(attemptId) DO UPDATE SET body=excluded.body")
        .bind(id).bind(bounded(&value, crate::limits::GATEWAY_REMOTE_OPERATION_BYTES)?).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

pub(super) async fn ownerCancelled(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
) -> Result<bool> {
    let (session, cancelled) = match owner {
        GatewayCallOwner::Run(owner) => (
            &owner.sessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runCancelIntents WHERE runId=?) OR EXISTS(SELECT 1 FROM runs WHERE id=? AND state='cancelled')")
                .bind(&owner.runId).bind(&owner.runId).fetch_one(&mut **transaction).await.map_err(database)?,
        ),
        GatewayCallOwner::Agent(owner) => (
            &owner.sessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agentStopIntents WHERE executionId=?) OR EXISTS(SELECT 1 FROM agentExecutions WHERE id=? AND state='cancelled')")
                .bind(&owner.executionId).bind(&owner.executionId).fetch_one(&mut **transaction).await.map_err(database)?,
        ),
        GatewayCallOwner::Workflow(owner) => (
            &owner.sessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND (cancelRequested=1 OR state='cancelled'))")
                .bind(&owner.jobId).fetch_one(&mut **transaction).await.map_err(database)?,
        ),
        _ => return Ok(false),
    };
    if cancelled {
        return Ok(true);
    }
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=? AND state IN ('closing','closed'))",
    )
    .bind(session)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)
}

pub(super) async fn load(store: &Store, id: &str) -> Result<Option<RemoteOperation>> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&store.pool)
            .await
            .map_err(database)?;
    body.as_deref().map(decode).transpose()
}

pub(super) async fn cancel(store: &Store, id: &str, reason: &str, timestamp: u64) -> Result<()> {
    if !matches!(reason, OWNER_CANCELLED | DEADLINE_ELAPSED)
        || timestamp > armillaryCore::limits::EXACT_INTEGER
    {
        return Err(invalid("Invalid remote cleanup intent"));
    }
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let mut saved: RemoteOperation =
        decode(&body.ok_or_else(|| invalid("Remote identity is not known"))?)?;
    // The first cleanup cause survives repeated requests and late progress.
    if saved.cancelReason.is_none() {
        saved.cancelReason = Some(reason.into());
        saved.updatedAtUnixMs = saved.updatedAtUnixMs.max(timestamp);
        sqlx::query("UPDATE gatewayRemoteOperations SET body=? WHERE attemptId=?")
            .bind(bounded(
                &saved,
                crate::limits::GATEWAY_REMOTE_OPERATION_BYTES,
            )?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    transaction.commit().await.map_err(database)?;
    Ok(())
}
