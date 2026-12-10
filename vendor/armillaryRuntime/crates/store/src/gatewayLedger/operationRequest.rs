use super::*;
use armillaryCore::gateway::operations::RemoteModelRequest;

/// Every remote operation froze its request before creation was dispatched.
pub(super) async fn load(store: &Store, id: &str) -> Result<RemoteModelRequest> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayOperationRequests WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&store.pool)
            .await
            .map_err(database)?;
    decode(&body.ok_or_else(|| {
        Fault::new(
            "model.operationContext",
            "Remote operation has no frozen original request",
        )
    })?)
}
pub(super) async fn bind(store: &Store, id: &str, request: &RemoteModelRequest) -> Result<()> {
    let body = bounded(request, crate::limits::GATEWAY_RECORD_BYTES)?;
    if request.remainingTokens == 0 {
        return Err(invalid(
            "Remote request must retain its original output allowance",
        ));
    }
    validate("SessionSnapshot", &json!(request.snapshot)).map_err(invalid)?;
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let call = callTransaction(&mut transaction, &attempt.callId).await?;
    if attempt.decision.target.profile.as_deref() != Some("background")
        || request.inputDigest() != call.spec.intent.requestDigest
        || call.workspaceId.as_deref() != Some(request.workspaceId.as_str())
        || call.spec.selectionId.as_deref()
            != request
                .gatewaySelection
                .as_ref()
                .map(|selection| selection.intent.id.as_str())
    {
        return Err(invalid(
            "Remote request differs from its admitted inference input",
        ));
    }
    if let Some(selected) = &request.gatewaySelection
        && selection::load(&mut transaction, &selected.intent.id).await? != *selected
    {
        return Err(invalid("Remote request changed its frozen model selection"));
    }
    let owned = match &call.spec.intent.owner {
        GatewayCallOwner::Run(owner) => {
            owner.sessionId == request.sessionId && owner.runId == request.runId
        }
        GatewayCallOwner::Agent(owner) => owner.sessionId == request.sessionId,
        GatewayCallOwner::Workflow(owner) => owner.sessionId == request.sessionId,
        _ => false,
    };
    if !owned {
        return Err(invalid("Remote request belongs to another execution"));
    }
    if let Some(saved) = sqlx::query_scalar::<_, String>(
        "SELECT body FROM gatewayOperationRequests WHERE attemptId=?",
    )
    .bind(id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?
    {
        if saved != body {
            return Err(invalid("A frozen remote request cannot be replaced"));
        }
        transaction.rollback().await.map_err(database)?;
        return Ok(());
    }
    if attempt.state != GatewayAttemptState::Prepared {
        return Err(invalid(
            "Remote input must be frozen before creation is dispatched",
        ));
    }
    execution::authorize(&mut transaction, &call.spec.intent).await?;
    execution::checkWorkspace(&mut transaction, &call).await?;
    operationContext::check(&mut transaction, &call, &attempt).await?;
    sqlx::query("INSERT INTO gatewayOperationRequests(attemptId,body) VALUES(?,?)")
        .bind(id)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
