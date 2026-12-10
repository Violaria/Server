use super::*;
use ArmillaryCore::Gateway::Operations::RemoteModelRequest;

/// Every remote operation froze its request before creation was dispatched.
pub(super) async fn load(store: &Store, id: &str) -> Result<RemoteModelRequest> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayOperationRequests WHERE AttemptId=?")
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
    let body = bounded(request, crate::Limits::GATEWAY_RECORD_BYTES)?;
    if request.remainingTokens == 0 {
        return Err(invalid(
            "Remote request must retain its original output allowance",
        ));
    }
    ValidateDocument("SessionSnapshot", &json!(request.snapshot)).map_err(invalid)?;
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
        && Selection::load(&mut transaction, &selected.intent.id).await? != *selected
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
        "SELECT Body FROM GatewayOperationRequests WHERE AttemptId=?",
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
    Execution::authorizeCall(&mut transaction, &call.spec).await?;
    Execution::checkWorkspace(&mut transaction, &call).await?;
    OperationContext::check(&mut transaction, &call, &attempt).await?;
    sqlx::query("INSERT INTO GatewayOperationRequests(AttemptId,Body) VALUES(?,?)")
        .bind(id)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
