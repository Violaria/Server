use super::*;
use ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest;

/// Every remote operation froze its request before creation was dispatched.
pub(super) async fn Load(Store: &Store, Id: &str) -> Result<RemoteModelRequest> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayOperationRequests WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&Store.Pool)
            .await
            .map_err(Database)?;
    Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Model.OperationContext",
            "Remote operation has no frozen original request",
        )
    })?)
}
pub(super) async fn Bind(Store: &Store, Id: &str, Request: &RemoteModelRequest) -> Result<()> {
    let Body = Bounded(Request, crate::Limits::GatewayRecordBytes)?;
    if Request.RemainingTokens == 0 {
        return Err(Invalid(
            "Remote request must retain its original output allowance",
        ));
    }
    ValidateDocument("SessionSnapshot", &json!(Request.Snapshot)).map_err(Invalid)?;
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
    if (Attempt.Decision.Target.Profile.as_deref() != Some("Background")
        && Attempt.Decision.Target.Driver != "Armillary")
        || Request.InputDigest() != Call.Spec.Intent.RequestDigest
        || Call.WorkspaceId.as_deref() != Some(Request.WorkspaceId.as_str())
        || Call.Spec.SelectionId.as_deref()
            != Request
                .GatewaySelection
                .as_ref()
                .map(|Selection| Selection.Intent.Id.as_str())
    {
        return Err(Invalid(
            "Remote request differs from its admitted inference input",
        ));
    }
    if let Some(Selected) = &Request.GatewaySelection
        && Selection::Load(&mut Transaction, &Selected.Intent.Id).await? != *Selected
    {
        return Err(Invalid("Remote request changed its frozen model selection"));
    }
    let Owned = match &Call.Spec.Intent.Owner {
        GatewayCallOwner::Run(Owner) => {
            Owner.SessionId == Request.SessionId && Owner.RunId == Request.RunId
        }
        GatewayCallOwner::Agent(Owner) => Owner.SessionId == Request.SessionId,
        GatewayCallOwner::Workflow(Owner) => Owner.SessionId == Request.SessionId,
        _ => false,
    };
    if !Owned {
        return Err(Invalid("Remote request belongs to another execution"));
    }
    if let Some(Saved) = sqlx::query_scalar::<_, String>(
        "SELECT Body FROM GatewayOperationRequests WHERE AttemptId=?",
    )
    .bind(Id)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?
    {
        if Saved != Body {
            return Err(Invalid("A frozen remote request cannot be replaced"));
        }
        Transaction.Rollback().await.map_err(Database)?;
        return Ok(());
    }
    if Attempt.State != GatewayAttemptState::Prepared {
        return Err(Invalid(
            "Remote input must be frozen before creation is dispatched",
        ));
    }
    Execution::AuthorizeCall(&mut Transaction, &Call.Spec).await?;
    Execution::CheckWorkspace(&mut Transaction, &Call).await?;
    OperationContext::Check(&mut Transaction, &Call, &Attempt).await?;
    sqlx::query("INSERT INTO GatewayOperationRequests(AttemptId,Body) VALUES(?,?)")
        .bind(Id)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
