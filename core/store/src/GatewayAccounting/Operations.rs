use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    DeadlineElapsed, OwnerCancelledReason, RemoteOperation, ValidateProgress, ValidateSuccessor,
};

pub(super) async fn Checkpoint(
    Store: &Store,
    Id: &str,
    Operation: &ModelOperationResult,
    Timestamp: u64,
) -> Result<()> {
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    CheckpointTransaction(&mut Transaction, Id, Operation, Timestamp, false).await?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
pub(super) async fn CheckpointTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    Operation: &ModelOperationResult,
    Timestamp: u64,
    Framed: bool,
) -> Result<()> {
    ValidateProgress(Operation)?;
    if Timestamp > ArmillaryServerPorts::Limits::ExactInteger {
        return Err(Invalid("Invalid operation timestamp"));
    }
    let Attempt = AttemptTransaction(Transaction, Id).await?;
    let Call = CallTransaction(Transaction, &Attempt.CallId).await?;
    let Target = &Attempt.Decision.Target;
    let Origin = &Operation.Origin;
    let (_, Binding) = ArmillaryServerPorts::Gateway::TargetVersion(&Target.Target);
    if !matches!(Target.Target, GatewayTargetVersion::Model(_))
        || Origin.Instance != Target.Instance
        || Origin.Binding != *Binding
        || Origin.Driver != Target.Driver
        || Target.Model.as_deref() != Some(Origin.Model.as_str())
        || Target.Profile.as_deref() != Some(Origin.Profile.as_str())
        || matches!(&Call.Spec.Intent.Owner, GatewayCallOwner::Run(Owner) if Owner.RunId != Origin.RunId)
        || !matches!(
            Call.Spec.Intent.Purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Err(Invalid(
            "Remote operation differs from its frozen inference target",
        ));
    }
    if !matches!(
        Attempt.State,
        GatewayAttemptState::Dispatched
            | GatewayAttemptState::Streaming
            | GatewayAttemptState::Uncertain
    ) || Attempt
        .DispatchedAtUnixMs
        .is_none_or(|Sent| Timestamp < Sent)
    {
        return Err(Invalid(
            "Remote operation requires an unsettled dispatched attempt",
        ));
    }
    let Accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Accepted {
        return Err(Invalid("A final inference receipt cannot become pending"));
    }
    let Taken: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations WHERE AttemptId<>? AND json_extract(Body,'$.Operation.Origin.Instance.Id')=? AND json_extract(Body,'$.Operation.Origin.Instance.Revision')=? AND json_extract(Body,'$.Operation.RemoteId')=?)")
        .bind(Id).bind(&Origin.Instance.Id).bind(Origin.Instance.Revision as i64)
        .bind(&Operation.RemoteId).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Taken {
        return Err(Invalid(
            "Remote identity already belongs to another inference attempt",
        ));
    }
    let Prior: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Prior: Option<RemoteOperation> = Prior.as_deref().map(Decode).transpose()?;
    if let Some(Prior) = &Prior {
        ValidateSuccessor(Prior, Operation)?;
        if !Framed && Prior.Operation.Cursor != Operation.Cursor {
            let HasFrames: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM GatewayOperationFrames WHERE AttemptId=?)",
            )
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if HasFrames {
                return Err(Invalid("Native stream cursor requires an atomic frame"));
            }
        }

        if Timestamp < Prior.UpdatedAtUnixMs {
            return Err(Invalid(
                "Remote operation progress predates its durable receipt",
            ));
        }
    }
    let mut CancelReason = Prior.and_then(|Operation| Operation.CancelReason);
    if CancelReason.is_none() && OwnerCancelled(Transaction, &Call.Spec.Intent.Owner).await? {
        CancelReason = Some(OwnerCancelledReason.into());
    }
    let Value = RemoteOperation {
        AttemptId: Id.into(),
        Operation: Operation.clone(),
        CancelReason,
        UpdatedAtUnixMs: Timestamp,
    };
    // Receipt persistence is allowed after owner cancellation: otherwise a racing
    // create reply loses the only identity that can cancel/reconcile its liability.
    // This does not authorize polling or execution, which must check the owner.
    sqlx::query("INSERT INTO GatewayRemoteOperations(AttemptId,Body) VALUES(?,?) ON CONFLICT(AttemptId) DO UPDATE SET Body=excluded.Body")
        .bind(Id).bind(Bounded(&Value, crate::Limits::GatewayRemoteOperationBytes)?).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}

pub(super) async fn OwnerCancelled(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
) -> Result<bool> {
    let (Session, Cancelled) = match Owner {
        GatewayCallOwner::Run(Owner) => (
            &Owner.SessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?) OR EXISTS(SELECT 1 FROM Runs WHERE Id=? AND State='Cancelled')")
                .bind(&Owner.RunId).bind(&Owner.RunId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        ),
        GatewayCallOwner::Agent(Owner) => (
            &Owner.SessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?) OR EXISTS(SELECT 1 FROM AgentExecutions WHERE Id=? AND State='Cancelled')")
                .bind(&Owner.ExecutionId).bind(&Owner.ExecutionId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        ),
        GatewayCallOwner::Workflow(Owner) => (
            &Owner.SessionId,
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR State='Cancelled'))")
                .bind(&Owner.JobId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        ),
        _ => return Ok(false),
    };
    if Cancelled {
        return Ok(true);
    }
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=? AND State IN ('Closing','Closed'))",
    )
    .bind(Session)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)
}

pub(super) async fn Load(Store: &Store, Id: &str) -> Result<Option<RemoteOperation>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&Store.Pool)
            .await
            .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}

pub(super) async fn Cancel(Store: &Store, Id: &str, Reason: &str, Timestamp: u64) -> Result<()> {
    if !matches!(Reason, OwnerCancelledReason | DeadlineElapsed)
        || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
    {
        return Err(Invalid("Invalid remote cleanup intent"));
    }
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let mut Saved: RemoteOperation =
        Decode(&Body.ok_or_else(|| Invalid("Remote identity is not known"))?)?;
    // The first cleanup cause survives repeated requests and late progress.
    if Saved.CancelReason.is_none() {
        Saved.CancelReason = Some(Reason.into());
        Saved.UpdatedAtUnixMs = Saved.UpdatedAtUnixMs.max(Timestamp);
        sqlx::query("UPDATE GatewayRemoteOperations SET Body=? WHERE AttemptId=?")
            .bind(Bounded(&Saved, crate::Limits::GatewayRemoteOperationBytes)?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
