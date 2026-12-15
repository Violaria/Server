//! Freeze recovery authority before creation, never at the time of a late reply.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{RemoteOperation, RemoteOperationAccess};

fn IsBackground(Attempt: &GatewayAttempt) -> bool {
    Attempt.Decision.Target.Profile.as_deref() == Some("Background")
        || (Attempt.Decision.Target.Driver == "Armillary"
            && (Attempt.ExecutionBudget.is_some() || Attempt.WorkflowBudget.is_some()))
}
fn Conflict(Message: &str) -> Fault {
    Fault::New("Model.OperationContext", Message)
}
async fn Source(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
) -> Result<String> {
    let Messages = match Owner {
        GatewayCallOwner::Run(Owner) => {
            crate::Compaction::Projection(Transaction, &Owner.SessionId).await?
        }
        GatewayCallOwner::Agent(Owner) => {
            crate::Agents::Projection(Transaction, &Owner.AgentId).await?
        }
        GatewayCallOwner::Workflow(Owner) => {
            let Rows: Vec<String> = sqlx::query_scalar(
                "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? ORDER BY Ordinal",
            )
            .bind(&Owner.JobId)
            .bind(&Owner.StepId)
            .fetch_all(&mut **Transaction)
            .await
            .map_err(Database)?;
            Rows.iter()
                .map(|Encoded| Decode(Encoded))
                .collect::<Result<Vec<Message>>>()?
        }
        _ => {
            return Err(Conflict(
                "Background inference requires an execution journal",
            ));
        }
    };
    Ok(ArmillaryServerPorts::Compaction::SourceDigest(&Messages))
}
pub(super) async fn Prepare(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Attempt: &GatewayAttempt,
) -> Result<()> {
    if !IsBackground(Attempt)
        || !matches!(
            Call.Spec.Intent.Purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Ok(());
    }
    let Deadline = if let Some(Reference) = &Attempt.ExecutionBudget {
        let Budget = crate::Budgets::State(Transaction, &Reference.AccountId).await?;
        Budget.Deadline()?;
        u64::try_from(Budget.DeadlineAt.timestamp_millis()).map_err(Database)?
    } else if let Some(Reference) = &Attempt.WorkflowBudget {
        let Deadline: Option<i64> = sqlx::query_scalar("SELECT ModelDeadlineMs FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Id=? AND Kind='Model'")
            .bind(&Reference.JobId).bind(&Reference.StepId).bind(&Reference.ReservationId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        Deadline.ok_or_else(|| Conflict("Workflow sampling has no original deadline"))? as u64
    } else {
        return Err(Conflict(
            "Background inference requires an original sampling reservation",
        ));
    };
    if Deadline <= crate::MemoryFederation::NowMs() {
        return Err(Fault::New(
            "Budget.Timeout",
            "Original operation deadline expired",
        ));
    }
    let Source = Source(Transaction, &Call.Spec.Intent.Owner).await?;
    sqlx::query(
        "INSERT INTO GatewayOperationContexts(AttemptId,SourceDigest,DeadlineMs) VALUES(?,?,?)",
    )
    .bind(&Attempt.AttemptId)
    .bind(Source)
    .bind(Deadline as i64)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(())
}
/// Called before a first send and before every retrieval. It cannot refresh time.
pub(super) async fn Check(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Attempt: &GatewayAttempt,
) -> Result<Option<u64>> {
    if !IsBackground(Attempt)
        || !matches!(
            Call.Spec.Intent.Purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        )
    {
        return Ok(None);
    }
    let Row = sqlx::query(
        "SELECT SourceDigest,DeadlineMs FROM GatewayOperationContexts WHERE AttemptId=?",
    )
    .bind(&Attempt.AttemptId)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?
    .ok_or_else(|| Conflict("Remote operation has no recovery context"))?;
    let Deadline = Row.get::<i64, _>("DeadlineMs") as u64;
    if Deadline <= crate::MemoryFederation::NowMs() {
        return Err(Fault::New(
            "Budget.Timeout",
            "Original operation deadline expired",
        ));
    }
    if Row.get::<String, _>("SourceDigest") != Source(Transaction, &Call.Spec.Intent.Owner).await? {
        return Err(Conflict(
            "Inference source changed since original admission",
        ));
    }
    Ok(Some(Deadline))
}
pub(super) async fn Authorize(
    Store: &Store,
    Id: &str,
    Authority: &DispatchAuthority,
) -> Result<RemoteOperationAccess> {
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Access = AuthorizeTransaction(Store, &mut Transaction, Id, Authority).await?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(Access)
}
pub(super) async fn AuthorizeTransaction(
    Store: &Store,
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    Authority: &DispatchAuthority,
) -> Result<RemoteOperationAccess> {
    AuthorizeTransactionMode(Store, Transaction, Id, Authority, false).await
}
async fn AuthorizeTransactionMode(
    Store: &Store,
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    Authority: &DispatchAuthority,
    Replay: bool,
) -> Result<RemoteOperationAccess> {
    let Attempt = AttemptTransaction(Transaction, Id).await?;
    let mut Call = CallTransaction(Transaction, &Attempt.CallId).await?;
    if Call.Spec.Intent.Owner != Authority.Owner {
        return Err(Fault::New(
            "Gateway.Owner",
            "Remote inference belongs to another journal",
        ));
    }
    if Operations::OwnerCancelled(Transaction, &Call.Spec.Intent.Owner).await? {
        return Err(Fault::Cancelled());
    }
    Call.Spec.Intent.ExecutionFence = Authority.Fence.clone();
    Execution::AuthorizeCall(Transaction, &Call.Spec).await?;
    Execution::CheckWorkspace(Transaction, &Call).await?;
    CurrentTarget(Transaction, &Attempt.Decision).await?;
    if !matches!(
        Attempt.State,
        GatewayAttemptState::Dispatched
            | GatewayAttemptState::Streaming
            | GatewayAttemptState::Uncertain
    ) {
        return Err(Conflict("Remote inference is not pending"));
    }
    let Accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Accepted && !Replay {
        return Err(Conflict(
            "Replay the saved result instead of querying again",
        ));
    }
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Operation: RemoteOperation = Decode(
        &Body.ok_or_else(|| Conflict("Remote identity is unknown; creation cannot be repeated"))?,
    )?;
    if Operation.CancelReason.is_some() {
        return Err(Fault::Cancelled());
    }
    let Deadline = Check(Transaction, &Call, &Attempt)
        .await?
        .ok_or_else(|| Conflict("Inference profile has no background recovery authority"))?;
    let Budget = Attempt
        .ExecutionBudget
        .clone()
        .map(ExecutionReservation::Account)
        .or_else(|| {
            Attempt
                .WorkflowBudget
                .clone()
                .map(ExecutionReservation::Workflow)
        });
    Execution::Reserve(Store, Transaction, &Call, &Budget, &Attempt.Decision).await?;
    Ok(RemoteOperationAccess {
        Operation,
        DeadlineUnixMs: Deadline,
    })
}

impl Store {
    pub async fn AuthorizeRemoteReplay(
        &self,
        Id: &str,
        Authority: &DispatchAuthority,
    ) -> Result<()> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        AuthorizeTransactionMode(self, &mut Transaction, Id, Authority, true).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
