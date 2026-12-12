//! Terminal native evidence settles costs without fabricating a conversation turn.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{RemoteOperation, RemoteTermination};

pub(super) async fn Terminate(
    Store: &Store,
    Id: &str,
    Value: &RemoteTermination,
    Timestamp: u64,
) -> Result<()> {
    if !matches!(
        Value.State.as_str(),
        "Cancelled" | "Failed" | "Incomplete" | "Completed"
    ) || Value.Response.len() > ArmillaryServerPorts::Limits::NativeRawResponseBytes
        || Value.Response.is_empty()
        || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
    {
        return Err(Invalid("Invalid terminal operation evidence"));
    }
    ArmillaryServerPorts::Gateway::ValidateUsage(&Value.Usage)?;
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Saved: RemoteOperation =
        Decode(&Body.ok_or_else(|| Invalid("Remote identity is not known"))?)?;
    if Saved.Operation.Origin != Value.Origin || Saved.Operation.RemoteId != Value.RemoteId {
        return Err(Invalid(
            "Terminal evidence changed its frozen remote identity",
        ));
    }
    let Payload = json!({"RemoteTermination":Value});
    if let Some(Body) =
        sqlx::query_scalar::<_, String>("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    {
        let Prior: AcceptedResponse = Decode(&Body)?;
        if Prior.Payload != Payload {
            return Err(Invalid("Remote operation has a different final receipt"));
        }
        // Retry a failed cost projection using its original receipt, never a new timestamp.
        Reconcile(&mut Transaction, &Attempt, &Prior).await?;
        Transaction.Commit().await.map_err(Database)?;
        return Ok(());
    }
    if Timestamp < Saved.UpdatedAtUnixMs
        || !matches!(
            Attempt.State,
            GatewayAttemptState::Dispatched
                | GatewayAttemptState::Streaming
                | GatewayAttemptState::Uncertain
        )
    {
        return Err(Invalid(
            "Remote operation no longer accepts terminal evidence",
        ));
    }
    if Value.State == "Completed" && Saved.CancelReason.is_none() {
        let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
        if !Operations::OwnerCancelled(&mut Transaction, &Call.Spec.Intent.Owner).await? {
            return Err(Invalid(
                "A successful remote result needs durable cancellation before cost-only settlement",
            ));
        }
    }
    let Fingerprint = ResponseDigest(&Payload)?;
    let Response = AcceptedResponse {
        Payload,
        Settlement: GatewaySettlement {
            OperationId: format!("remoteTerminal:{}", Digest(Id.as_bytes())),
            AttemptId: Id.into(),
            State: "Settled".into(),
            DispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            Usage: Value.Usage.clone(),
            Costs: ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(
                &Attempt,
                &Value.Usage,
            )?,
            ResultDigest: Some(Fingerprint.clone()),
            ErrorCode: Some(
                ArmillaryServerPorts::Gateway::Operations::RemoteTerminalCode(&Value.State)?.into(),
            ),
            SettledAtUnixMs: Timestamp,
        },
    };
    sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
        .bind(Id)
        .bind(Bounded(&Response, crate::Limits::GatewayRecordBytes)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Reconcile(&mut Transaction, &Attempt, &Response).await?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}

pub(super) async fn Reconcile(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Response: &AcceptedResponse,
) -> Result<()> {
    let Id = &Attempt.AttemptId;
    let Confirmed: bool =
        sqlx::query_scalar("SELECT ModelConfirmed FROM GatewayAttempts WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Confirmed {
        Settlement::SettleTransaction(Transaction, &Response.Settlement).await?;
        return Ok(());
    }
    let Fingerprint = Response
        .Settlement
        .ResultDigest
        .as_deref()
        .ok_or_else(|| Invalid("Remote terminal digest is absent"))?;
    // Retain the only final native receipt even if a derived cost projection fails.
    Savepoint(Transaction, "remoteCost").await?;
    let Result = async {
        Charge(
            Transaction,
            Attempt,
            &Response.Settlement.Usage,
            Fingerprint,
        )
        .await?;
        sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Settlement::SettleTransaction(Transaction, &Response.Settlement).await?;
        Result::<()>::Ok(())
    }
    .await;
    if let Err(Error) = EndSavepoint(Transaction, "remoteCost", Result).await? {
        let mut Pending = Attempt.clone();
        Pending.ErrorCode = Some("Gateway.AccountingPending".into());
        Pending.ResultDigest = Response.Settlement.ResultDigest.clone();
        Pending.DispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
        SaveAttempt(Transaction, &Pending).await?;
        sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
            .bind(Error.Code)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        sqlx::query(
            "UPDATE GatewayReservations SET Status='Unknown' WHERE AttemptId=? AND Status='Held'",
        )
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    }
    Ok(())
}

async fn Charge(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Usage: &GatewayUsage,
    Fingerprint: &str,
) -> Result<()> {
    // Only complete, reported top-level output tokens can release a reservation.
    let Actual = Usage
        .Quantities
        .iter()
        .find(|Quantity| {
            Quantity.Metric == "Output"
                && Quantity.Unit == "Token"
                && Quantity.IncludedIn.is_none()
                && Quantity.Provenance == GatewayUsageProvenance::Reported
        })
        .and_then(|Quantity| Quantity.Quantity.as_deref())
        .and_then(|Text| Text.parse::<u64>().ok());
    if let Some(Reference) = &Attempt.ExecutionBudget {
        let Row = sqlx::query(
            "SELECT ReservedTokens,ResultDigest FROM BudgetSamples WHERE AccountId=? AND Id=?",
        )
        .bind(&Reference.AccountId)
        .bind(&Reference.ReservationId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Row.get::<i64, _>("ReservedTokens") as u64 != Reference.ReservedOutputTokens
            || Row.get::<Option<String>, _>("ResultDigest").is_some()
        {
            return Err(Invalid(
                "Remote receipt changed a confirmed sampling reservation",
            ));
        }
        if let Some(Actual) = Actual {
            crate::Budgets::ChargeKnownReservation(
                Transaction,
                &Reference.AccountId,
                Reference.ReservedOutputTokens,
                Actual,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE BudgetSamples SET OutputTokens=?,ResultDigest=? WHERE AccountId=? AND Id=?",
        )
        .bind(Actual.map(|Tokens| Tokens as i64))
        .bind(Actual.map(|_| format!("remoteTerminal:{Fingerprint}")))
        .bind(&Reference.AccountId)
        .bind(&Reference.ReservationId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Call = CallTransaction(Transaction, &Attempt.CallId).await?;
        if let GatewayCallOwner::Agent(Owner) = Call.Spec.Intent.Owner {
            sqlx::query("UPDATE AgentActivities SET OutputTokens=?,State='Interrupted' WHERE AgentId=? AND ExecutionId=? AND Id=? AND Kind='Model' AND Result IS NULL")
                .bind(Actual.map(|Tokens| Tokens as i64)).bind(Owner.AgentId).bind(Owner.ExecutionId)
                .bind(&Reference.ReservationId).execute(&mut **Transaction).await.map_err(Database)?;
        }
    } else if let Some(Reference) = &Attempt.WorkflowBudget {
        if Actual.is_some_and(|Tokens| Tokens > Reference.ReservedOutputTokens) {
            return Err(Fault::New(
                "Budget.Output",
                "Remote workflow cost exceeds its reservation",
            ));
        }
        let Changed = sqlx::query("UPDATE WorkflowActivities SET OutputTokens=?,State='Interrupted' WHERE JobId=? AND StepPath=? AND Id=? AND Kind='Model' AND Result IS NULL AND OutputTokens IS NULL AND ReservedTokens=?")
            .bind(Actual.map(|Tokens| Tokens as i64)).bind(&Reference.JobId).bind(&Reference.StepId)
            .bind(&Reference.ReservationId).bind(Reference.ReservedOutputTokens as i64)
            .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Invalid("Remote workflow reservation is already confirmed"));
        }
    } else if Attempt.SelectorBudget.is_some() {
        return Err(Invalid(
            "Selector profile cannot create background operations",
        ));
    }
    Ok(())
}
