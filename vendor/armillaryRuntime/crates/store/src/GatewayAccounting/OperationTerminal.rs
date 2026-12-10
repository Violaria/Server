//! Terminal native evidence settles costs without fabricating a conversation turn.
use super::*;
use ArmillaryCore::Gateway::Operations::{RemoteOperation, RemoteTermination};

pub(super) async fn terminate(
    store: &Store,
    id: &str,
    value: &RemoteTermination,
    timestamp: u64,
) -> Result<()> {
    if !matches!(
        value.state.as_str(),
        "cancelled" | "failed" | "incomplete" | "completed"
    ) || value.response.len() > ArmillaryCore::Limits::NATIVE_RAW_RESPONSE_BYTES
        || value.response.is_empty()
        || timestamp > ArmillaryCore::Limits::EXACT_INTEGER
    {
        return Err(invalid("Invalid terminal operation evidence"));
    }
    ArmillaryCore::Gateway::validateUsage(&value.usage)?;
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let saved: RemoteOperation =
        decode(&body.ok_or_else(|| invalid("Remote identity is not known"))?)?;
    if saved.operation.origin != value.origin || saved.operation.remoteId != value.remoteId {
        return Err(invalid(
            "Terminal evidence changed its frozen remote identity",
        ));
    }
    let payload = json!({"remoteTermination":value});
    if let Some(body) =
        sqlx::query_scalar::<_, String>("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
    {
        let prior: AcceptedResponse = decode(&body)?;
        if prior.payload != payload {
            return Err(invalid("Remote operation has a different final receipt"));
        }
        // Retry a failed cost projection using its original receipt, never a new timestamp.
        reconcile(&mut transaction, &attempt, &prior).await?;
        transaction.commit().await.map_err(database)?;
        return Ok(());
    }
    if timestamp < saved.updatedAtUnixMs
        || !matches!(
            attempt.state,
            GatewayAttemptState::Dispatched
                | GatewayAttemptState::Streaming
                | GatewayAttemptState::Uncertain
        )
    {
        return Err(invalid(
            "Remote operation no longer accepts terminal evidence",
        ));
    }
    if value.state == "completed" && saved.cancelReason.is_none() {
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        if !Operations::ownerCancelled(&mut transaction, &call.spec.intent.owner).await? {
            return Err(invalid(
                "A successful remote result needs durable cancellation before cost-only settlement",
            ));
        }
    }
    let fingerprint = responseDigest(&payload)?;
    let response = AcceptedResponse {
        payload,
        settlement: GatewaySettlement {
            operationId: format!("remoteTerminal:{}", digest(id.as_bytes())),
            attemptId: id.into(),
            state: "settled".into(),
            dispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            usage: value.usage.clone(),
            costs: ArmillaryCore::Gateway::Accounting::attemptEstimate(&attempt, &value.usage)?,
            resultDigest: Some(fingerprint.clone()),
            errorCode: Some(
                ArmillaryCore::Gateway::Operations::remoteTerminalCode(&value.state)?.into(),
            ),
            settledAtUnixMs: timestamp,
        },
    };
    sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
        .bind(id)
        .bind(bounded(&response, crate::Limits::GATEWAY_RECORD_BYTES)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    reconcile(&mut transaction, &attempt, &response).await?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}

pub(super) async fn reconcile(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    response: &AcceptedResponse,
) -> Result<()> {
    let id = &attempt.attemptId;
    let confirmed: bool =
        sqlx::query_scalar("SELECT ModelConfirmed FROM GatewayAttempts WHERE Id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if confirmed {
        Settlement::settleTransaction(transaction, &response.settlement).await?;
        return Ok(());
    }
    let fingerprint = response
        .settlement
        .resultDigest
        .as_deref()
        .ok_or_else(|| invalid("Remote terminal digest is absent"))?;
    // Retain the only final native receipt even if a derived cost projection fails.
    savepoint(transaction, "remoteCost").await?;
    let result = async {
        charge(
            transaction,
            attempt,
            &response.settlement.usage,
            fingerprint,
        )
        .await?;
        sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        Settlement::settleTransaction(transaction, &response.settlement).await?;
        Result::<()>::Ok(())
    }
    .await;
    if let Err(error) = endSavepoint(transaction, "remoteCost", result).await? {
        let mut pending = attempt.clone();
        pending.errorCode = Some("gateway.accountingPending".into());
        pending.resultDigest = response.settlement.resultDigest.clone();
        pending.dispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
        saveAttempt(transaction, &pending).await?;
        sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
            .bind(error.code)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query(
            "UPDATE GatewayReservations SET Status='unknown' WHERE AttemptId=? AND Status='held'",
        )
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    }
    Ok(())
}

async fn charge(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    usage: &GatewayUsage,
    fingerprint: &str,
) -> Result<()> {
    // Only complete, reported top-level output tokens can release a reservation.
    let actual = usage
        .quantities
        .iter()
        .find(|quantity| {
            quantity.metric == "output"
                && quantity.unit == "token"
                && quantity.includedIn.is_none()
                && quantity.provenance == GatewayUsageProvenance::Reported
        })
        .and_then(|quantity| quantity.quantity.as_deref())
        .and_then(|text| text.parse::<u64>().ok());
    if let Some(reference) = &attempt.executionBudget {
        let row = sqlx::query(
            "SELECT ReservedTokens,ResultDigest FROM BudgetSamples WHERE AccountId=? AND Id=?",
        )
        .bind(&reference.accountId)
        .bind(&reference.reservationId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if row.get::<i64, _>("ReservedTokens") as u64 != reference.reservedOutputTokens
            || row.get::<Option<String>, _>("ResultDigest").is_some()
        {
            return Err(invalid(
                "Remote receipt changed a confirmed sampling reservation",
            ));
        }
        if let Some(actual) = actual {
            crate::Budgets::chargeKnownReservation(
                transaction,
                &reference.accountId,
                reference.reservedOutputTokens,
                actual,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE BudgetSamples SET OutputTokens=?,ResultDigest=? WHERE AccountId=? AND Id=?",
        )
        .bind(actual.map(|tokens| tokens as i64))
        .bind(actual.map(|_| format!("remoteTerminal:{fingerprint}")))
        .bind(&reference.accountId)
        .bind(&reference.reservationId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let call = callTransaction(transaction, &attempt.callId).await?;
        if let GatewayCallOwner::Agent(owner) = call.spec.intent.owner {
            sqlx::query("UPDATE AgentActivities SET OutputTokens=?,State='interrupted' WHERE AgentId=? AND ExecutionId=? AND Id=? AND Kind='model' AND Result IS NULL")
                .bind(actual.map(|tokens| tokens as i64)).bind(owner.agentId).bind(owner.executionId)
                .bind(&reference.reservationId).execute(&mut **transaction).await.map_err(database)?;
        }
    } else if let Some(reference) = &attempt.workflowBudget {
        if actual.is_some_and(|tokens| tokens > reference.reservedOutputTokens) {
            return Err(Fault::new(
                "budget.output",
                "Remote workflow cost exceeds its reservation",
            ));
        }
        let changed = sqlx::query("UPDATE WorkflowActivities SET OutputTokens=?,State='interrupted' WHERE JobId=? AND StepPath=? AND Id=? AND Kind='model' AND Result IS NULL AND OutputTokens IS NULL AND ReservedTokens=?")
            .bind(actual.map(|tokens| tokens as i64)).bind(&reference.jobId).bind(&reference.stepId)
            .bind(&reference.reservationId).bind(reference.reservedOutputTokens as i64)
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(invalid("Remote workflow reservation is already confirmed"));
        }
    } else if attempt.selectorBudget.is_some() {
        return Err(invalid(
            "Selector profile cannot create background operations",
        ));
    }
    Ok(())
}
