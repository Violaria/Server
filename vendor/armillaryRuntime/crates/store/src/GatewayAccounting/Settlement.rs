use super::*;

async fn validateSettlement(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    value: &GatewaySettlement,
) -> Result<()> {
    ValidateDocument("GatewaySettlement", &json!(value)).map_err(invalid)?;
    ArmillaryCore::Gateway::validateUsage(&value.usage)?;
    if value.attemptId != attempt.attemptId
        || value.settledAtUnixMs < ArmillaryCore::Gateway::earliestSettlement(attempt)
    {
        return Err(invalid("Settlement identity or timestamp changed"));
    }
    if value.dispatchEvidence == GatewayDispatchEvidence::NotSent {
        let provenUnsent = if attempt.dispatchedAtUnixMs.is_some() {
            let body: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
                    .bind(&attempt.attemptId)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            body.as_deref()
                .map(decode::<ArmillaryCore::Gateway::Health::FailureRecord>)
                .transpose()?
                .is_some_and(|failureRecord| {
                    failureRecord.evidence.kind
                        == ArmillaryCore::Gateway::Health::FailureKind::BeforeRequest
                        && failureRecord.errorCode != "run.cancelled"
                        && attempt.streamStartedAtUnixMs.is_none()
                })
        } else {
            true
        };
        if !provenUnsent
            || Accounting::observed(transaction, &attempt.attemptId)
                .await?
                .is_some()
            || value.resultDigest.is_some()
            || value.state == "uncertain"
        {
            return Err(Fault::new(
                "gateway.evidence",
                "A possibly sent request cannot become not-sent",
            ));
        }
        if value.usage.quantities.iter().any(|quantity| {
            quantity.quantity.as_deref().is_some_and(|value| {
                value
                    .parse::<Amount>()
                    .is_ok_and(|amount| amount != Amount::ZERO)
            })
        }) || value.costs.iter().any(|cost| {
            cost.amount.as_deref().is_some_and(|value| {
                value
                    .parse::<Amount>()
                    .is_ok_and(|amount| amount != Amount::ZERO)
            })
        }) {
            return Err(invalid("Unsent attempt cannot report provider consumption"));
        }
    } else if attempt.dispatchedAtUnixMs.is_none() {
        return Err(Fault::new(
            "gateway.evidence",
            "No durable dispatch intent exists",
        ));
    }
    if value.state == "settled"
        && value.dispatchEvidence == GatewayDispatchEvidence::MayHaveExecuted
    {
        return Err(invalid("Ambiguous dispatch is not a settled outcome"));
    }
    if value.state == "uncertain"
        && value.dispatchEvidence != GatewayDispatchEvidence::MayHaveExecuted
    {
        return Err(invalid(
            "Uncertainty must preserve ambiguous dispatch evidence",
        ));
    }
    if value.dispatchEvidence == GatewayDispatchEvidence::ResponseAccepted
        && value.resultDigest.is_none()
    {
        return Err(invalid("Accepted response requires a result digest"));
    }
    Ok(())
}
pub(super) async fn accept(store: &Store, response: &AcceptedResponse) -> Result<()> {
    acceptChecked(store, response, None).await
}
pub(super) async fn acceptChecked(
    store: &Store,
    response: &AcceptedResponse,
    authority: Option<&DispatchAuthority>,
) -> Result<()> {
    if response.payload.get("remoteTermination").is_some() {
        return Err(invalid(
            "Remote termination requires its identity and budget transaction",
        ));
    }
    let body = bounded(response, crate::Limits::GATEWAY_RECORD_BYTES)?;
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, &response.settlement.attemptId).await?;
    let call = callTransaction(&mut transaction, &attempt.callId).await?;
    if matches!(
        call.spec.intent.purpose,
        GatewayPurpose::Generate | GatewayPurpose::Summarize
    ) && response.payload["result"]["kind"] == "operation"
    {
        return Err(Fault::new(
            "model.operationPending",
            "A remote operation receipt cannot settle inference",
        ));
    }
    validateSettlement(&mut transaction, &attempt, &response.settlement).await?;
    if response.settlement.state != "settled"
        || response.settlement.dispatchEvidence != GatewayDispatchEvidence::ResponseAccepted
        || response.settlement.resultDigest.as_deref()
            != Some(digest(encode(&response.payload)?.as_bytes()).as_str())
    {
        return Err(invalid("Accepted response payload and receipt disagree"));
    }
    if let Some(authority) = authority {
        OperationContext::authorizeTransaction(
            store,
            &mut transaction,
            &attempt.attemptId,
            authority,
        )
        .await?;
    }
    if let Some(saved) =
        sqlx::query_scalar::<_, String>("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(&attempt.attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
    {
        if saved == body {
            return Ok(());
        }
        return Err(Fault::new(
            "gateway.resultConflict",
            "Attempt already has a different response",
        ));
    }
    if matches!(
        attempt.state,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        return Err(Fault::new(
            "gateway.state",
            "Terminal attempt cannot accept a different result",
        ));
    }
    sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
        .bind(&attempt.attemptId)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    if response
        .payload
        .pointer("/result/kind")
        .and_then(Value::as_str)
        == Some("candidates")
        && matches!(attempt.decision.target.target, GatewayTargetRef::Model(_))
    {
        Candidates::ensure(&mut transaction, &attempt, true).await?;
    }
    Selectors::accept(&mut transaction, &attempt, response).await?;
    savepoint(&mut transaction, "gatewayHealthProjection").await?;
    let projected = Health::outcome(
        &mut transaction,
        &attempt,
        Some(true),
        response.settlement.settledAtUnixMs,
    )
    .await;
    if let Err(error) = endSavepoint(&mut transaction, "gatewayHealthProjection", projected).await?
    {
        sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
            .bind(error.code)
            .bind(&attempt.attemptId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    transaction.commit().await.map_err(database)?;
    Ok(())
}
pub(super) async fn settle(store: &Store, value: &GatewaySettlement) -> Result<GatewayAttempt> {
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let result = settleTransaction(&mut transaction, value).await?;
    transaction.commit().await.map_err(database)?;
    Ok(result)
}
pub(super) async fn settleTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    value: &GatewaySettlement,
) -> Result<GatewayAttempt> {
    let request = bounded(value, crate::Limits::GATEWAY_SETTLEMENT_BYTES)?;
    if let Some(row) =
        sqlx::query("SELECT Request,Response FROM GatewaySettlements WHERE OperationId=?")
            .bind(&value.operationId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
    {
        if row.get::<String, _>("Request") != request {
            return Err(Fault::new(
                "gateway.settlementConflict",
                "Settlement operation was used for another receipt",
            ));
        }
        return decode(row.get("Response"));
    }
    let mut attempt = attemptTransaction(transaction, &value.attemptId).await?;
    validateSettlement(transaction, &attempt, value).await?;
    if matches!(
        attempt.state,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        return Err(Fault::new(
            "gateway.settlementConflict",
            "Terminal receipt is immutable",
        ));
    }
    let response: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(&attempt.attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    if value.dispatchEvidence == GatewayDispatchEvidence::ResponseAccepted {
        let response: AcceptedResponse = decode(&response.ok_or_else(|| {
            Fault::new(
                "gateway.resultMissing",
                "Persist the accepted result before settling usage",
            )
        })?)?;
        if response.settlement != *value {
            return Err(Fault::new(
                "gateway.resultConflict",
                "Usage differs from the accepted response",
            ));
        }
    } else if response.is_some() {
        return Err(Fault::new(
            "gateway.resultConflict",
            "An accepted result cannot be replaced by failure",
        ));
    }
    let linked = attempt.executionBudget.is_some()
        || attempt.workflowBudget.is_some()
        || attempt.selectorBudget.is_some();
    let confirmed: bool =
        sqlx::query_scalar("SELECT ModelConfirmed FROM GatewayAttempts WHERE Id=?")
            .bind(&attempt.attemptId)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if linked && value.dispatchEvidence == GatewayDispatchEvidence::ResponseAccepted && !confirmed {
        return Err(Fault::new(
            "gateway.executionPending",
            "The owning journal must accept the same model result",
        ));
    }
    if value.dispatchEvidence == GatewayDispatchEvidence::NotSent {
        Execution::releaseUnsent(transaction, &attempt).await?;
    }
    Quota::settle(transaction, &attempt, value).await?;
    attempt.state = serde_json::from_value(json!(value.state)).map_err(database)?;
    attempt.dispatchEvidence = value.dispatchEvidence.clone();
    attempt.settledAtUnixMs = Some(value.settledAtUnixMs);
    attempt.usage = Some(value.usage.clone());
    attempt.costs = Some(value.costs.clone());
    attempt.resultDigest = value.resultDigest.clone();
    attempt.errorCode = value.errorCode.clone();
    saveAttempt(transaction, &attempt).await?;
    project(transaction, &attempt).await?;
    let ok = if value.dispatchEvidence == GatewayDispatchEvidence::ResponseAccepted {
        if value.errorCode.as_deref() == Some(ArmillaryCore::Gateway::Operations::REMOTE_FAILED) {
            Some(false)
        } else if value.errorCode.is_some() {
            None
        } else {
            Some(true)
        }
    } else if value
        .errorCode
        .as_deref()
        .is_some_and(|code| code.starts_with("model.") || code.starts_with("capability."))
    {
        Some(false)
    } else {
        None
    };
    Health::outcome(transaction, &attempt, ok, value.settledAtUnixMs).await?;
    sqlx::query("UPDATE GatewayAttempts SET AccountingError=NULL WHERE Id=?")
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    sqlx::query(
        "INSERT INTO GatewaySettlements(OperationId,AttemptId,Request,Response) VALUES(?,?,?,?)",
    )
    .bind(&value.operationId)
    .bind(&attempt.attemptId)
    .bind(request)
    .bind(encode(&attempt)?)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(attempt)
}
/// Rebuildable normalized facts retain inclusion edges; consumers must not add subsets.
pub(super) async fn project(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<()> {
    sqlx::query("DELETE FROM GatewayUsageFacts WHERE AttemptId=?")
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    if let Some(usage) = &attempt.usage {
        for quantity in &usage.quantities {
            sqlx::query("INSERT INTO GatewayUsageFacts(AttemptId,Metric,Unit,Currency,Quantity,Provenance,IncludedIn) VALUES(?,?,?,'',?,?,?)")
                .bind(&attempt.attemptId).bind(&quantity.metric).bind(&quantity.unit).bind(&quantity.quantity).bind(wire(&quantity.provenance)?).bind(&quantity.includedIn).execute(&mut **transaction).await.map_err(database)?;
        }
    }
    // Each pinned price estimate remains in the immutable attempt body. Mixed
    // currencies and reported versus estimated costs are separate projection keys.
    let mut costs: BTreeMap<(String, String), Option<Amount>> = BTreeMap::new();
    for cost in ArmillaryCore::Gateway::settledCosts(attempt) {
        let Some(currency) = &cost.currency else {
            continue;
        };
        let entry = costs
            .entry((currency.clone(), cost.provenance.clone()))
            .or_insert(Some(Amount::ZERO));
        *entry = match (*entry, cost.amount.as_deref()) {
            (Some(total), Some(amount)) => Some(total.checkedAdd(amount.parse()?)?),
            _ => None,
        };
    }
    for ((currency, provenance), amount) in costs {
        sqlx::query("INSERT INTO GatewayUsageFacts(AttemptId,Metric,Unit,Currency,Quantity,Provenance) VALUES(?,?,'currency',?,?,?)")
            .bind(&attempt.attemptId).bind(format!("cost:{provenance}")).bind(currency).bind(amount.map(|value|value.to_string())).bind(provenance).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(())
}
/// Called inside the existing budget/result/message transaction. A derived-statistics
/// failure cannot roll back the accepted model output or cause another provider call.
pub(crate) async fn confirmModel(
    transaction: &mut Transaction<'_, Sqlite>,
    attemptId: &str,
    output: &ArmillaryCore::ModelOutput,
) -> Result<()> {
    guardRemoteCommit(transaction, attemptId).await?;
    let payload = ArmillaryCore::ModelOutcome::from(ArmillaryCore::ModelOutput {
        message: output.message.clone(),
        outputTokens: output.outputTokens,
    })
    .receipt();
    let existing: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let response = if let Some(body) = existing {
        let response: AcceptedResponse = decode(&body)?;
        if response.payload != payload {
            // Only a candidate result may differ from the journal's message; its
            // durable decision names the branch being confirmed.
            let outcome = ArmillaryCore::ModelOutcome::fromReceipt(&response.payload)?;
            if matches!(outcome.result, ModelInferenceResult::Message(_)) {
                return Err(Fault::new(
                    "gateway.resultConflict",
                    "Journal result differs from the durable provider response",
                ));
            }
            Candidates::confirm(transaction, attemptId, &outcome, output).await?;
        }
        response
    } else {
        let attempt = attemptTransaction(transaction, attemptId).await?;
        let Some(dispatched) = attempt.dispatchedAtUnixMs else {
            return Err(Fault::new(
                "gateway.evidence",
                "Journal cannot confirm an unsent attempt",
            ));
        };
        let timestamp = crate::MemoryFederation::nowMs().max(dispatched);
        let usage = ArmillaryCore::Gateway::Accounting::estimatedOutput(output.outputTokens);
        let response = AcceptedResponse {
            payload: payload.clone(),
            settlement: GatewaySettlement {
                operationId: format!("confirmed:{}", digest(attemptId.as_bytes())),
                attemptId: attemptId.into(),
                state: "settled".into(),
                dispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
                costs: ArmillaryCore::Gateway::Accounting::attemptEstimate(&attempt, &usage)?,
                usage,
                resultDigest: Some(digest(encode(&payload)?.as_bytes())),
                errorCode: None,
                settledAtUnixMs: timestamp,
            },
        };
        sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
            .bind(attemptId)
            .bind(bounded(&response, crate::Limits::GATEWAY_RECORD_BYTES)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        response
    };
    sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
        .bind(attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    savepoint(transaction, "gatewayAccounting").await?;
    let settled = settleTransaction(transaction, &response.settlement).await;
    match endSavepoint(transaction, "gatewayAccounting", settled).await? {
        Ok(_) => {}
        Err(error) => {
            let mut attempt = attemptTransaction(transaction, attemptId).await?;
            attempt.errorCode = Some("gateway.accountingPending".into());
            attempt.resultDigest = response.settlement.resultDigest.clone();
            attempt.dispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
            saveAttempt(transaction, &attempt).await?;
            sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
                .bind(error.code)
                .bind(attemptId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query("UPDATE GatewayReservations SET Status='unknown' WHERE AttemptId=? AND Status='held'").bind(attemptId).execute(&mut **transaction).await.map_err(database)?;
        }
    }
    Ok(())
}
