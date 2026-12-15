use super::*;

async fn ValidateSettlement(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Value: &GatewaySettlement,
) -> Result<()> {
    ValidateDocument("GatewaySettlement", &json!(Value)).map_err(Invalid)?;
    ArmillaryServerPorts::Gateway::ValidateUsage(&Value.Usage)?;
    if Value.AttemptId != Attempt.AttemptId
        || Value.SettledAtUnixMs < ArmillaryServerPorts::Gateway::EarliestSettlement(Attempt)
    {
        return Err(Invalid("Settlement identity or timestamp changed"));
    }
    if Value.DispatchEvidence == GatewayDispatchEvidence::NotSent {
        let ProvenUnsent = if Attempt.DispatchedAtUnixMs.is_some() {
            let Body: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
                    .bind(&Attempt.AttemptId)
                    .fetch_optional(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            Body.as_deref()
                .map(Decode::<ArmillaryServerPorts::Gateway::Health::FailureRecord>)
                .transpose()?
                .is_some_and(|FailureRecord| {
                    FailureRecord.Evidence.Kind
                        == ArmillaryServerPorts::Gateway::Health::FailureKind::BeforeRequest
                        && FailureRecord.ErrorCode != "Run.Cancelled"
                        && Attempt.StreamStartedAtUnixMs.is_none()
                })
        } else {
            true
        };
        if !ProvenUnsent
            || Accounting::Observed(Transaction, &Attempt.AttemptId)
                .await?
                .is_some()
            || Value.ResultDigest.is_some()
            || Value.State == "Uncertain"
        {
            return Err(Fault::New(
                "Gateway.Evidence",
                "A possibly sent request cannot become not-sent",
            ));
        }
        if Value.Usage.Quantities.iter().any(|Quantity| {
            Quantity.Quantity.as_deref().is_some_and(|Value| {
                Value
                    .parse::<Amount>()
                    .is_ok_and(|Amount| Amount != Amount::Zero)
            })
        }) || Value.Costs.iter().any(|Cost| {
            Cost.Amount.as_deref().is_some_and(|Value| {
                Value
                    .parse::<Amount>()
                    .is_ok_and(|Amount| Amount != Amount::Zero)
            })
        }) {
            return Err(Invalid("Unsent attempt cannot report provider consumption"));
        }
    } else if Attempt.DispatchedAtUnixMs.is_none() {
        return Err(Fault::New(
            "Gateway.Evidence",
            "No durable dispatch intent exists",
        ));
    }
    if Value.State == "Settled"
        && Value.DispatchEvidence == GatewayDispatchEvidence::MayHaveExecuted
    {
        return Err(Invalid("Ambiguous dispatch is not a settled outcome"));
    }
    if Value.State == "Uncertain"
        && Value.DispatchEvidence != GatewayDispatchEvidence::MayHaveExecuted
    {
        return Err(Invalid(
            "Uncertainty must preserve ambiguous dispatch evidence",
        ));
    }
    if Value.DispatchEvidence == GatewayDispatchEvidence::ResponseAccepted
        && Value.ResultDigest.is_none()
    {
        return Err(Invalid("Accepted response requires a result digest"));
    }
    Ok(())
}
pub(super) async fn Accept(Store: &Store, Response: &AcceptedResponse) -> Result<()> {
    AcceptChecked(Store, Response, None).await
}
pub(super) async fn AcceptChecked(
    Store: &Store,
    Response: &AcceptedResponse,
    Authority: Option<&DispatchAuthority>,
) -> Result<()> {
    if Response.Payload.get("RemoteTermination").is_some() {
        return Err(Invalid(
            "Remote termination requires its identity and budget transaction",
        ));
    }
    let Body = Bounded(Response, crate::Limits::GatewayRecordBytes)?;
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, &Response.Settlement.AttemptId).await?;
    let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
    if matches!(
        Call.Spec.Intent.Purpose,
        GatewayPurpose::Generate | GatewayPurpose::Summarize
    ) && Response.Payload["Result"]["Kind"] == "Operation"
    {
        return Err(Fault::New(
            "Model.OperationPending",
            "A remote operation receipt cannot settle inference",
        ));
    }
    ValidateSettlement(&mut Transaction, &Attempt, &Response.Settlement).await?;
    if Response.Settlement.State != "Settled"
        || Response.Settlement.DispatchEvidence != GatewayDispatchEvidence::ResponseAccepted
        || Response.Settlement.ResultDigest.as_deref()
            != Some(Digest(Encode(&Response.Payload)?.as_bytes()).as_str())
    {
        return Err(Invalid("Accepted response payload and receipt disagree"));
    }
    if let Some(Authority) = Authority {
        OperationContext::AuthorizeTransaction(
            Store,
            &mut Transaction,
            &Attempt.AttemptId,
            Authority,
        )
        .await?;
    }
    if let Some(Saved) =
        sqlx::query_scalar::<_, String>("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(&Attempt.AttemptId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    {
        if Saved == Body {
            return Ok(());
        }
        return Err(Fault::New(
            "Gateway.ResultConflict",
            "Attempt already has a different response",
        ));
    }
    if matches!(
        Attempt.State,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        return Err(Fault::New(
            "Gateway.State",
            "Terminal attempt cannot accept a different result",
        ));
    }
    // A new receipt must agree with the durable dispatch marker. Never
    // recalculate an accepted response on replay.
    if Attempt.PricePlan.is_some()
        && Response.Settlement.Costs
            != ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(
                &Attempt,
                &Response.Settlement.Usage,
            )?
    {
        return Err(Invalid("Settlement differs from the frozen price plan"));
    }
    sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
        .bind(&Attempt.AttemptId)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    if Response
        .Payload
        .pointer("/Result/Kind")
        .and_then(Value::as_str)
        == Some("Candidates")
        && matches!(
            Attempt.Decision.Target.Target,
            GatewayTargetVersion::Model(_)
        )
    {
        Candidates::Ensure(&mut Transaction, &Attempt, true).await?;
    }
    Selectors::Accept(&mut Transaction, &Attempt, Response).await?;
    Savepoint(&mut Transaction, "gatewayHealthProjection").await?;
    let Projected = Health::Outcome(
        &mut Transaction,
        &Attempt,
        Some(true),
        Response.Settlement.SettledAtUnixMs,
    )
    .await;
    if let Err(Error) = EndSavepoint(&mut Transaction, "gatewayHealthProjection", Projected).await?
    {
        sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
            .bind(Error.Code)
            .bind(&Attempt.AttemptId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
pub(super) async fn Settle(Store: &Store, Value: &GatewaySettlement) -> Result<GatewayAttempt> {
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Result = SettleTransaction(&mut Transaction, Value).await?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(Result)
}
pub(super) async fn SettleTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Value: &GatewaySettlement,
) -> Result<GatewayAttempt> {
    let Request = Bounded(Value, crate::Limits::GatewaySettlementBytes)?;
    if let Some(Row) =
        sqlx::query("SELECT Request,Response FROM GatewaySettlements WHERE OperationId=?")
            .bind(&Value.OperationId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    {
        if Row.get::<String, _>("Request") != Request {
            return Err(Fault::New(
                "Gateway.SettlementConflict",
                "Settlement operation was used for another receipt",
            ));
        }
        return Decode(Row.get("Response"));
    }
    let mut Attempt = AttemptTransaction(Transaction, &Value.AttemptId).await?;
    ValidateSettlement(Transaction, &Attempt, Value).await?;
    if matches!(
        Attempt.State,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        return Err(Fault::New(
            "Gateway.SettlementConflict",
            "Terminal receipt is immutable",
        ));
    }
    let Response: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(&Attempt.AttemptId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Value.DispatchEvidence == GatewayDispatchEvidence::ResponseAccepted {
        let Response: AcceptedResponse = Decode(&Response.ok_or_else(|| {
            Fault::New(
                "Gateway.ResultMissing",
                "Persist the accepted result before settling usage",
            )
        })?)?;
        if Response.Settlement != *Value {
            return Err(Fault::New(
                "Gateway.ResultConflict",
                "Usage differs from the accepted response",
            ));
        }
    } else if Response.is_some() {
        return Err(Fault::New(
            "Gateway.ResultConflict",
            "An accepted result cannot be replaced by failure",
        ));
    }
    let Linked = Attempt.ExecutionBudget.is_some()
        || Attempt.WorkflowBudget.is_some()
        || Attempt.SelectorBudget.is_some();
    let Confirmed: bool =
        sqlx::query_scalar("SELECT ModelConfirmed FROM GatewayAttempts WHERE Id=?")
            .bind(&Attempt.AttemptId)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Linked && Value.DispatchEvidence == GatewayDispatchEvidence::ResponseAccepted && !Confirmed {
        return Err(Fault::New(
            "Gateway.ExecutionPending",
            "The owning journal must accept the same model result",
        ));
    }
    if Value.DispatchEvidence == GatewayDispatchEvidence::NotSent {
        Execution::ReleaseUnsent(Transaction, &Attempt).await?;
    }
    let mut Converted = Value.clone();
    Billing::Convert(
        Transaction,
        &Attempt,
        &mut Converted.Costs,
        Value.SettledAtUnixMs,
    )
    .await?;
    Quota::Settle(Transaction, &Attempt, &Converted).await?;
    Attempt.State = serde_json::from_value(json!(Value.State)).map_err(Database)?;
    Attempt.DispatchEvidence = Value.DispatchEvidence.clone();
    Attempt.SettledAtUnixMs = Some(Value.SettledAtUnixMs);
    Attempt.Usage = Some(Value.Usage.clone());
    Attempt.Costs = Some(Converted.Costs);
    Attempt.ResultDigest = Value.ResultDigest.clone();
    Attempt.ErrorCode = Value.ErrorCode.clone();
    SaveAttempt(Transaction, &Attempt).await?;
    Project(Transaction, &Attempt).await?;
    let Succeeded = if Value.DispatchEvidence == GatewayDispatchEvidence::ResponseAccepted {
        if Value.ErrorCode.as_deref()
            == Some(ArmillaryServerPorts::Gateway::Operations::RemoteFailed)
        {
            Some(false)
        } else if Value.ErrorCode.is_some() {
            None
        } else {
            Some(true)
        }
    } else if Value
        .ErrorCode
        .as_deref()
        .is_some_and(|Code| Code.starts_with("Model.") || Code.starts_with("Capability."))
    {
        Some(false)
    } else {
        None
    };
    Health::Outcome(Transaction, &Attempt, Succeeded, Value.SettledAtUnixMs).await?;
    sqlx::query("UPDATE GatewayAttempts SET AccountingError=NULL WHERE Id=?")
        .bind(&Attempt.AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    sqlx::query(
        "INSERT INTO GatewaySettlements(OperationId,AttemptId,Request,Response) VALUES(?,?,?,?)",
    )
    .bind(&Value.OperationId)
    .bind(&Attempt.AttemptId)
    .bind(Request)
    .bind(Encode(&Attempt)?)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(Attempt)
}
/// Rebuildable normalized facts retain inclusion edges; consumers must not add subsets.
pub(super) async fn Project(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<()> {
    sqlx::query("DELETE FROM GatewayUsageFacts WHERE AttemptId=?")
        .bind(&Attempt.AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    if let Some(Usage) = &Attempt.Usage {
        for Quantity in &Usage.Quantities {
            sqlx::query("INSERT INTO GatewayUsageFacts(AttemptId,Metric,Unit,Currency,Quantity,Provenance,IncludedIn) VALUES(?,?,?,'',?,?,?)")
                .bind(&Attempt.AttemptId).bind(&Quantity.Metric).bind(&Quantity.Unit).bind(&Quantity.Quantity).bind(Wire(&Quantity.Provenance)?).bind(&Quantity.IncludedIn).execute(&mut **Transaction).await.map_err(Database)?;
        }
    }
    // Each pinned price estimate remains in the immutable attempt body. Mixed
    // currencies and reported versus estimated costs are separate projection keys.
    let mut Costs: BTreeMap<(String, String), Option<Amount>> = BTreeMap::new();
    for Cost in ArmillaryServerPorts::Gateway::SettledCosts(Attempt) {
        let (Code, Value) = Cost
            .Conversion
            .as_ref()
            .map_or((Cost.Currency.as_ref(), Cost.Amount.as_deref()), |C| {
                (Some(&C.ReportingCurrency), C.ReportingAmount.as_deref())
            });
        let Some(Currency) = Code else {
            continue;
        };
        let Entry = Costs
            .entry((Currency.clone(), Cost.Provenance.clone()))
            .or_insert(Some(Amount::Zero));
        *Entry = match (*Entry, Value) {
            (Some(Total), Some(Amount)) => Some(Total.CheckedAdd(Amount.parse()?)?),
            _ => None,
        };
    }
    for ((Currency, Provenance), Amount) in Costs {
        sqlx::query("INSERT INTO GatewayUsageFacts(AttemptId,Metric,Unit,Currency,Quantity,Provenance) VALUES(?,?,'Currency',?,?,?)")
            .bind(&Attempt.AttemptId).bind(format!("Cost:{Provenance}")).bind(Currency).bind(Amount.map(|Value|Value.to_string())).bind(Provenance).execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(())
}
/// Called inside the existing budget/result/message transaction. A derived-statistics
/// failure cannot roll back the accepted model output or cause another provider call.
pub(crate) async fn ConfirmModel(
    Transaction: &mut Transaction<'_, Sqlite>,
    AttemptId: &str,
    Output: &ArmillaryServerPorts::ModelOutput,
) -> Result<()> {
    GuardRemoteCommit(Transaction, AttemptId).await?;
    let Payload = ArmillaryServerPorts::ModelOutcome::from(ArmillaryServerPorts::ModelOutput {
        Message: Output.Message.clone(),
        OutputTokens: Output.OutputTokens,
    })
    .Receipt();
    let Existing: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(AttemptId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Response = if let Some(Body) = Existing {
        let Response: AcceptedResponse = Decode(&Body)?;
        if Response.Payload != Payload {
            // Only a candidate result may differ from the journal's message; its
            // durable decision names the branch being confirmed.
            let Outcome = ArmillaryServerPorts::ModelOutcome::FromReceipt(&Response.Payload)?;
            if matches!(Outcome.Result, ModelInferenceResult::Message(_)) {
                return Err(Fault::New(
                    "Gateway.ResultConflict",
                    "Journal result differs from the durable provider response",
                ));
            }
            Candidates::Confirm(Transaction, AttemptId, &Outcome, Output).await?;
        }
        Response
    } else {
        let Attempt = AttemptTransaction(Transaction, AttemptId).await?;
        let Some(Dispatched) = Attempt.DispatchedAtUnixMs else {
            return Err(Fault::New(
                "Gateway.Evidence",
                "Journal cannot confirm an unsent attempt",
            ));
        };
        let Timestamp = crate::MemoryFederation::NowMs().max(Dispatched);
        let Usage = ArmillaryServerPorts::Gateway::Accounting::EstimatedOutput(Output.OutputTokens);
        let Response = AcceptedResponse {
            Payload: Payload.clone(),
            Settlement: GatewaySettlement {
                OperationId: format!("confirmed:{}", Digest(AttemptId.as_bytes())),
                AttemptId: AttemptId.into(),
                State: "Settled".into(),
                DispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
                Costs: ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(
                    &Attempt, &Usage,
                )?,
                Usage,
                ResultDigest: Some(Digest(Encode(&Payload)?.as_bytes())),
                ErrorCode: None,
                SettledAtUnixMs: Timestamp,
            },
        };
        sqlx::query("INSERT INTO GatewayResponses(AttemptId,Body) VALUES(?,?)")
            .bind(AttemptId)
            .bind(Bounded(&Response, crate::Limits::GatewayRecordBytes)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Response
    };
    sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
        .bind(AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Savepoint(Transaction, "gatewayAccounting").await?;
    let Settled = SettleTransaction(Transaction, &Response.Settlement).await;
    match EndSavepoint(Transaction, "gatewayAccounting", Settled).await? {
        Ok(_) => {}
        Err(Error) => {
            let mut Attempt = AttemptTransaction(Transaction, AttemptId).await?;
            Attempt.ErrorCode = Some("Gateway.AccountingPending".into());
            Attempt.ResultDigest = Response.Settlement.ResultDigest.clone();
            Attempt.DispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
            SaveAttempt(Transaction, &Attempt).await?;
            sqlx::query("UPDATE GatewayAttempts SET AccountingError=? WHERE Id=?")
                .bind(Error.Code)
                .bind(AttemptId)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            sqlx::query("UPDATE GatewayReservations SET Status='Unknown' WHERE AttemptId=? AND Status='Held'").bind(AttemptId).execute(&mut **Transaction).await.map_err(Database)?;
        }
    }
    Ok(())
}
