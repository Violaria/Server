use super::*;

pub(super) async fn Usage(Store: &Store, Query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
    ValidateDocument("GatewayUsageQuery", &json!(Query)).map_err(Invalid)?;
    if Query.FromUnixMs >= Query.UntilUnixMs {
        return Err(Invalid("Usage query requires increasing time bounds"));
    }
    let State = Query.State.as_ref().map(Wire).transpose()?;
    let mut Transaction = Store.Pool.begin().await.map_err(Database)?;
    let Rows = sqlx::query("SELECT a.Sequence,a.Body,(SELECT Body FROM GatewayReestimates WHERE AttemptId=a.Id) AS Reestimate,json_extract(c.Body,'$.Spec.Intent') AS CallBody FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND a.CreatedMs>=? AND a.CreatedMs<? AND (? IS NULL OR a.InstanceId=?) AND (? IS NULL OR a.Consumer=?) AND (? IS NULL OR a.CallId=?) AND (? IS NULL OR a.State=?) ORDER BY a.Sequence LIMIT ?")
        // A usage read without a cursor starts before the first sequence.
        .bind(match Query.AfterSequence {Some(Explicit) => Explicit,
// An initial replay begins before the first event.
 None => 0,} as i64)
        .bind(Query.FromUnixMs as i64).bind(Query.UntilUnixMs as i64)
        .bind(&Query.InstanceId).bind(&Query.InstanceId)
        .bind(&Query.Consumer).bind(&Query.Consumer).bind(&Query.CallId).bind(&Query.CallId)
        .bind(&State).bind(&State).bind(Query.Limit as i64 + 1)
        .fetch_all(&mut *Transaction).await.map_err(Database)?;
    let More = Rows.len() > Query.Limit as usize;
    let mut Items = Vec::new();
    for Row in Rows.into_iter().take(Query.Limit as usize) {
        let Attempt: GatewayAttempt = Decode(Row.get("Body"))?;
        let Accounting = Some(Accounting::Status(&mut Transaction, &Attempt).await?);
        Items.push(GatewayAttemptView {
            Reestimate: Row
                .get::<Option<String>, _>("Reestimate")
                .as_deref()
                .map(Decode)
                .transpose()?,
            Accounting,
            Sequence: Row.get::<i64, _>("Sequence") as u64,
            Call: Decode(Row.get("CallBody"))?,
            Attempt,
        });
    }
    let NextSequence = More.then(|| Items.last().expect("nonempty bounded page").Sequence);
    Ok(GatewayUsagePage {
        Items,
        NextSequence,
    })
}

pub(crate) async fn Recover(Store: &Store, Timestamp: u64) -> Result<u64> {
    if Timestamp > ArmillaryServerPorts::Limits::ExactInteger {
        return Err(Invalid("Invalid recovery timestamp"));
    }
    let mut Cursor = 0_i64;
    let mut Changed = 0;
    loop {
        let mut Transaction = Store
            .Write
            .BeginImmediate(&Store.Pool)
            .await
            .map_err(Database)?;
        let Rows = sqlx::query("SELECT Sequence,Id,ModelConfirmed FROM GatewayAttempts WHERE Sequence>? AND (State IN ('Prepared','Dispatched','Streaming') OR AccountingError IS NOT NULL) ORDER BY Sequence LIMIT 200")
            .bind(Cursor).fetch_all(&mut **Transaction).await.map_err(Database)?;
        if Rows.is_empty() {
            Transaction.Rollback().await.map_err(Database)?;
            break;
        }
        for Row in Rows {
            Cursor = Row.get("Sequence");
            let mut Attempt = AttemptTransaction(&mut Transaction, Row.get("Id")).await?;
            let Response: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
                    .bind(&Attempt.AttemptId)
                    .fetch_optional(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            if let Some(Body) = Response {
                let Response: AcceptedResponse = Decode(&Body)?;
                if Response.Payload.get("RemoteTermination").is_some() {
                    OperationTerminal::Reconcile(&mut Transaction, &Attempt, &Response).await?;
                    Changed += 1;
                } else if Row.get::<bool, _>("ModelConfirmed")
                    || (Attempt.ExecutionBudget.is_none()
                        && Attempt.WorkflowBudget.is_none()
                        && Attempt.SelectorBudget.is_none())
                {
                    Settlement::SettleTransaction(&mut Transaction, &Response.Settlement).await?;
                    Changed += 1;
                } else if Attempt.ErrorCode.as_deref() != Some("Gateway.ResultUnpublished") {
                    // The result survives, but recovery cannot invent its journal message.
                    Attempt.ErrorCode = Some("Gateway.ResultUnpublished".into());
                    Attempt.ResultDigest = Response.Settlement.ResultDigest.clone();
                    Attempt.DispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
                    SaveAttempt(&mut Transaction, &Attempt).await?;
                    sqlx::query("UPDATE GatewayReservations SET Status='Unknown' WHERE AttemptId=? AND Status='Held'")
                        .bind(&Attempt.AttemptId).execute(&mut **Transaction).await.map_err(Database)?;
                    Changed += 1;
                }
                continue;
            }
            let Failure: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
                    .bind(&Attempt.AttemptId)
                    .fetch_optional(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            let Observed = Accounting::Observed(&mut Transaction, &Attempt.AttemptId).await?;
            if let Some(Failure) = Failure {
                let Value = Health::FailureSettlement(&Attempt, &Decode(&Failure)?, Observed)?;
                Settlement::SettleTransaction(&mut Transaction, &Value).await?;
                Changed += 1;
                continue;
            }
            let Unsent = Attempt.State == GatewayAttemptState::Prepared;
            let Usage = ArmillaryServerPorts::Gateway::Accounting::ObservedUsage(Observed);
            let Value = GatewaySettlement {
                OperationId: format!("recovery:{}", Digest(Attempt.AttemptId.as_bytes())),
                AttemptId: Attempt.AttemptId.clone(),
                State: if Unsent { "Cancelled" } else { "Uncertain" }.into(),
                DispatchEvidence: if Unsent {
                    GatewayDispatchEvidence::NotSent
                } else {
                    GatewayDispatchEvidence::MayHaveExecuted
                },
                Costs: if Unsent {
                    vec![]
                } else {
                    ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(&Attempt, &Usage)?
                },
                Usage,
                ResultDigest: None,
                ErrorCode: Some(
                    if Unsent {
                        "Gateway.RecoveredUnsent"
                    } else {
                        "Gateway.DispatchUncertain"
                    }
                    .into(),
                ),
                SettledAtUnixMs: Timestamp
                    .max(ArmillaryServerPorts::Gateway::EarliestSettlement(&Attempt)),
            };
            Settlement::SettleTransaction(&mut Transaction, &Value).await?;
            Changed += 1;
        }
        Transaction.Commit().await.map_err(Database)?;
    }
    Ok(Changed)
}

impl Store {
    /// Rebuild disposable facts in bounded transactions. Return a continuation cursor.
    /// The immutable attempt receipts remain the accounting authority throughout.
    pub async fn RebuildGatewayUsage(&self, After: u64, Limit: u64) -> Result<Option<u64>> {
        if After > ArmillaryServerPorts::Limits::ExactInteger || !(1..=200).contains(&Limit) {
            return Err(Invalid("Invalid projection rebuild bounds"));
        }
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Rows = sqlx::query(
            "SELECT Sequence,Body FROM GatewayAttempts WHERE Sequence>? ORDER BY Sequence LIMIT ?",
        )
        .bind(After as i64)
        .bind(Limit as i64 + 1)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        let More = Rows.len() > Limit as usize;
        let mut Last = None;
        for Row in Rows.into_iter().take(Limit as usize) {
            Settlement::Project(
                &mut Transaction,
                &Decode::<GatewayAttempt>(Row.get("Body"))?,
            )
            .await?;
            Last = Some(Row.get::<i64, _>("Sequence") as u64);
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(if More { Last } else { None })
    }
}
