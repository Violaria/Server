use super::*;

pub(super) async fn usage(store: &Store, query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
    ValidateDocument("GatewayUsageQuery", &json!(query)).map_err(invalid)?;
    if query.fromUnixMs >= query.untilUnixMs {
        return Err(invalid("Usage query requires increasing time bounds"));
    }
    let state = query.state.as_ref().map(wire).transpose()?;
    let mut transaction = store.pool.begin().await.map_err(database)?;
    let rows = sqlx::query("SELECT a.Sequence,a.Body,json_extract(c.Body,'$.spec.intent') AS CallBody FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND a.CreatedMs>=? AND a.CreatedMs<? AND (? IS NULL OR a.InstanceId=?) AND (? IS NULL OR a.Consumer=?) AND (? IS NULL OR a.CallId=?) AND (? IS NULL OR a.State=?) ORDER BY a.Sequence LIMIT ?")
        // A usage read without a cursor starts before the first sequence.
        .bind(query.afterSequence.unwrap_or(0) as i64)
        .bind(query.fromUnixMs as i64).bind(query.untilUnixMs as i64)
        .bind(&query.instanceId).bind(&query.instanceId)
        .bind(&query.consumer).bind(&query.consumer).bind(&query.callId).bind(&query.callId)
        .bind(&state).bind(&state).bind(query.limit as i64 + 1)
        .fetch_all(&mut *transaction).await.map_err(database)?;
    let more = rows.len() > query.limit as usize;
    let mut items = Vec::new();
    for row in rows.into_iter().take(query.limit as usize) {
        let attempt: GatewayAttempt = decode(row.get("Body"))?;
        let accounting = Some(Accounting::status(&mut transaction, &attempt).await?);
        items.push(GatewayAttemptView {
            accounting,
            sequence: row.get::<i64, _>("Sequence") as u64,
            call: decode(row.get("CallBody"))?,
            attempt,
        });
    }
    let nextSequence = more.then(|| items.last().expect("nonempty bounded page").sequence);
    Ok(GatewayUsagePage {
        items,
        nextSequence,
    })
}

pub(crate) async fn recover(store: &Store, timestamp: u64) -> Result<u64> {
    if timestamp > ArmillaryCore::Limits::EXACT_INTEGER {
        return Err(invalid("Invalid recovery timestamp"));
    }
    let mut cursor = 0_i64;
    let mut changed = 0;
    loop {
        let mut transaction = store
            .write
            .beginImmediate(&store.pool)
            .await
            .map_err(database)?;
        let rows = sqlx::query("SELECT Sequence,Id,ModelConfirmed FROM GatewayAttempts WHERE Sequence>? AND (State IN ('prepared','dispatched','streaming') OR AccountingError IS NOT NULL) ORDER BY Sequence LIMIT 200")
            .bind(cursor).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            transaction.rollback().await.map_err(database)?;
            break;
        }
        for row in rows {
            cursor = row.get("Sequence");
            let mut attempt = attemptTransaction(&mut transaction, row.get("Id")).await?;
            let response: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
                    .bind(&attempt.attemptId)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            if let Some(body) = response {
                let response: AcceptedResponse = decode(&body)?;
                if response.payload.get("remoteTermination").is_some() {
                    OperationTerminal::reconcile(&mut transaction, &attempt, &response).await?;
                    changed += 1;
                } else if row.get::<bool, _>("ModelConfirmed")
                    || (attempt.executionBudget.is_none()
                        && attempt.workflowBudget.is_none()
                        && attempt.selectorBudget.is_none())
                {
                    Settlement::settleTransaction(&mut transaction, &response.settlement).await?;
                    changed += 1;
                } else if attempt.errorCode.as_deref() != Some("gateway.resultUnpublished") {
                    // The result survives, but recovery cannot invent its journal message.
                    attempt.errorCode = Some("gateway.resultUnpublished".into());
                    attempt.resultDigest = response.settlement.resultDigest.clone();
                    attempt.dispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
                    saveAttempt(&mut transaction, &attempt).await?;
                    sqlx::query("UPDATE GatewayReservations SET Status='unknown' WHERE AttemptId=? AND Status='held'")
                        .bind(&attempt.attemptId).execute(&mut **transaction).await.map_err(database)?;
                    changed += 1;
                }
                continue;
            }
            let failure: Option<String> =
                sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
                    .bind(&attempt.attemptId)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            let observed = Accounting::observed(&mut transaction, &attempt.attemptId).await?;
            if let Some(failure) = failure {
                let value = Health::failureSettlement(&attempt, &decode(&failure)?, observed)?;
                Settlement::settleTransaction(&mut transaction, &value).await?;
                changed += 1;
                continue;
            }
            let unsent = attempt.state == GatewayAttemptState::Prepared;
            let usage = ArmillaryCore::Gateway::Accounting::observedUsage(observed);
            let value = GatewaySettlement {
                operationId: format!("recovery:{}", digest(attempt.attemptId.as_bytes())),
                attemptId: attempt.attemptId.clone(),
                state: if unsent { "cancelled" } else { "uncertain" }.into(),
                dispatchEvidence: if unsent {
                    GatewayDispatchEvidence::NotSent
                } else {
                    GatewayDispatchEvidence::MayHaveExecuted
                },
                costs: if unsent {
                    vec![]
                } else {
                    ArmillaryCore::Gateway::Accounting::attemptEstimate(&attempt, &usage)?
                },
                usage,
                resultDigest: None,
                errorCode: Some(
                    if unsent {
                        "gateway.recoveredUnsent"
                    } else {
                        "gateway.dispatchUncertain"
                    }
                    .into(),
                ),
                settledAtUnixMs: timestamp
                    .max(ArmillaryCore::Gateway::earliestSettlement(&attempt)),
            };
            Settlement::settleTransaction(&mut transaction, &value).await?;
            changed += 1;
        }
        transaction.commit().await.map_err(database)?;
    }
    Ok(changed)
}

impl Store {
    /// Rebuild disposable facts in bounded transactions. Return a continuation cursor.
    /// The immutable attempt receipts remain the accounting authority throughout.
    pub async fn rebuildGatewayUsage(&self, after: u64, limit: u64) -> Result<Option<u64>> {
        if after > ArmillaryCore::Limits::EXACT_INTEGER || !(1..=200).contains(&limit) {
            return Err(invalid("Invalid projection rebuild bounds"));
        }
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let rows = sqlx::query(
            "SELECT Sequence,Body FROM GatewayAttempts WHERE Sequence>? ORDER BY Sequence LIMIT ?",
        )
        .bind(after as i64)
        .bind(limit as i64 + 1)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        let more = rows.len() > limit as usize;
        let mut last = None;
        for row in rows.into_iter().take(limit as usize) {
            Settlement::project(
                &mut transaction,
                &decode::<GatewayAttempt>(row.get("Body"))?,
            )
            .await?;
            last = Some(row.get::<i64, _>("Sequence") as u64);
        }
        transaction.commit().await.map_err(database)?;
        Ok(if more { last } else { None })
    }
}
