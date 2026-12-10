use super::*;

pub(super) async fn usage(store: &Store, query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
    validate("GatewayUsageQuery", &json!(query)).map_err(invalid)?;
    if query.fromUnixMs >= query.untilUnixMs {
        return Err(invalid("Usage query requires increasing time bounds"));
    }
    let state = query.state.as_ref().map(wire).transpose()?;
    let mut transaction = store.pool.begin().await.map_err(database)?;
    let rows = sqlx::query("SELECT a.sequence,a.body,json_extract(c.body,'$.spec.intent') AS callBody FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE a.sequence>? AND a.createdMs>=? AND a.createdMs<? AND (? IS NULL OR a.instanceId=?) AND (? IS NULL OR a.consumer=?) AND (? IS NULL OR a.callId=?) AND (? IS NULL OR a.state=?) ORDER BY a.sequence LIMIT ?")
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
        let attempt: GatewayAttempt = decode(row.get("body"))?;
        let accounting = Some(accounting::status(&mut transaction, &attempt).await?);
        items.push(GatewayAttemptView {
            accounting,
            sequence: row.get::<i64, _>("sequence") as u64,
            call: decode(row.get("callBody"))?,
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
    if timestamp > armillaryCore::limits::EXACT_INTEGER {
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
        let rows = sqlx::query("SELECT sequence,id,modelConfirmed FROM gatewayAttempts WHERE sequence>? AND (state IN ('prepared','dispatched','streaming') OR accountingError IS NOT NULL) ORDER BY sequence LIMIT 200")
            .bind(cursor).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            transaction.rollback().await.map_err(database)?;
            break;
        }
        for row in rows {
            cursor = row.get("sequence");
            let mut attempt = attemptTransaction(&mut transaction, row.get("id")).await?;
            let response: Option<String> =
                sqlx::query_scalar("SELECT body FROM gatewayResponses WHERE attemptId=?")
                    .bind(&attempt.attemptId)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            if let Some(body) = response {
                let response: AcceptedResponse = decode(&body)?;
                if response.payload.get("remoteTermination").is_some() {
                    operationTerminal::reconcile(&mut transaction, &attempt, &response).await?;
                    changed += 1;
                } else if row.get::<bool, _>("modelConfirmed")
                    || (attempt.executionBudget.is_none()
                        && attempt.workflowBudget.is_none()
                        && attempt.selectorBudget.is_none())
                {
                    settlement::settleTransaction(&mut transaction, &response.settlement).await?;
                    changed += 1;
                } else if attempt.errorCode.as_deref() != Some("gateway.resultUnpublished") {
                    // The result survives, but recovery cannot invent its journal message.
                    attempt.errorCode = Some("gateway.resultUnpublished".into());
                    attempt.resultDigest = response.settlement.resultDigest.clone();
                    attempt.dispatchEvidence = GatewayDispatchEvidence::ResponseAccepted;
                    saveAttempt(&mut transaction, &attempt).await?;
                    sqlx::query("UPDATE gatewayReservations SET status='unknown' WHERE attemptId=? AND status='held'")
                        .bind(&attempt.attemptId).execute(&mut **transaction).await.map_err(database)?;
                    changed += 1;
                }
                continue;
            }
            let failure: Option<String> =
                sqlx::query_scalar("SELECT body FROM gatewayFailures WHERE attemptId=?")
                    .bind(&attempt.attemptId)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            let observed = accounting::observed(&mut transaction, &attempt.attemptId).await?;
            if let Some(failure) = failure {
                let value = health::failureSettlement(&attempt, &decode(&failure)?, observed)?;
                settlement::settleTransaction(&mut transaction, &value).await?;
                changed += 1;
                continue;
            }
            let unsent = attempt.state == GatewayAttemptState::Prepared;
            let usage = armillaryCore::gateway::accounting::observedUsage(observed);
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
                    armillaryCore::gateway::accounting::attemptEstimate(&attempt, &usage)?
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
                    .max(armillaryCore::gateway::earliestSettlement(&attempt)),
            };
            settlement::settleTransaction(&mut transaction, &value).await?;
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
        if after > armillaryCore::limits::EXACT_INTEGER || !(1..=200).contains(&limit) {
            return Err(invalid("Invalid projection rebuild bounds"));
        }
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let rows = sqlx::query(
            "SELECT sequence,body FROM gatewayAttempts WHERE sequence>? ORDER BY sequence LIMIT ?",
        )
        .bind(after as i64)
        .bind(limit as i64 + 1)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        let more = rows.len() > limit as usize;
        let mut last = None;
        for row in rows.into_iter().take(limit as usize) {
            settlement::project(
                &mut transaction,
                &decode::<GatewayAttempt>(row.get("body"))?,
            )
            .await?;
            last = Some(row.get::<i64, _>("sequence") as u64);
        }
        transaction.commit().await.map_err(database)?;
        Ok(if more { last } else { None })
    }
}
