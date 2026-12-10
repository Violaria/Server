use super::*;
use ArmillaryCore::Gateway::Health::*;

pub(super) async fn latest(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &str,
) -> Result<Option<GatewayAttempt>> {
    let body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayAttempts WHERE CallId=? ORDER BY Number DESC LIMIT 1",
    )
    .bind(call)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    body.as_deref().map(decode).transpose()
}
/// Enforced in the reservation transaction, including against two Store connections.
pub(super) async fn admit(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
) -> Result<u64> {
    let Some(prior) = latest(transaction, &decision.callId).await? else {
        return Ok(1);
    };
    let denied = || {
        Fault::new(
            "gateway.retryNotAdmitted",
            "Retry requires explicit policy and a proven safe terminal attempt",
        )
    };
    let policy = &call.spec.route.as_ref().ok_or_else(denied)?.policy.retry;
    if prior.number >= policy.maxAttempts
        || prior.state != GatewayAttemptState::Settled
        || prior.resultDigest.is_some()
        || prior.streamStartedAtUnixMs.is_some()
        || !matches!(
            prior.dispatchEvidence,
            GatewayDispatchEvidence::NotSent | GatewayDispatchEvidence::ProviderRejected
        )
    {
        return Err(denied());
    }
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
            .bind(&prior.attemptId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let fact: FailureRecord = decode(&body.ok_or_else(denied)?)?;
    if fact.evidence.kind == FailureKind::Unknown || fact.errorCode == "run.cancelled" {
        return Err(denied());
    }
    if decision.target != prior.decision.target && !policy.allowFallback {
        return Err(denied());
    }
    let until = fact
        .atUnixMs
        .saturating_add(ArmillaryCore::Gateway::retryBackoffMs(policy));
    if decision.decidedAtUnixMs < until {
        return Err(
            Fault::new("gateway.retryBackoff", "Retry backoff has not elapsed")
                .param("untilUnixMs", until),
        );
    }
    Ok(prior.number + 1)
}
