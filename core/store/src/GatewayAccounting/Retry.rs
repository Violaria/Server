use super::*;
use ArmillaryServerPorts::Gateway::Health::*;

pub(super) async fn Latest(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &str,
) -> Result<Option<GatewayAttempt>> {
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayAttempts WHERE CallId=? ORDER BY Number DESC LIMIT 1",
    )
    .bind(Call)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}
/// Enforced in the reservation transaction, including against two Store connections.
pub(super) async fn Admit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Decision: &GatewayRouteDecision,
) -> Result<u64> {
    let Some(Prior) = Latest(Transaction, &Decision.CallId).await? else {
        return Ok(1);
    };
    let Denied = || {
        Fault::New(
            "Gateway.RetryNotAdmitted",
            "Retry requires explicit policy and a proven safe terminal attempt",
        )
    };
    let Policy = &Call.Spec.Route.as_ref().ok_or_else(Denied)?.Policy.Retry;
    if Prior.Number >= Policy.MaxAttempts
        || Prior.State != GatewayAttemptState::Settled
        || Prior.ResultDigest.is_some()
        || Prior.StreamStartedAtUnixMs.is_some()
        || !matches!(
            Prior.DispatchEvidence,
            GatewayDispatchEvidence::NotSent | GatewayDispatchEvidence::ProviderRejected
        )
    {
        return Err(Denied());
    }
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayFailures WHERE AttemptId=?")
            .bind(&Prior.AttemptId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Fact: FailureRecord = Decode(&Body.ok_or_else(Denied)?)?;
    if Fact.Evidence.Kind == FailureKind::Unknown || Fact.ErrorCode == "Run.Cancelled" {
        return Err(Denied());
    }
    if Decision.Target != Prior.Decision.Target && !Policy.AllowFallback {
        return Err(Denied());
    }
    let Until = Fact
        .AtUnixMs
        .saturating_add(ArmillaryServerPorts::Gateway::RetryBackoffMs(Policy));
    if Decision.DecidedAtUnixMs < Until {
        return Err(
            Fault::New("Gateway.RetryBackoff", "Retry backoff has not elapsed")
                .Param("UntilUnixMs", Until),
        );
    }
    Ok(Prior.Number + 1)
}
