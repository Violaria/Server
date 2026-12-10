use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn metricKey(limit: &GatewayQuotaLimit) -> (&str, &str, &str) {
    (
        &limit.metric,
        &limit.unit,
        currencyKey(limit.currency.as_deref()),
    )
}
/// Currency column of a reservation row: a quantity limit has no currency
/// and is stored under the empty string.
fn currencyKey(currency: Option<&str>) -> &str {
    currency.unwrap_or("")
}
fn period(limit: &GatewayQuotaLimit, timestamp: u64) -> Result<(u64, u64)> {
    ArmillaryCore::Gateway::CostQuotas::period(limit, timestamp)
}
async fn group(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<GatewayQuotaGroup> {
    let GatewayConfiguration::Quotas(value) =
        Gateway::latest(transaction, Kinds::QUOTAS, id).await?
    else {
        return Err(invalid("Expected quota group"));
    };
    if !value.value.enabled {
        return Err(Fault::new(
            "gateway.quotaDisabled",
            "Quota group does not admit new calls",
        ));
    }
    Ok(value.value)
}
/// Current policy revisions cannot erase previous facts or unresolved liabilities.
async fn consumption(
    transaction: &mut Transaction<'_, Sqlite>,
    configured: &GatewayQuotaGroup,
    limit: &GatewayQuotaLimit,
    timestamp: u64,
    exclude: Option<&str>,
) -> Result<Amount> {
    let (start, end) = period(limit, timestamp)?;
    Scopes::checkHistory(transaction, configured, start, end, exclude).await?;
    let group = &configured.id;
    let (metric, unit, currency) = metricKey(limit);
    let mut used = Amount::ZERO;
    let mut cursor = 0_i64;
    loop {
        let rows=sqlx::query("SELECT a.Sequence,r.Reserved,r.Actual,r.Status FROM GatewayScopes s JOIN GatewayAttempts a ON a.Id=s.AttemptId LEFT JOIN GatewayReservations r ON r.AttemptId=a.Id AND r.GroupId=s.GroupId AND r.Metric=? AND r.Unit=? AND r.Currency=? WHERE s.GroupId=? AND a.Sequence>? AND (? IS NULL OR a.Id!=?) AND ((coalesce(json_extract(a.Body,'$.dispatchedAtUnixMs'),a.CreatedMs)>=? AND coalesce(json_extract(a.Body,'$.dispatchedAtUnixMs'),a.CreatedMs)<?) OR r.Status IN ('held','unknown') OR (r.Status IS NULL AND a.State IN ('prepared','dispatched','streaming','uncertain'))) ORDER BY a.Sequence LIMIT 200")
            .bind(metric).bind(unit).bind(currency).bind(group).bind(cursor).bind(exclude).bind(exclude).bind(start as i64).bind(end as i64).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            cursor = row.get("Sequence");
            let status: Option<String> = row.get("Status");
            let value = match status.as_deref() {
                Some("known") => row
                    .get::<Option<String>, _>("Actual")
                    .ok_or_else(|| invalid("Known quota usage is absent"))?,
                Some("held") => row.get::<String, _>("Reserved"),
                // An unsettled cost keeps counting the bound reserved at admission.
                Some("unknown") if limit.currency.is_some() => row.get::<String, _>("Reserved"),
                _ => {
                    return Err(Fault::new(
                        "gateway.quotaUncertain",
                        "Historical consumption is unresolved or lacks this metric",
                    ));
                }
            };
            used = used.checkedAdd(value.parse()?)?;
        }
    }
    Ok(used)
}
pub(super) async fn reserve(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    attempt: &GatewayAttempt,
    estimates: &[QuotaEstimate],
    bound: Option<&ArmillaryCore::Gateway::Ledger::CostBound>,
) -> Result<Vec<GatewayReservation>> {
    if estimates.len() > 64 {
        return Err(invalid("Too many quota estimates"));
    }
    let mut groups: BTreeMap<&str, Vec<&QuotaEstimate>> = BTreeMap::new();
    for estimate in estimates {
        estimate.quantity.parse::<Amount>()?;
        groups.entry(&estimate.group.id).or_default().push(estimate);
    }
    let requiredGroups = Scopes::required(transaction, call, &attempt.decision).await?;
    if groups
        .keys()
        .any(|id| !requiredGroups.iter().any(|group| group.id == *id))
    {
        return Err(Fault::new(
            "gateway.quotaScope",
            "Estimate belongs to a quota outside this call's authority",
        ));
    }
    let mut result = Vec::new();
    for required in &requiredGroups {
        let id = required.id.as_str();
        let estimates = groups.get(id).cloned().unwrap_or_default();
        let configured = group(transaction, id).await?;
        let mut limits = BTreeSet::new();
        // Cost limits are bounded here, from the prices this attempt pinned.
        let mut estimates: Vec<QuotaEstimate> = estimates.into_iter().cloned().collect();
        for limit in &configured.limits {
            if !ArmillaryCore::Gateway::CostQuotas::isCostLimit(limit) {
                continue;
            }
            let bound = bound.ok_or_else(|| {
                Fault::new(
                    "gateway.quotaEstimateUnavailable",
                    "This call has no cost bound for a cost quota",
                )
                .param("group", id.to_owned())
            })?;
            let prices = attempt
                .priceSnapshot
                .as_deref()
                .ok_or_else(|| invalid("Attempt has no pinned price snapshot"))?;
            estimates.push(QuotaEstimate {
                group: version(&configured.id, configured.revision),
                limitId: limit.id.clone(),
                quantity: ArmillaryCore::Gateway::CostQuotas::limitBound(prices, bound, limit)?
                    .to_string(),
            });
        }
        if estimates.len() != configured.limits.len() {
            if estimates.is_empty() {
                return Err(Fault::new(
                    "gateway.quotaRequired",
                    "An applicable quota group is missing from admission",
                )
                .param("group", required.id.clone()));
            }
            return Err(invalid("Every current quota metric requires an estimate"));
        }
        sqlx::query("INSERT INTO GatewayScopes(AttemptId,GroupId) VALUES(?,?)")
            .bind(&attempt.attemptId)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        for estimate in &estimates {
            if estimate.group.revision != configured.revision || !limits.insert(&estimate.limitId) {
                return Err(Fault::new(
                    "gateway.quotaRevision",
                    "Quota changed or a metric was duplicated",
                ));
            }
            let limit = configured
                .limits
                .iter()
                .find(|limit| limit.id == estimate.limitId)
                .ok_or_else(|| invalid("Quota metric does not exist"))?;
            let quantity: Amount = estimate.quantity.parse()?;
            let used = consumption(
                transaction,
                &configured,
                limit,
                attempt.createdAtUnixMs,
                Some(&attempt.attemptId),
            )
            .await?;
            if used.checkedAdd(quantity)? > limit.limit.parse()? {
                return Err(Fault::new(
                    "gateway.quotaExceeded",
                    "Quota lacks unreserved capacity",
                ));
            }
            let (start, end) = period(limit, attempt.createdAtUnixMs)?;
            let reservation = GatewayReservation {
                id: format!(
                    "quota:{}",
                    digest(format!("{}:{}:{}", attempt.attemptId, id, limit.id).as_bytes())
                ),
                quotaGroup: version(&configured.id, configured.revision),
                limitId: limit.id.clone(),
                periodStartUnixMs: start,
                periodEndUnixMs: end,
                quantity: quantity.to_string(),
                metric: limit.metric.clone(),
                unit: limit.unit.clone(),
                currency: limit.currency.clone(),
            };
            sqlx::query("INSERT INTO GatewayReservations(AttemptId,GroupId,Metric,Unit,Currency,Body,Reserved,Status) VALUES(?,?,?,?,?,?,?,'held')")
                .bind(&attempt.attemptId).bind(id).bind(&limit.metric).bind(&limit.unit).bind(currencyKey(limit.currency.as_deref())).bind(encode(&reservation)?).bind(quantity.to_string()).execute(&mut **transaction).await.map_err(database)?;
            result.push(reservation);
        }
    }
    Ok(result)
}
pub(super) async fn recheck(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    attempt: &GatewayAttempt,
    timestamp: u64,
) -> Result<()> {
    let ids: Vec<String> =
        sqlx::query_scalar("SELECT GroupId FROM GatewayScopes WHERE AttemptId=?")
            .bind(&attempt.attemptId)
            .fetch_all(&mut **transaction)
            .await
            .map_err(database)?;
    for required in Scopes::required(transaction, call, &attempt.decision).await? {
        if !ids.contains(&required.id) {
            return Err(Fault::new(
                "gateway.quotaRequired",
                "Current scope policy requires another quota group",
            )
            .param("group", required.id));
        }
    }
    for id in ids {
        let current = group(transaction, &id).await?;
        for limit in &current.limits {
            let used = consumption(transaction, &current, limit, timestamp, None).await?;
            if used > limit.limit.parse()? {
                return Err(Fault::new(
                    "gateway.quotaExceeded",
                    "Current quota was tightened before dispatch",
                ));
            }
        }
    }
    Ok(())
}
fn quantity(
    value: &GatewaySettlement,
    metric: &str,
    unit: &str,
    limit: Option<&GatewayQuotaLimit>,
) -> Result<Option<Amount>> {
    let Some(limit) = limit.filter(|limit| limit.currency.is_some()) else {
        let Some(quantity) = value
            .usage
            .quantities
            .iter()
            .find(|quantity| quantity.metric == metric && quantity.unit == unit)
        else {
            return Ok(None);
        };
        if quantity.provenance != GatewayUsageProvenance::Reported {
            return Ok(None);
        }
        return quantity.quantity.as_deref().map(str::parse).transpose();
    };
    if metric != "cost" || unit != "currency" {
        return Err(invalid("Currency quota must use the cost/currency metric"));
    }
    // A cost the provider confirmed or the price book estimated completely
    // settles; a partial or unavailable one keeps its reservation.
    if value.costs.is_empty()
        || value
            .costs
            .iter()
            .any(|cost| !["providerConfirmed", "estimated"].contains(&cost.provenance.as_str()))
    {
        return Ok(None);
    }
    let mut total = Amount::ZERO;
    for cost in &value.costs {
        let amount: Amount = cost
            .amount
            .as_deref()
            .ok_or_else(|| invalid("Settled cost lacks amount"))?
            .parse()?;
        let currency = cost
            .currency
            .as_deref()
            .ok_or_else(|| invalid("Settled cost lacks currency"))?;
        total = total.checkedAdd(ArmillaryCore::Gateway::CostQuotas::convert(
            amount, currency, limit,
        )?)?;
    }
    Ok(Some(total))
}
pub(super) async fn settle(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    value: &GatewaySettlement,
) -> Result<()> {
    let noExecution = value.dispatchEvidence == GatewayDispatchEvidence::NotSent;
    for reservation in &attempt.reservations {
        let amount = if noExecution {
            Some(Amount::ZERO)
        } else if reservation.currency.is_some() {
            // The group revision pinned at admission holds the rates this attempt converts with.
            let GatewayConfiguration::Quotas(pinned) =
                Gateway::config(transaction, Kinds::QUOTAS, &reservation.quotaGroup).await?
            else {
                return Err(invalid("Expected quota group"));
            };
            let limit = pinned
                .value
                .limits
                .iter()
                .find(|limit| limit.id == reservation.limitId)
                .ok_or_else(|| invalid("Quota metric does not exist"))?;
            let reserved: Amount = reservation.quantity.parse()?;
            // A call bounded at no cost (a measurement) settles at zero without a priced usage.
            quantity(value, &reservation.metric, &reservation.unit, Some(limit))?
                .or((reserved == Amount::ZERO).then_some(Amount::ZERO))
        } else {
            quantity(value, &reservation.metric, &reservation.unit, None)?
        };
        let status = if amount.is_some() { "known" } else { "unknown" };
        sqlx::query("UPDATE GatewayReservations SET Actual=?,Status=? WHERE AttemptId=? AND GroupId=? AND Metric=? AND Unit=? AND Currency=?")
            .bind(amount.map(|amount|amount.to_string())).bind(status).bind(&attempt.attemptId).bind(&reservation.quotaGroup.id).bind(&reservation.metric).bind(&reservation.unit).bind(currencyKey(reservation.currency.as_deref())).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(())
}
