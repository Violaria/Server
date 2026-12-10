//! Cost quotas: the largest cost one attempt can reach, conversion into a
//! limit's currency, and calendar periods.
use super::{Amount::Amount, invalid, Ledger::CostBound};
use crate::{Fault, Result};
use ArmillaryProtocol::{GatewayPrice, GatewayQuotaLimit};
use chrono::{Datelike, LocalResult, NaiveDate, TimeZone};
use std::collections::BTreeMap;

/// Decimal places of a converted bound or settled amount.
const CONVERSION_PRECISION: u64 = 6;

/// Whether `limit` meters cost in a currency.
pub fn isCostLimit(limit: &GatewayQuotaLimit) -> bool {
    limit.currency.is_some() && limit.metric == "cost" && limit.unit == "currency"
}

/// Token metrics billed at output rates; every other token metric is input.
fn isOutput(metric: &str) -> bool {
    matches!(
        metric,
        "output" | "reasoning" | "imageOutputTokens" | "audioOutputTokens" | "videoOutputTokens"
    )
}

/// The largest cost of an attempt bounded by `bound`, per price currency.
/// Input tokens are charged at the highest input-side rate and output tokens
/// at the highest output-side rate, so cache writes or other sub-metrics
/// priced above the base rate are covered. A priced metric without a bound
/// fails, since its cost could not be limited.
pub fn costBound(prices: &[GatewayPrice], bound: &CostBound) -> Result<BTreeMap<String, Amount>> {
    // A call that consumes nothing, such as a probe, costs nothing whatever is priced.
    if bound.inputTokens == 0
        && bound.outputTokens == 0
        && bound.quantities.values().all(|uses| *uses == 0)
        && bound.requests.values().all(|uses| *uses == 0)
    {
        return Ok(BTreeMap::new());
    }
    let mut rates: BTreeMap<(&str, bool), Amount> = BTreeMap::new();
    let mut totals: BTreeMap<String, Amount> = BTreeMap::new();
    let mut modelPriced = false;
    for price in prices {
        let rate: Amount = price.pricePerUnit.parse()?;
        if let Some(quantity) = bound
            .quantities
            .get(&(price.metric.clone(), price.unit.clone()))
        {
            modelPriced = true;
            let amount = Amount::from(*quantity).mulCeil(rate, CONVERSION_PRECISION)?;
            let total = totals.entry(price.currency.clone()).or_default();
            *total = total.checkedAdd(amount)?;
            continue;
        }
        match price.unit.as_str() {
            "token" => {
                modelPriced = true;
                let entry = rates
                    .entry((price.currency.as_str(), isOutput(&price.metric)))
                    .or_default();
                *entry = (*entry).max(rate);
            }
            // A per-second price, like a per-request one, is bounded by the call's count of its unit.
            "request" | "second" => {
                modelPriced |= price.unit == "second";
                let uses = bound.requests.get(&price.metric).copied().unwrap_or(0);
                let amount = Amount::from(uses).mulCeil(rate, CONVERSION_PRECISION)?;
                let total = totals.entry(price.currency.clone()).or_default();
                *total = total.checkedAdd(amount)?;
            }
            _ if rate == Amount::ZERO => {}
            _ => {
                return Err(Fault::new(
                    "gateway.quotaEstimateUnavailable",
                    "A priced metric of this call has no bound for a cost quota",
                )
                .param("metric", price.metric.clone())
                .param("unit", price.unit.clone()));
            }
        }
    }
    for ((metric, unit), quantity) in &bound.quantities {
        if *quantity > 0
            && !prices
                .iter()
                .any(|price| price.metric == *metric && price.unit == *unit)
        {
            return Err(Fault::new(
                "gateway.quotaEstimateUnavailable",
                "A billable quantity has no price",
            )
            .param("metric", metric.clone())
            .param("unit", unit.clone()));
        }
    }
    if !modelPriced {
        return Err(Fault::new(
            "gateway.quotaEstimateUnavailable",
            "A cost quota requires the call's model to be priced",
        ));
    }
    for ((currency, output), rate) in rates {
        let tokens = if output {
            bound.outputTokens
        } else {
            bound.inputTokens
        };
        let amount = Amount::from(tokens).mulCeil(rate, CONVERSION_PRECISION)?;
        let total = totals.entry(currency.to_owned()).or_default();
        *total = total.checkedAdd(amount)?;
    }
    Ok(totals)
}

/// `amount` in `currency` converted into `limit`'s currency with the
/// limit's rates, rounded upward.
pub fn convert(amount: Amount, currency: &str, limit: &GatewayQuotaLimit) -> Result<Amount> {
    let target = limit
        .currency
        .as_deref()
        .ok_or_else(|| invalid("Conversion requires a currency limit"))?;
    if currency == target {
        return Ok(amount);
    }
    let rate = limit
        .exchangeRates
        .iter()
        .flatten()
        .find(|rate| rate.from == currency)
        .ok_or_else(|| {
            Fault::new(
                "gateway.exchangeRateMissing",
                "The quota has no exchange rate for this currency",
            )
            .param("from", currency.to_owned())
            .param("to", target.to_owned())
        })?;
    amount.mulCeil(rate.rate.parse()?, CONVERSION_PRECISION)
}

/// The cost bound of an attempt in `limit`'s currency.
pub fn limitBound(
    prices: &[GatewayPrice],
    bound: &CostBound,
    limit: &GatewayQuotaLimit,
) -> Result<Amount> {
    let mut total = Amount::ZERO;
    for (currency, amount) in costBound(prices, bound)? {
        total = total.checkedAdd(convert(amount, &currency, limit)?)?;
    }
    Ok(total)
}

/// The period of `limit` containing `timestamp`, in Unix milliseconds.
pub fn period(limit: &GatewayQuotaLimit, timestamp: u64) -> Result<(u64, u64)> {
    if limit.calendar.as_deref() == Some("month") {
        return calendarMonth(&limit.timeZone, timestamp);
    }
    let duration = limit
        .periodSeconds
        .checked_mul(1000)
        .ok_or_else(|| invalid("Quota period overflow"))?;
    let elapsed = timestamp
        .checked_sub(limit.periodAnchorUnixMs)
        .ok_or_else(|| invalid("Quota period has not started"))?;
    let start = limit.periodAnchorUnixMs + (elapsed / duration) * duration;
    let end = start
        .checked_add(duration)
        .filter(|value| *value <= crate::Limits::EXACT_INTEGER)
        .ok_or_else(|| invalid("Quota period overflow"))?;
    Ok((start, end))
}

/// The calendar month containing `timestamp` in `zone`.
fn calendarMonth(zone: &str, timestamp: u64) -> Result<(u64, u64)> {
    let zone: chrono_tz::Tz = zone.parse().map_err(invalid)?;
    let instant = i64::try_from(timestamp)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .ok_or_else(|| invalid("Quota timestamp is out of range"))?;
    let local = instant.with_timezone(&zone);
    let first = NaiveDate::from_ymd_opt(local.year(), local.month(), 1)
        .ok_or_else(|| invalid("Invalid quota month"))?;
    let next = first
        .checked_add_months(chrono::Months::new(1))
        .ok_or_else(|| invalid("Quota period overflow"))?;
    let start = |date: NaiveDate| -> Result<u64> {
        let midnight = date.and_hms_opt(0, 0, 0).expect("midnight");
        // A zone that skips midnight starts the day at its first valid instant.
        let moment = match zone.from_local_datetime(&midnight) {
            LocalResult::Single(moment) | LocalResult::Ambiguous(moment, _) => moment,
            LocalResult::None => zone
                .from_local_datetime(&(midnight + chrono::Duration::hours(1)))
                .earliest()
                .ok_or_else(|| invalid("Invalid quota month start"))?,
        };
        u64::try_from(moment.timestamp_millis()).map_err(invalid)
    };
    Ok((start(first)?, start(next)?))
}
