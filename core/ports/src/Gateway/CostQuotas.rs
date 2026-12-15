//! Cost quotas: the largest cost one attempt can reach, conversion into a
//! limit's currency, and calendar periods.
use super::{Amount::Amount, Invalid, Ledger::CostBound};
use crate::{Fault, Result};
use ArmillaryProtocol::{GatewayPrice, GatewayQuotaLimit};
use chrono::{Datelike, LocalResult, NaiveDate, TimeZone};
use std::collections::BTreeMap;

/// Decimal places of a converted bound or settled amount.
const ConversionPrecision: u64 = 6;

/// Whether `limit` meters cost in a currency.
pub fn IsCostLimit(Limit: &GatewayQuotaLimit) -> bool {
    Limit.Currency.is_some() && Limit.Metric == "Cost" && Limit.Unit == "Currency"
}

/// Token metrics billed at output rates; every other token metric is input.
fn IsOutput(Metric: &str) -> bool {
    matches!(
        Metric,
        "Output" | "Reasoning" | "ImageOutputTokens" | "AudioOutputTokens" | "VideoOutputTokens"
    )
}

/// The largest cost of an attempt bounded by `bound`, per price currency.
/// Input tokens are charged at the highest input-side rate and output tokens
/// at the highest output-side rate, so cache writes or other sub-metrics
/// priced above the base rate are covered. A priced metric without a bound
/// fails, since its cost could not be limited.
pub fn CostBound(Prices: &[GatewayPrice], Bound: &CostBound) -> Result<BTreeMap<String, Amount>> {
    // A call that consumes nothing, such as a probe, costs nothing whatever is priced.
    if Bound.InputTokens == 0
        && Bound.OutputTokens == 0
        && Bound.Quantities.values().all(|Uses| *Uses == 0)
        && Bound.Requests.values().all(|Uses| *Uses == 0)
    {
        return Ok(BTreeMap::new());
    }
    let mut Rates: BTreeMap<(&str, bool), Amount> = BTreeMap::new();
    let mut Totals: BTreeMap<String, Amount> = BTreeMap::new();
    let mut ModelPriced = false;
    for Price in Prices {
        let Rate: Amount = super::AbsoluteRate(Price)?;
        if let Some(Quantity) = Bound
            .Quantities
            .get(&(Price.Metric.clone(), Price.Unit.clone()))
        {
            ModelPriced = true;
            let Amount = Amount::from(*Quantity).MulCeil(Rate, ConversionPrecision)?;
            let Total = Totals.entry(Price.Currency.clone()).or_default();
            *Total = Total.CheckedAdd(Amount)?;
            continue;
        }
        match Price.Unit.as_str() {
            "Token" => {
                ModelPriced = true;
                let Entry = Rates
                    .entry((Price.Currency.as_str(), IsOutput(&Price.Metric)))
                    .or_default();
                *Entry = (*Entry).max(Rate);
            }
            // A per-second price, like a per-request one, is bounded by the call's count of its unit.
            "Request" | "Second" => {
                ModelPriced |= Price.Unit == "Second";
                let Uses = Bound.Requests.get(&Price.Metric).map_or(0, |Value| *Value);
                let Amount = Amount::from(Uses).MulCeil(Rate, ConversionPrecision)?;
                let Total = Totals.entry(Price.Currency.clone()).or_default();
                *Total = Total.CheckedAdd(Amount)?;
            }
            "Post" | "Profile"
                if !Bound.Requests.contains_key("XSearch")
                    && matches!(Price.Metric.as_str(), "XPostsFetched" | "XUsersFetched") => {}
            _ if Rate == Amount::Zero => {}
            _ => {
                return Err(Fault::New(
                    "Gateway.QuotaEstimateUnavailable",
                    "A priced metric of this call has no bound for a cost quota",
                )
                .Param("Metric", Price.Metric.clone())
                .Param("Unit", Price.Unit.clone()));
            }
        }
    }
    for ((Metric, Unit), Quantity) in &Bound.Quantities {
        if *Quantity > 0
            && !Prices
                .iter()
                .any(|Price| Price.Metric == *Metric && Price.Unit == *Unit)
        {
            return Err(Fault::New(
                "Gateway.QuotaEstimateUnavailable",
                "A billable quantity has no price",
            )
            .Param("Metric", Metric.clone())
            .Param("Unit", Unit.clone()));
        }
    }
    if !ModelPriced {
        return Err(Fault::New(
            "Gateway.QuotaEstimateUnavailable",
            "A cost quota requires the call's model to be priced",
        ));
    }
    for ((Currency, Output), Rate) in Rates {
        let Tokens = if Output {
            Bound.OutputTokens
        } else {
            Bound.InputTokens
        };
        let Amount = Amount::from(Tokens).MulCeil(Rate, ConversionPrecision)?;
        let Total = Totals.entry(Currency.to_owned()).or_default();
        *Total = Total.CheckedAdd(Amount)?;
    }
    Ok(Totals)
}

/// `amount` in `currency` converted into `limit`'s currency with the
/// limit's rates, rounded upward.
pub fn Convert(Amount: Amount, Currency: &str, Limit: &GatewayQuotaLimit) -> Result<Amount> {
    let Target = Limit
        .Currency
        .as_deref()
        .ok_or_else(|| Invalid("Conversion requires a currency limit"))?;
    if Currency == Target {
        return Ok(Amount);
    }
    let Rate = Limit
        .ExchangeRates
        .iter()
        .flatten()
        .find(|Rate| Rate.From == Currency)
        .ok_or_else(|| {
            Fault::New(
                "Gateway.ExchangeRateMissing",
                "The quota has no exchange rate for this currency",
            )
            .Param("From", Currency.to_owned())
            .Param("To", Target.to_owned())
        })?;
    Amount.MulCeil(Rate.Rate.parse()?, ConversionPrecision)
}

/// The cost bound of an attempt in `limit`'s currency.
pub fn LimitBound(
    Prices: &[GatewayPrice],
    Bound: &CostBound,
    Limit: &GatewayQuotaLimit,
) -> Result<Amount> {
    let mut Total = Amount::Zero;
    for (Currency, Amount) in CostBound(Prices, Bound)? {
        Total = Total.CheckedAdd(Convert(Amount, &Currency, Limit)?)?;
    }
    Ok(Total)
}

/// The period of `limit` containing `timestamp`, in Unix milliseconds.
pub fn Period(Limit: &GatewayQuotaLimit, Timestamp: u64) -> Result<(u64, u64)> {
    if Limit.Calendar.as_deref() == Some("Month") {
        return CalendarMonth(&Limit.TimeZone, Timestamp);
    }
    let Duration = Limit
        .PeriodSeconds
        .checked_mul(1000)
        .ok_or_else(|| Invalid("Quota period overflow"))?;
    let Elapsed = Timestamp
        .checked_sub(Limit.PeriodAnchorUnixMs)
        .ok_or_else(|| Invalid("Quota period has not started"))?;
    let Start = Limit.PeriodAnchorUnixMs + (Elapsed / Duration) * Duration;
    let End = Start
        .checked_add(Duration)
        .filter(|Value| *Value <= crate::Limits::ExactInteger)
        .ok_or_else(|| Invalid("Quota period overflow"))?;
    Ok((Start, End))
}

/// The calendar month containing `timestamp` in `zone`.
fn CalendarMonth(Zone: &str, Timestamp: u64) -> Result<(u64, u64)> {
    let Zone: chrono_tz::Tz = Zone.parse().map_err(Invalid)?;
    let Instant = i64::try_from(Timestamp)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .ok_or_else(|| Invalid("Quota timestamp is out of range"))?;
    let Local = Instant.with_timezone(&Zone);
    let First = NaiveDate::from_ymd_opt(Local.year(), Local.month(), 1)
        .ok_or_else(|| Invalid("Invalid quota month"))?;
    let Next = First
        .checked_add_months(chrono::Months::new(1))
        .ok_or_else(|| Invalid("Quota period overflow"))?;
    let Start = |Date: NaiveDate| -> Result<u64> {
        let Midnight = Date.and_hms_opt(0, 0, 0).expect("midnight");
        // A zone that skips midnight starts the day at its first valid instant.
        let Moment = match Zone.from_local_datetime(&Midnight) {
            LocalResult::Single(Moment) | LocalResult::Ambiguous(Moment, _) => Moment,
            LocalResult::None => Zone
                .from_local_datetime(&(Midnight + chrono::Duration::hours(1)))
                .earliest()
                .ok_or_else(|| Invalid("Invalid quota month start"))?,
        };
        u64::try_from(Moment.timestamp_millis()).map_err(Invalid)
    };
    Ok((Start(First)?, Start(Next)?))
}
