//! Astra GatewayMetering::priceFor concepts, adapted to versioned exact decimals.
//! Unlike its floating-point/unpriced-zero path, absent evidence remains unknown.
use super::{Amount::Amount, Invalid};
use crate::Result;
use ArmillaryProtocol::*;
use std::collections::{BTreeMap, BTreeSet};

pub fn EstimatedOutput(Tokens: u64) -> GatewayUsage {
    GatewayUsage {
        ReportedTier: None,
        Quantities: vec![
            GatewayUsageQuantity {
                Metric: "Input".into(),
                Unit: "Token".into(),
                Quantity: None,
                Provenance: GatewayUsageProvenance::Unavailable,
                IncludedIn: None,
            },
            GatewayUsageQuantity {
                Metric: "Output".into(),
                Unit: "Token".into(),
                Quantity: Some(Tokens.to_string()),
                Provenance: GatewayUsageProvenance::Estimated,
                IncludedIn: None,
            },
        ],
        Raw: None,
    }
}
/// Usage of an execution: what was observed, or no quantities at all when
/// nothing was reported.
pub fn ObservedUsage(Observed: Option<GatewayUsage>) -> GatewayUsage {
    Observed.unwrap_or(GatewayUsage {
        ReportedTier: None,
        Quantities: vec![],
        Raw: None,
    })
}
/// Bounded raw evidence. Large metadata cannot discard an otherwise valid result.
pub fn OpaqueUsage(Value: &serde_json::Value) -> GatewayUsage {
    let Bytes = crate::StableJson::ToVec(Value).expect("JSON value");
    let Raw = if Bytes.len() > 15 * 1024 {
        serde_json::json!({"Omitted":true,"Bytes":Bytes.len(),"Digest":crate::Digest(&Bytes)})
    } else {
        Value.clone()
    };
    GatewayUsage {
        ReportedTier: None,
        Quantities: vec![],
        Raw: Some(BTreeMap::from([("Native".into(), Raw)])),
    }
}
pub fn Partial(Usage: &GatewayUsage) -> GatewayUsage {
    let mut Result = Usage.clone();
    for Quantity in &mut Result.Quantities {
        if Quantity.Provenance == GatewayUsageProvenance::Reported {
            Quantity.Provenance = GatewayUsageProvenance::Partial;
        }
    }
    Result
}
pub fn Unavailable() -> GatewayCost {
    GatewayCost {
        Conversion: None,
        Provenance: "Unavailable".into(),
        Currency: None,
        Amount: None,
        Prices: vec![],
        Lines: None,
        MissingMetrics: Some(vec!["Price".into()]),
    }
}
fn Descendant(Usage: &GatewayUsage, Metric: &str, Parent: &str) -> bool {
    let mut Next = Some(Metric);
    for _ in 0..=64 {
        let Some(Id) = Next else { return false };
        if Id == Parent {
            return true;
        }
        Next = Usage
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == Id)
            .and_then(|Quantity| Quantity.IncludedIn.as_deref());
    }
    false
}
fn Covers(Usage: &GatewayUsage, Price: &GatewayPrice, Quantity: &GatewayUsageQuantity) -> bool {
    Quantity.Unit == Price.Unit
        && Descendant(Usage, &Quantity.Metric, &Price.Metric)
        && !super::ExcludedMetrics(Price)
            .iter()
            .any(|Metric| Descendant(Usage, &Quantity.Metric, Metric))
}
fn CurrencyCost(
    Prices: &[&GatewayPrice],
    Usage: &GatewayUsage,
    Currency: &str,
) -> Result<GatewayCost> {
    let mut Missing = BTreeSet::new();
    let mut Lines = Vec::new();
    let mut Total = Amount::Zero;
    for Quantity in &Usage.Quantities {
        let Coverage = Prices
            .iter()
            .filter(|Price| Covers(Usage, Price, Quantity))
            .count();
        if Coverage > 1 {
            return Err(Invalid("Price lines overlap included usage"));
        }
        // A reported zero incurs no cost even when this currency has no price for its tier.
        let KnownZero = Quantity.Provenance == GatewayUsageProvenance::Reported
            && Quantity
                .Quantity
                .as_deref()
                .and_then(|Value| Value.parse::<Amount>().ok())
                == Some(Amount::Zero);
        if Coverage == 0 && !KnownZero {
            Missing.insert(Quantity.Metric.clone());
        }
    }
    for Price in Prices {
        let Some(UsageQuantity) = Usage
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == Price.Metric && Quantity.Unit == Price.Unit)
        else {
            // Another capability can share the same prices. An absent free
            // metric contributes no charge and supplies no quantity or line.
            // A parent that deducts this metric still requires its own evidence.
            if super::AbsoluteRate(Price)? != Amount::Zero
                || !super::ExcludedMetrics(Price).is_empty()
                || Usage.Quantities.iter().any(|Q| Q.Metric == Price.Metric)
            {
                Missing.insert(Price.Metric.clone());
            }
            continue;
        };
        let Some(Value) = &UsageQuantity.Quantity else {
            Missing.insert(UsageQuantity.Metric.clone());
            continue;
        };
        let mut Quantity: Amount = Value.parse()?;
        let Excluded = super::ExcludedMetrics(Price);
        let mut Known = true;
        for (Index, Name) in Excluded.iter().enumerate() {
            if !Usage
                .Quantities
                .iter()
                .any(|Quantity| &Quantity.Metric == Name)
            {
                Known = false;
                Missing.insert(Name.clone());
                continue;
            }
            if Name == &Price.Metric
                || !Descendant(Usage, Name, &Price.Metric)
                || Excluded[..Index]
                    .iter()
                    .any(|Other| Descendant(Usage, Name, Other) || Descendant(Usage, Other, Name))
            {
                return Err(Invalid(
                    "Price exclusions must be disjoint included metrics",
                ));
            }
            let ExcludedQuantity = Usage
                .Quantities
                .iter()
                .find(|Quantity| &Quantity.Metric == Name)
                .expect("checked metric");
            if ExcludedQuantity.Provenance == GatewayUsageProvenance::Partial {
                Missing.insert(Name.clone());
            }
            match ExcludedQuantity.Quantity.as_ref() {
                Some(Amount) => Quantity = Quantity.CheckedSub(Amount.parse()?)?,
                None => {
                    Known = false;
                    Missing.insert(Name.clone());
                }
            }
        }
        if !Known {
            continue;
        }
        if UsageQuantity.Provenance == GatewayUsageProvenance::Partial {
            Missing.insert(UsageQuantity.Metric.clone());
        }
        let Precision = super::PricePrecision(Price);
        let Amount = Quantity.MulCeil(super::AbsoluteRate(Price)?, Precision)?;
        Total = Total.CheckedAdd(Amount)?;
        Lines.push(GatewayCostLine {
            Source: None,
            Price: VersionRef {
                Id: Price.Id.clone(),
                Revision: Price.Revision,
            },
            Metric: Price.Metric.clone(),
            Unit: Price.Unit.clone(),
            Quantity: Quantity.to_string(),
            Amount: Amount.to_string(),
            Precision,
            Rounding: "Ceiling".into(),
        });
    }
    Ok(GatewayCost {
        Conversion: None,
        Provenance: if Lines.is_empty() {
            "Unavailable"
        } else if Missing.is_empty() {
            "Estimated"
        } else {
            "Partial"
        }
        .into(),
        Currency: Some(Currency.into()),
        Amount: (!Lines.is_empty()).then(|| Total.to_string()),
        Prices: Prices
            .iter()
            .map(|Price| VersionRef {
                Id: Price.Id.clone(),
                Revision: Price.Revision,
            })
            .collect(),
        Lines: Some(Lines),
        MissingMetrics: Some(Missing.into_iter().collect()),
    })
}
/// Cost of `usage` at the prices an attempt pinned when it was prepared. Every
/// stored attempt carries that snapshot, so one without it is not valid.
pub fn AttemptEstimate(Attempt: &GatewayAttempt, Usage: &GatewayUsage) -> Result<Vec<GatewayCost>> {
    if Attempt.Decision.Target.Driver == "Armillary"
        && let Some(Raw) = Usage
            .Raw
            .as_ref()
            .and_then(|Fields| Fields.get("ArmillaryCost"))
    {
        if Raw.is_null() {
            return Ok(vec![Unavailable()]);
        }
        let mut Cost: GatewayCost =
            serde_json::from_value(Raw.clone()).map_err(|_| Invalid("Invalid upstream cost"))?;
        if let (Some(Amount), Some(_)) = (&Cost.Amount, &Cost.Currency)
            && matches!(Cost.Provenance.as_str(), "Estimated" | "ProviderConfirmed")
        {
            Amount.parse::<super::Amount::Amount>()?;
            Cost.Provenance = "ProviderConfirmed".into();
            Cost.Conversion = None;
            return Ok(vec![Cost]);
        }
        return Ok(vec![Unavailable()]);
    }
    let Prices = Attempt
        .PriceSnapshot
        .as_deref()
        .ok_or_else(|| Invalid("Attempt has no pinned price snapshot"))?;
    if let Some(Plan) = &Attempt.PricePlan {
        // Pricing errors cannot discard an accepted provider response.
        return Ok(
            match super::PriceBook::Settle(Attempt, Plan, Prices, Usage) {
                Ok(Costs) => Costs,
                Err(_) => vec![GatewayCost {
                    MissingMetrics: Some(vec!["Pricing.Invalid".into()]),
                    ..Unavailable()
                }],
            },
        );
    }
    Ok(Estimate(Prices, Usage))
}
/// Pricing cannot destroy an accepted native response. Unpriceable or overlapping
/// evidence produces an explicit unavailable cost, not a provider execution error.
pub fn Estimate(Prices: &[GatewayPrice], Usage: &GatewayUsage) -> Vec<GatewayCost> {
    if Prices.is_empty() {
        return vec![Unavailable()];
    }
    let mut Currencies = BTreeMap::<&str, Vec<&GatewayPrice>>::new();
    for Price in Prices {
        Currencies.entry(&Price.Currency).or_default().push(Price);
    }
    Currencies
        .into_iter()
        .map(|(Currency, Prices)| {
            // Prices that cannot be applied yield an explicit unavailable cost, never a failed settlement.
            CurrencyCost(&Prices, Usage, Currency).unwrap_or_else(|_| GatewayCost {
                Currency: Some(Currency.into()),
                Prices: Prices
                    .iter()
                    .map(|Price| VersionRef {
                        Id: Price.Id.clone(),
                        Revision: Price.Revision,
                    })
                    .collect(),
                MissingMetrics: Some(vec!["Pricing.Invalid".into()]),
                ..Unavailable()
            })
        })
        .collect()
}
