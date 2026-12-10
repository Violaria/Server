//! Astra GatewayMetering::priceFor concepts, adapted to versioned exact decimals.
//! Unlike its floating-point/unpriced-zero path, absent evidence remains unknown.
use super::{amount::Amount, invalid};
use crate::Result;
use armillaryProtocol::*;
use std::collections::{BTreeMap, BTreeSet};

pub fn estimatedOutput(tokens: u64) -> GatewayUsage {
    GatewayUsage {
        quantities: vec![
            GatewayUsageQuantity {
                metric: "input".into(),
                unit: "token".into(),
                quantity: None,
                provenance: GatewayUsageProvenance::Unavailable,
                includedIn: None,
            },
            GatewayUsageQuantity {
                metric: "output".into(),
                unit: "token".into(),
                quantity: Some(tokens.to_string()),
                provenance: GatewayUsageProvenance::Estimated,
                includedIn: None,
            },
        ],
        raw: None,
    }
}
/// Usage of an execution: what was observed, or no quantities at all when
/// nothing was reported.
pub fn observedUsage(observed: Option<GatewayUsage>) -> GatewayUsage {
    observed.unwrap_or(GatewayUsage {
        quantities: vec![],
        raw: None,
    })
}
/// Bounded raw evidence. Large metadata cannot discard an otherwise valid result.
pub fn opaqueUsage(value: &serde_json::Value) -> GatewayUsage {
    let bytes = crate::stableJson::toVec(value).expect("JSON value");
    let raw = if bytes.len() > 15 * 1024 {
        serde_json::json!({"omitted":true,"bytes":bytes.len(),"digest":crate::digest(&bytes)})
    } else {
        value.clone()
    };
    GatewayUsage {
        quantities: vec![],
        raw: Some(BTreeMap::from([("native".into(), raw)])),
    }
}
pub fn partial(usage: &GatewayUsage) -> GatewayUsage {
    let mut result = usage.clone();
    for quantity in &mut result.quantities {
        if quantity.provenance == GatewayUsageProvenance::Reported {
            quantity.provenance = GatewayUsageProvenance::Partial;
        }
    }
    result
}
pub fn unavailable() -> GatewayCost {
    GatewayCost {
        provenance: "unavailable".into(),
        currency: None,
        amount: None,
        prices: vec![],
        lines: None,
        missingMetrics: Some(vec!["price".into()]),
    }
}
fn descendant(usage: &GatewayUsage, metric: &str, parent: &str) -> bool {
    let mut next = Some(metric);
    for _ in 0..=64 {
        let Some(id) = next else { return false };
        if id == parent {
            return true;
        }
        next = usage
            .quantities
            .iter()
            .find(|quantity| quantity.metric == id)
            .and_then(|quantity| quantity.includedIn.as_deref());
    }
    false
}
fn covers(usage: &GatewayUsage, price: &GatewayPrice, quantity: &GatewayUsageQuantity) -> bool {
    quantity.unit == price.unit
        && descendant(usage, &quantity.metric, &price.metric)
        && !super::excludedMetrics(price)
            .iter()
            .any(|metric| descendant(usage, &quantity.metric, metric))
}
fn currencyCost(
    prices: &[&GatewayPrice],
    usage: &GatewayUsage,
    currency: &str,
) -> Result<GatewayCost> {
    let mut missing = BTreeSet::new();
    let mut lines = Vec::new();
    let mut total = Amount::ZERO;
    for quantity in &usage.quantities {
        let coverage = prices
            .iter()
            .filter(|price| covers(usage, price, quantity))
            .count();
        if coverage > 1 {
            return Err(invalid("Price lines overlap included usage"));
        }
        // A reported zero incurs no cost even when this currency has no price for its tier.
        let knownZero = quantity.provenance == GatewayUsageProvenance::Reported
            && quantity
                .quantity
                .as_deref()
                .and_then(|value| value.parse::<Amount>().ok())
                == Some(Amount::ZERO);
        if coverage == 0 && !knownZero {
            missing.insert(quantity.metric.clone());
        }
    }
    for price in prices {
        let Some(usageQuantity) = usage
            .quantities
            .iter()
            .find(|quantity| quantity.metric == price.metric && quantity.unit == price.unit)
        else {
            missing.insert(price.metric.clone());
            continue;
        };
        let Some(value) = &usageQuantity.quantity else {
            missing.insert(usageQuantity.metric.clone());
            continue;
        };
        let mut quantity: Amount = value.parse()?;
        let excluded = super::excludedMetrics(price);
        let mut known = true;
        for (index, name) in excluded.iter().enumerate() {
            if !usage
                .quantities
                .iter()
                .any(|quantity| &quantity.metric == name)
            {
                known = false;
                missing.insert(name.clone());
                continue;
            }
            if name == &price.metric
                || !descendant(usage, name, &price.metric)
                || excluded[..index]
                    .iter()
                    .any(|other| descendant(usage, name, other) || descendant(usage, other, name))
            {
                return Err(invalid(
                    "Price exclusions must be disjoint included metrics",
                ));
            }
            let excludedQuantity = usage
                .quantities
                .iter()
                .find(|quantity| &quantity.metric == name)
                .expect("checked metric");
            if excludedQuantity.provenance == GatewayUsageProvenance::Partial {
                missing.insert(name.clone());
            }
            match excludedQuantity.quantity.as_ref() {
                Some(amount) => quantity = quantity.checkedSub(amount.parse()?)?,
                None => {
                    known = false;
                    missing.insert(name.clone());
                }
            }
        }
        if !known {
            continue;
        }
        if usageQuantity.provenance == GatewayUsageProvenance::Partial {
            missing.insert(usageQuantity.metric.clone());
        }
        let precision = super::pricePrecision(price);
        let amount = quantity.mulCeil(price.pricePerUnit.parse()?, precision)?;
        total = total.checkedAdd(amount)?;
        lines.push(GatewayCostLine {
            price: VersionRef {
                id: price.id.clone(),
                revision: price.revision,
            },
            metric: price.metric.clone(),
            unit: price.unit.clone(),
            quantity: quantity.to_string(),
            amount: amount.to_string(),
            precision,
            rounding: "ceiling".into(),
        });
    }
    Ok(GatewayCost {
        provenance: if lines.is_empty() {
            "unavailable"
        } else if missing.is_empty() {
            "estimated"
        } else {
            "partial"
        }
        .into(),
        currency: Some(currency.into()),
        amount: (!lines.is_empty()).then(|| total.to_string()),
        prices: prices
            .iter()
            .map(|price| VersionRef {
                id: price.id.clone(),
                revision: price.revision,
            })
            .collect(),
        lines: Some(lines),
        missingMetrics: Some(missing.into_iter().collect()),
    })
}
/// Cost of `usage` at the prices an attempt pinned when it was prepared. Every
/// stored attempt carries that snapshot, so one without it is not valid.
pub fn attemptEstimate(attempt: &GatewayAttempt, usage: &GatewayUsage) -> Result<Vec<GatewayCost>> {
    let prices = attempt
        .priceSnapshot
        .as_deref()
        .ok_or_else(|| invalid("Attempt has no pinned price snapshot"))?;
    Ok(estimate(prices, usage))
}
/// Pricing cannot destroy an accepted native response. Unpriceable or overlapping
/// evidence produces an explicit unavailable cost, not a provider execution error.
pub fn estimate(prices: &[GatewayPrice], usage: &GatewayUsage) -> Vec<GatewayCost> {
    if prices.is_empty() {
        return vec![unavailable()];
    }
    let mut currencies = BTreeMap::<&str, Vec<&GatewayPrice>>::new();
    for price in prices {
        currencies.entry(&price.currency).or_default().push(price);
    }
    currencies
        .into_iter()
        .map(|(currency, prices)| {
            // Prices that cannot be applied yield an explicit unavailable cost, never a failed settlement.
            currencyCost(&prices, usage, currency).unwrap_or_else(|_| GatewayCost {
                currency: Some(currency.into()),
                prices: prices
                    .iter()
                    .map(|price| VersionRef {
                        id: price.id.clone(),
                        revision: price.revision,
                    })
                    .collect(),
                missingMetrics: Some(vec!["pricing.invalid".into()]),
                ..unavailable()
            })
        })
        .collect()
}
