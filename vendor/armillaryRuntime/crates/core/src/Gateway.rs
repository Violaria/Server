//! Model Gateway Core storage contracts and provider-independent invariants.
//! Route resolution is implemented by ArmillaryGateway, not by storage or drivers.
use crate::{Fault, Result};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde_json::json;
use std::collections::BTreeSet;

pub mod Accounting;
pub mod Amount;
pub mod CostQuotas;
pub mod Dispatch;
pub mod Health;
pub mod Kinds;
pub mod Ledger;
pub mod Operations;
pub mod Selection;
pub mod Snapshot;

pub fn invalid(message: impl std::fmt::Display) -> Fault {
    Fault::new("gateway.invalid", message.to_string())
}

/// Decimal places a price rounds its amounts to when it states no precision.
pub const DEFAULT_PRICE_PRECISION: u64 = 18;
/// Precision of a price: the stated one, else the default.
pub fn pricePrecision(price: &GatewayPrice) -> u64 {
    price.precision.unwrap_or(DEFAULT_PRICE_PRECISION)
}
/// A price that lists no excluded metrics charges every quantity of its metric.
pub fn excludedMetrics(price: &GatewayPrice) -> &[String] {
    price.excludeMetrics.as_deref().unwrap_or(&[])
}
/// Wait before a retry when the route policy states no backoff.
pub const DEFAULT_RETRY_BACKOFF_MS: u64 = 500;
/// Backoff of a retry policy: the stated one, else the default.
pub fn retryBackoffMs(policy: &GatewayRetryPolicy) -> u64 {
    policy.backoffMs.unwrap_or(DEFAULT_RETRY_BACKOFF_MS)
}
/// An attempt carries costs from its settlement on; before that it has none.
pub fn settledCosts(attempt: &GatewayAttempt) -> &[GatewayCost] {
    attempt.costs.as_deref().unwrap_or(&[])
}
/// Earliest moment an attempt may settle: its dispatch, or its creation when
/// it was never sent.
pub fn earliestSettlement(attempt: &GatewayAttempt) -> u64 {
    attempt
        .dispatchedAtUnixMs
        .unwrap_or(attempt.createdAtUnixMs)
}

pub fn configurationIdentity(config: &GatewayConfiguration) -> (&'static str, &str, u64) {
    match config {
        GatewayConfiguration::Routes(config) => {
            (Kinds::ROUTES, &config.value.id, config.value.revision)
        }
        GatewayConfiguration::Policies(config) => {
            (Kinds::POLICIES, &config.value.id, config.value.revision)
        }
        GatewayConfiguration::Consumers(config) => {
            (Kinds::CONSUMERS, &config.value.id, config.value.revision)
        }
        GatewayConfiguration::Quotas(config) => {
            (Kinds::QUOTAS, &config.value.id, config.value.revision)
        }
        GatewayConfiguration::InstancePolicies(config) => (
            Kinds::INSTANCE_POLICIES,
            &config.value.id,
            config.value.revision,
        ),
        GatewayConfiguration::Prices(config) => {
            (Kinds::PRICES, &config.value.id, config.value.revision)
        }
    }
}

pub fn validateConfiguration(config: &GatewayConfiguration) -> Result<()> {
    ValidateDocument("GatewayConfiguration", &json!(config)).map_err(invalid)?;
    match config {
        GatewayConfiguration::Routes(config) => validateRoute(&config.value)?,
        GatewayConfiguration::Quotas(config) => {
            let mut ids = BTreeSet::new();
            let mut metrics = BTreeSet::new();
            for limit in &config.value.limits {
                if !ids.insert(&limit.id)
                    || !metrics.insert((&limit.metric, &limit.unit, &limit.currency))
                {
                    return Err(invalid(
                        "Quota limits must have unique IDs and metric/unit/currency",
                    ));
                }
                limit.timeZone.parse::<chrono_tz::Tz>().map_err(invalid)?;
                if let Some(rates) = &limit.exchangeRates {
                    let Some(currency) = &limit.currency else {
                        return Err(invalid("Exchange rates require a currency limit"));
                    };
                    let mut from = BTreeSet::new();
                    for rate in rates {
                        if &rate.from == currency || !from.insert(&rate.from) {
                            return Err(invalid(
                                "Exchange rates must name distinct other currencies",
                            ));
                        }
                        if rate.rate.parse::<Amount::Amount>()? == Amount::Amount::ZERO {
                            return Err(invalid("Exchange rates must be positive"));
                        }
                    }
                }
            }
        }
        GatewayConfiguration::Prices(config) => {
            if config
                .value
                .effectiveUntilUnixMs
                .is_some_and(|end| end <= config.value.effectiveFromUnixMs)
            {
                return Err(invalid("Price interval must be increasing"));
            }
            let mut excluded = BTreeSet::new();
            for metric in excludedMetrics(&config.value) {
                if metric == &config.value.metric || !excluded.insert(metric) {
                    return Err(invalid(
                        "Price exclusions must be unique and exclude child metrics only",
                    ));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub fn validateRoute(route: &GatewayRoute) -> Result<()> {
    ValidateDocument("GatewayRoute", &json!(route)).map_err(invalid)?;
    let mut names = BTreeSet::from([&route.id]);
    for alias in &route.aliases {
        if !names.insert(alias) {
            return Err(invalid("Route ID and aliases must be distinct"));
        }
    }
    let mut ids = BTreeSet::new();
    let mut references = BTreeSet::new();
    for candidate in &route.candidates {
        if !ids.insert(&candidate.id) {
            return Err(invalid("Candidate IDs must be unique"));
        }
        let (kind, reference) = targetReference(&candidate.target);
        if reference.id.is_empty()
            || reference.id.len() > 128
            || reference.revision > crate::Limits::EXACT_INTEGER
        {
            return Err(invalid("Invalid target reference"));
        }
        if !references.insert((kind, &reference.id, reference.revision)) {
            return Err(invalid(
                "Repeated target; express weighting with its weight",
            ));
        }
        match (&route.candidates[0].target, &candidate.target) {
            (GatewayTargetRef::Model(_), GatewayTargetRef::Model(_)) => {}
            (GatewayTargetRef::Capability(left), GatewayTargetRef::Capability(right))
                if left.capability == right.capability => {}
            _ => return Err(invalid("A route must have one model or capability family")),
        }
    }
    Ok(())
}

pub fn targetReference(target: &GatewayTargetRef) -> (&'static str, &VersionRef) {
    match target {
        GatewayTargetRef::Model(target) => ("bindings", &target.reference),
        GatewayTargetRef::Capability(target) => ("capabilityBindings", &target.reference),
        GatewayTargetRef::Instance(target) => ("instances", &target.reference),
    }
}

pub fn validateUsage(usage: &GatewayUsage) -> Result<()> {
    ValidateDocument("GatewayUsage", &json!(usage)).map_err(invalid)?;
    if usage
        .raw
        .as_ref()
        .is_some_and(|raw| json!(raw).to_string().len() > crate::Limits::GATEWAY_RAW_USAGE_BYTES)
    {
        return Err(invalid(format!(
            "Raw provider usage exceeds {}",
            crate::Limits::byteSize(crate::Limits::GATEWAY_RAW_USAGE_BYTES)
        )));
    }
    let mut metrics = BTreeSet::new();
    for quantity in &usage.quantities {
        if !metrics.insert(&quantity.metric) {
            return Err(invalid("Usage metrics must be unique"));
        }
        if (quantity.provenance == GatewayUsageProvenance::Unavailable
            && quantity.quantity.is_some())
            || (matches!(
                quantity.provenance,
                GatewayUsageProvenance::Reported | GatewayUsageProvenance::Estimated
            ) && quantity.quantity.is_none())
        {
            return Err(invalid(
                "Usage provenance disagrees with its available quantity",
            ));
        }
        let mut seen = BTreeSet::from([&quantity.metric]);
        let mut next = quantity.includedIn.as_ref();
        while let Some(parent) = next {
            if !seen.insert(parent) {
                return Err(invalid("Usage inclusion must be acyclic"));
            }
            let parent = usage
                .quantities
                .iter()
                .find(|quantity| &quantity.metric == parent)
                .ok_or_else(|| invalid("Usage inclusion needs its parent metric"))?;
            if parent.unit != quantity.unit {
                return Err(invalid("Included usage must have the same unit"));
            }
            if let (Some(child), Some(total)) = (&quantity.quantity, &parent.quantity)
                && child.parse::<Amount::Amount>()? > total.parse::<Amount::Amount>()?
            {
                return Err(invalid("Included usage cannot exceed its parent"));
            }
            next = parent.includedIn.as_ref();
        }
    }
    Ok(())
}

/// Immutable revisions and conditional writes are shared by local and server Hosts.
/// Implementations must not resolve a missing/disabled explicit route via defaults.
#[async_trait]
pub trait GatewayConfigurationStore: Send + Sync {
    async fn publishGatewayConfiguration(
        &self,
        request: &GatewayPublishRequest,
    ) -> Result<GatewayConfiguration>;
    async fn gatewayConfiguration(
        &self,
        kind: &str,
        reference: &VersionRef,
    ) -> Result<GatewayConfiguration>;
    async fn gatewayConfigurations(
        &self,
        request: &GatewayConfigListRequest,
    ) -> Result<GatewayConfigPage>;
    async fn gatewayRouteNamed(&self, name: &str) -> Result<GatewayRoute>;
    async fn gatewayConsumer(&self, consumer: &str) -> Result<Option<GatewayConsumerBinding>>;
    async fn gatewayInstancePolicy(
        &self,
        instance: &VersionRef,
    ) -> Result<Option<GatewayInstancePolicy>>;
}

#[cfg(test)]
mod AccountingTests;
