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
pub mod PriceBook;

pub fn AbsoluteRate(Price: &GatewayPrice) -> Result<Amount::Amount> {
    Price
        .PricePerUnit
        .as_deref()
        .ok_or_else(|| Invalid("Unresolved price multiplier"))?
        .parse()
}
pub mod Selection;
pub mod Snapshot;

pub fn Invalid(Message: impl std::fmt::Display) -> Fault {
    Fault::New("Gateway.Invalid", Message.to_string())
}

/// Decimal places a price rounds its amounts to when it states no precision.
pub const DefaultPricePrecision: u64 = 18;
/// Precision of a price: the stated one, else the default.
pub fn PricePrecision(Price: &GatewayPrice) -> u64 {
    match Price.Precision {
        Some(Explicit) => Explicit,
        // An omitted override keeps the accounting policy.
        None => DefaultPricePrecision,
    }
}
/// A price that lists no excluded metrics charges every quantity of its metric.
pub fn ExcludedMetrics(Price: &GatewayPrice) -> &[String] {
    Price.ExcludeMetrics.as_ref().map_or(&[][..], Vec::as_slice)
}
/// Wait before a retry when the route policy states no backoff.
pub const DefaultRetryBackoffMs: u64 = 500;
/// Backoff of a retry policy: the stated one, else the default.
pub fn RetryBackoffMs(Policy: &GatewayRetryPolicy) -> u64 {
    match Policy.BackoffMs {
        Some(Explicit) => Explicit,
        // An omitted override keeps the accounting policy.
        None => DefaultRetryBackoffMs,
    }
}
/// An attempt carries costs from its settlement on; before that it has none.
pub fn SettledCosts(Attempt: &GatewayAttempt) -> &[GatewayCost] {
    Attempt.Costs.as_ref().map_or(&[][..], Vec::as_slice)
}
/// Earliest moment an attempt may settle: its dispatch, or its creation when
/// it was never sent.
pub fn EarliestSettlement(Attempt: &GatewayAttempt) -> u64 {
    match Attempt.DispatchedAtUnixMs {
        Some(Explicit) => Explicit,
        // Before dispatch the only timestamp is creation.
        None => Attempt.CreatedAtUnixMs,
    }
}

pub fn ConfigurationIdentity(Config: &GatewayConfiguration) -> (&'static str, &str, u64) {
    match Config {
        GatewayConfiguration::Routes(Config) => {
            (Kinds::Routes, &Config.Value.Id, Config.Value.Revision)
        }
        GatewayConfiguration::Policies(Config) => {
            (Kinds::Policies, &Config.Value.Id, Config.Value.Revision)
        }
        GatewayConfiguration::Consumers(Config) => {
            (Kinds::Consumers, &Config.Value.Id, Config.Value.Revision)
        }
        GatewayConfiguration::Quotas(Config) => {
            (Kinds::Quotas, &Config.Value.Id, Config.Value.Revision)
        }
        GatewayConfiguration::InstancePolicies(Config) => (
            Kinds::InstancePolicies,
            &Config.Value.Id,
            Config.Value.Revision,
        ),
        GatewayConfiguration::Prices(Config) => {
            (Kinds::Prices, &Config.Value.Id, Config.Value.Revision)
        }
    }
}

pub fn ValidateConfiguration(Config: &GatewayConfiguration) -> Result<()> {
    ValidateDocument("GatewayConfiguration", &json!(Config)).map_err(Invalid)?;
    match Config {
        GatewayConfiguration::Routes(Config) => ValidateRoute(&Config.Value)?,
        GatewayConfiguration::Quotas(Config) => {
            let mut Ids = BTreeSet::new();
            let mut Metrics = BTreeSet::new();
            for Limit in &Config.Value.Limits {
                if !Ids.insert(&Limit.Id)
                    || !Metrics.insert((&Limit.Metric, &Limit.Unit, &Limit.Currency))
                {
                    return Err(Invalid(
                        "Quota limits must have unique IDs and metric/unit/currency",
                    ));
                }
                Limit.TimeZone.parse::<chrono_tz::Tz>().map_err(Invalid)?;
                if let Some(Rates) = &Limit.ExchangeRates {
                    let Some(Currency) = &Limit.Currency else {
                        return Err(Invalid("Exchange rates require a currency limit"));
                    };
                    let mut From = BTreeSet::new();
                    for Rate in Rates {
                        if &Rate.From == Currency || !From.insert(&Rate.From) {
                            return Err(Invalid(
                                "Exchange rates must name distinct other currencies",
                            ));
                        }
                        if Rate.Rate.parse::<Amount::Amount>()? == Amount::Amount::Zero {
                            return Err(Invalid("Exchange rates must be positive"));
                        }
                    }
                }
            }
        }
        GatewayConfiguration::Prices(Config) => {
            if Config
                .Value
                .EffectiveUntilUnixMs
                .is_some_and(|End| End <= Config.Value.EffectiveFromUnixMs)
            {
                return Err(Invalid("Price interval must be increasing"));
            }
            let mut Excluded = BTreeSet::new();
            for Metric in ExcludedMetrics(&Config.Value) {
                if Metric == &Config.Value.Metric || !Excluded.insert(Metric) {
                    return Err(Invalid(
                        "Price exclusions must be unique and exclude child metrics only",
                    ));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub fn ValidateRoute(Route: &GatewayRoute) -> Result<()> {
    ValidateDocument("GatewayRoute", &json!(Route)).map_err(Invalid)?;
    let mut Names = BTreeSet::from([&Route.Id]);
    for Alias in &Route.Aliases {
        if !Names.insert(Alias) {
            return Err(Invalid("Route ID and aliases must be distinct"));
        }
    }
    let mut Ids = BTreeSet::new();
    let mut References = BTreeSet::new();
    for Candidate in &Route.Candidates {
        if !Ids.insert(&Candidate.Id) {
            return Err(Invalid("Candidate IDs must be unique"));
        }
        let (Kind, Reference) = TargetReference(&Candidate.Target);
        if Reference.Id.is_empty() || Reference.Id.len() > 128 {
            return Err(Invalid("Invalid target reference"));
        }
        if !References.insert((Kind, &Reference.Id)) {
            return Err(Invalid(
                "Repeated target; express weighting with its weight",
            ));
        }
        match (&Route.Candidates[0].Target, &Candidate.Target) {
            (GatewayTargetRef::Model(_), GatewayTargetRef::Model(_)) => {}
            (GatewayTargetRef::Capability(Left), GatewayTargetRef::Capability(Right))
                if Left.Capability == Right.Capability => {}
            _ => return Err(Invalid("A route must have one model or capability family")),
        }
    }
    Ok(())
}

/// The kind and ID of the configuration a route candidate targets.
pub fn TargetReference(Target: &GatewayTargetRef) -> (&'static str, &ConfigRef) {
    match Target {
        GatewayTargetRef::Model(Target) => ("Bindings", &Target.Reference),
        GatewayTargetRef::Capability(Target) => ("CapabilityBindings", &Target.Reference),
        GatewayTargetRef::Instance(Target) => ("Instances", &Target.Reference),
    }
}

/// The kind and exact revision of the configuration an attempt targeted.
pub fn TargetVersion(Target: &GatewayTargetVersion) -> (&'static str, &VersionRef) {
    match Target {
        GatewayTargetVersion::Model(Target) => ("Bindings", &Target.Reference),
        GatewayTargetVersion::Capability(Target) => ("CapabilityBindings", &Target.Reference),
        GatewayTargetVersion::Instance(Target) => ("Instances", &Target.Reference),
    }
}

/// Whether the route candidate `Candidate` names the frozen target `Frozen`:
/// the same kind, configuration ID and, for a capability, capability ID.
pub fn TargetNames(Candidate: &GatewayTargetRef, Frozen: &GatewayTargetVersion) -> bool {
    match (Candidate, Frozen) {
        (GatewayTargetRef::Model(Left), GatewayTargetVersion::Model(Right)) => {
            Left.Reference.Id == Right.Reference.Id
        }
        (GatewayTargetRef::Capability(Left), GatewayTargetVersion::Capability(Right)) => {
            Left.Reference.Id == Right.Reference.Id && Left.Capability.Id == Right.Capability.Id
        }
        (GatewayTargetRef::Instance(Left), GatewayTargetVersion::Instance(Right)) => {
            Left.Reference.Id == Right.Reference.Id
        }
        _ => false,
    }
}

pub fn ValidateUsage(Usage: &GatewayUsage) -> Result<()> {
    ValidateDocument("GatewayUsage", &json!(Usage)).map_err(Invalid)?;
    if Usage
        .Raw
        .as_ref()
        .is_some_and(|Raw| json!(Raw).to_string().len() > crate::Limits::GatewayRawUsageBytes)
    {
        return Err(Invalid(format!(
            "Raw provider usage exceeds {}",
            crate::Limits::ByteSize(crate::Limits::GatewayRawUsageBytes)
        )));
    }
    let mut Metrics = BTreeSet::new();
    for Quantity in &Usage.Quantities {
        if !Metrics.insert(&Quantity.Metric) {
            return Err(Invalid("Usage metrics must be unique"));
        }
        if (Quantity.Provenance == GatewayUsageProvenance::Unavailable
            && Quantity.Quantity.is_some())
            || (matches!(
                Quantity.Provenance,
                GatewayUsageProvenance::Reported | GatewayUsageProvenance::Estimated
            ) && Quantity.Quantity.is_none())
        {
            return Err(Invalid(
                "Usage provenance disagrees with its available quantity",
            ));
        }
        let mut Seen = BTreeSet::from([&Quantity.Metric]);
        let mut Next = Quantity.IncludedIn.as_ref();
        while let Some(Parent) = Next {
            if !Seen.insert(Parent) {
                return Err(Invalid("Usage inclusion must be acyclic"));
            }
            let Parent = Usage
                .Quantities
                .iter()
                .find(|Quantity| &Quantity.Metric == Parent)
                .ok_or_else(|| Invalid("Usage inclusion needs its parent metric"))?;
            if Parent.Unit != Quantity.Unit {
                return Err(Invalid("Included usage must have the same unit"));
            }
            if let (Some(Child), Some(Total)) = (&Quantity.Quantity, &Parent.Quantity)
                && Child.parse::<Amount::Amount>()? > Total.parse::<Amount::Amount>()?
            {
                return Err(Invalid("Included usage cannot exceed its parent"));
            }
            Next = Parent.IncludedIn.as_ref();
        }
    }
    Ok(())
}

/// Immutable revisions and conditional writes are shared by local and server Hosts.
/// Implementations must not resolve a missing/disabled explicit route via defaults.
#[async_trait]
pub trait GatewayConfigurationStore: Send + Sync {
    async fn PublishGatewayConfiguration(
        &self,
        Request: &GatewayPublishRequest,
    ) -> Result<GatewayConfiguration>;
    /// The exact revision `Reference` of a gateway configuration of `Kind`.
    async fn GatewayConfiguration(
        &self,
        Kind: &str,
        Reference: &VersionRef,
    ) -> Result<GatewayConfiguration>;
    /// The revision a configuration reference resolves to: the one the
    /// current Session resolution uses, or else the newest.
    async fn ResolvedGatewayConfiguration(
        &self,
        Kind: &str,
        Reference: &ConfigRef,
    ) -> Result<GatewayConfiguration>;
    async fn GatewayConfigurations(
        &self,
        Request: &GatewayConfigListRequest,
    ) -> Result<GatewayConfigPage>;
    async fn GatewayRouteNamed(&self, Name: &str) -> Result<GatewayRoute>;
    async fn GatewayConsumer(&self, Consumer: &str) -> Result<Option<GatewayConsumerBinding>>;
    /// The current policy of the instance `Instance`, which follows its instance by ID.
    async fn GatewayInstancePolicy(&self, Instance: &str) -> Result<Option<GatewayInstancePolicy>>;
}

#[cfg(test)]
mod AccountingTests;
