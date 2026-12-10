//! Internal Host ledger ports. They do not grant public management authority.
use crate::{Result, SamplingKind};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selectionId: Option<String>,
    pub intent: GatewayCallIntent,
    pub route: Option<GatewayRouteSnapshot>,
    pub fixedTarget: Option<GatewayTargetIdentity>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallRecord {
    pub spec: CallSpec,
    pub ordinal: u64,
    /// Frozen from the execution store, never supplied by a model or client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspaceId: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DispatchAuthority {
    pub owner: GatewayCallOwner,
    pub fence: Option<GatewayExecutionFence>,
}

/// Estimates are conservative upper bounds for this attempt, per configured metric.
/// Periods, current limits and actual reservation identities are assigned by storage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaEstimate {
    pub group: VersionRef,
    pub limitId: String,
    pub quantity: String,
}

#[derive(Clone, Debug)]
pub enum ExecutionReservation {
    /// An existing auxiliary hold; storage verifies the complete captured parent result.
    Selector {
        id: String,
        candidateAttempt: String,
        resultDigest: String,
    },
    /// Existing journals may reserve before entering a driver. Attach exactly once.
    Account(GatewayExecutionBudgetRef),
    Workflow(GatewayWorkflowBudgetRef),
    /// New Run call sites can reserve the execution and gateway budgets atomically.
    ReserveRun {
        kind: SamplingKind,
        tokens: u64,
    },
}
/// The largest quantities one attempt can consume, from which storage bounds
/// its cost at the prices it pins.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostBound {
    pub inputTokens: u64,
    pub outputTokens: u64,
    /// Native billable quantities with an exact (metric, unit) price.
    pub quantities: std::collections::BTreeMap<(String, String), u64>,
    /// Provider tool uses by usage metric, such as `webSearch`.
    pub requests: std::collections::BTreeMap<String, u64>,
}

#[derive(Clone, Debug)]
pub struct Admission {
    pub decision: GatewayRouteDecision,
    pub effectiveRequestDigest: Option<String>,
    /// Estimates of the quota limits on quantities; cost limits are bounded by storage from `bound`.
    pub estimates: Vec<QuotaEstimate>,
    pub bound: Option<CostBound>,
    pub execution: Option<ExecutionReservation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AcceptedResponse {
    pub settlement: GatewaySettlement,
    pub payload: Value,
}

/// Hash the canonical dynamic payload, independent of serde feature unification.
pub fn responseDigest(payload: &Value) -> Result<String> {
    crate::StableJson::toVec(payload)
        .map(|bytes| crate::digest(&bytes))
        .map_err(super::invalid)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UsageTotal {
    pub instanceId: String,
    pub consumer: String,
    pub metric: String,
    pub unit: String,
    pub currency: Option<String>,
    pub provenance: String,
    pub includedIn: Option<String>,
    pub knownQuantity: String,
    pub unknownAttempts: u64,
}

/// Totals for exactly one bounded export page. Metric inclusion, provenance and
/// currency are separate keys; callers must never add an included subset to its total.
pub fn pageTotals(page: &GatewayUsagePage) -> Result<Vec<UsageTotal>> {
    use super::Amount::Amount;
    use std::collections::BTreeMap;
    let mut totals = BTreeMap::<String, UsageTotal>::new();
    for item in &page.items {
        let attempt = &item.attempt;
        let mut unknownKeys = std::collections::BTreeSet::new();
        let mut add = |metric: &str,
                       unit: &str,
                       currency: Option<&str>,
                       provenance: &str,
                       included: Option<&str>,
                       quantity: Option<&str>|
         -> Result<()> {
            let key = serde_json::to_string(&(
                attempt.decision.target.instance.id.as_str(),
                attempt.decision.consumer.as_str(),
                metric,
                unit,
                currency,
                provenance,
                included,
            ))
            .expect("string tuple");
            let total = totals.entry(key.clone()).or_insert_with(|| UsageTotal {
                instanceId: attempt.decision.target.instance.id.clone(),
                consumer: attempt.decision.consumer.clone(),
                metric: metric.into(),
                unit: unit.into(),
                currency: currency.map(str::to_owned),
                provenance: provenance.into(),
                includedIn: included.map(str::to_owned),
                knownQuantity: "0".into(),
                unknownAttempts: 0,
            });
            if let Some(quantity) = quantity {
                total.knownQuantity = total
                    .knownQuantity
                    .parse::<Amount>()?
                    .checkedAdd(quantity.parse()?)?
                    .to_string();
            }
            if (quantity.is_none() || provenance == "partial") && unknownKeys.insert(key) {
                total.unknownAttempts += 1;
            }
            Ok(())
        };
        if let Some(usage) = &attempt.usage {
            for quantity in &usage.quantities {
                let provenance = serde_json::to_value(&quantity.provenance).expect("enum");
                add(
                    &quantity.metric,
                    &quantity.unit,
                    None,
                    provenance.as_str().expect("string enum"),
                    quantity.includedIn.as_deref(),
                    quantity.quantity.as_deref(),
                )?;
            }
        }
        // A missing usage metric must stay visible when it had a reserved limit.
        let mut missing = std::collections::BTreeSet::new();
        for reservation in &attempt.reservations {
            if reservation.currency.is_none()
                && !attempt.usage.as_ref().is_some_and(|usage| {
                    usage.quantities.iter().any(|quantity| {
                        quantity.metric == reservation.metric && quantity.unit == reservation.unit
                    })
                })
                && missing.insert((&reservation.metric, &reservation.unit))
            {
                add(
                    &reservation.metric,
                    &reservation.unit,
                    None,
                    "unavailable",
                    None,
                    if matches!(
                        attempt.state,
                        GatewayAttemptState::Cancelled | GatewayAttemptState::Settled
                    ) && attempt.dispatchEvidence == GatewayDispatchEvidence::NotSent
                    {
                        Some("0")
                    } else {
                        None
                    },
                )?;
            }
        }
        for cost in super::settledCosts(attempt) {
            add(
                "cost",
                "currency",
                cost.currency.as_deref(),
                &cost.provenance,
                None,
                cost.amount.as_deref(),
            )?;
        }
    }
    Ok(totals.into_values().collect())
}

#[async_trait]
pub trait GatewayLedger: Send + Sync {
    async fn checkpointGatewayInitial(
        &self,
        _id: &str,
        _initial: &super::Operations::RemoteInitialResponse,
        _at: u64,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Initial response journaling is unsupported",
        ))
    }
    async fn gatewayInitialResponse(
        &self,
        _id: &str,
        _operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn supportsRemoteStream(&self) -> bool {
        false
    }
    async fn checkpointGatewayFrame(
        &self,
        _id: &str,
        _frame: &super::Operations::RemoteStreamFrame,
        _at: u64,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Native frame journaling is unsupported",
        ))
    }
    async fn gatewayOperationFrames(
        &self,
        _id: &str,
        _operation: &ModelOperationResult,
    ) -> Result<Vec<ArmillaryProtocol::NativeStreamEvent>> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Native frame replay is unsupported",
        ))
    }

    /// Cancellation/cost cleanup never reopens execution authority.
    async fn authorizeGatewayCleanup(
        &self,
        _attemptId: &str,
        _atUnixMs: u64,
    ) -> Result<Option<super::Operations::RemoteOperation>> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Remote cleanup authorization is unsupported",
        ))
    }

    /// Accept executable remote output only under the current journal authority.
    async fn acceptGatewayOperation(
        &self,
        _response: &AcceptedResponse,
        _authority: &DispatchAuthority,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Remote completion acceptance is unsupported",
        ))
    }

    async fn bindGatewayOperationRequest(
        &self,
        _attemptId: &str,
        _request: &super::Operations::RemoteModelRequest,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Frozen operation requests are unsupported",
        ))
    }
    async fn gatewayOperationRequest(
        &self,
        _attemptId: &str,
    ) -> Result<super::Operations::RemoteModelRequest> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Frozen operation requests are unsupported",
        ))
    }

    async fn authorizeGatewayOperation(
        &self,
        _attemptId: &str,
        _authority: &DispatchAuthority,
    ) -> Result<super::Operations::RemoteOperationAccess> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Remote execution recovery is unsupported",
        ))
    }

    /// Persist terminal evidence and settle known cost without publishing a turn.
    async fn terminateGatewayOperation(
        &self,
        _attemptId: &str,
        _receipt: &super::Operations::RemoteTermination,
        _atUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Remote terminal receipts are unsupported",
        ))
    }

    async fn checkpointGatewayOperation(
        &self,
        _attemptId: &str,
        _operation: &ModelOperationResult,
        _atUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "This ledger has no durable remote-operation support",
        ))
    }
    async fn gatewayOperation(
        &self,
        _attemptId: &str,
    ) -> Result<Option<super::Operations::RemoteOperation>> {
        Ok(None)
    }
    async fn cancelGatewayOperation(
        &self,
        _attemptId: &str,
        _reason: &str,
        _atUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Remote cleanup is unsupported",
        ))
    }
    async fn observeGatewayUsage(&self, attemptId: &str, usage: &GatewayUsage) -> Result<()>;
    async fn gatewayHealth(
        &self,
        instance: &VersionRef,
        atUnixMs: u64,
    ) -> Result<super::Health::HealthView>;
    async fn failGatewayAttempt(
        &self,
        attemptId: &str,
        failure: &super::Health::FailureRecord,
    ) -> Result<GatewayAttempt>;
    async fn latestGatewayAttempt(&self, callId: &str) -> Result<Option<GatewayAttempt>>;
    async fn acceptGatewayCall(&self, spec: &CallSpec) -> Result<CallRecord>;
    async fn gatewayCall(&self, callId: &str) -> Result<CallRecord>;
    async fn gatewayQuotaRequirements(
        &self,
        decision: &GatewayRouteDecision,
    ) -> Result<Vec<GatewayQuotaGroup>>;
    async fn prepareGatewayAttempt(&self, admission: &Admission) -> Result<GatewayAttempt>;
    /// Returns true exactly once. A repeated marker never authorizes another send.
    async fn dispatchGatewayAttempt(&self, attemptId: &str, atUnixMs: u64) -> Result<bool>;
    /// Atomic compare-and-cancel: never releases a dispatched attempt's liability.
    async fn checkpointCapability(&self, attemptId: &str, remoteId: &str) -> Result<()>;
    async fn checkCapabilityRetrieval(&self, attemptId: &str) -> Result<()>;
    async fn checkGatewayDispatch(&self, attemptId: &str) -> Result<()>;
    async fn cancelPreparedGatewayAttempt(
        &self,
        attemptId: &str,
        code: &str,
        atUnixMs: u64,
    ) -> Result<bool>;
    async fn streamGatewayAttempt(&self, attemptId: &str, atUnixMs: u64) -> Result<()>;
    async fn acceptGatewayResponse(&self, response: &AcceptedResponse) -> Result<()>;
    async fn gatewayResponse(&self, attemptId: &str) -> Result<Option<AcceptedResponse>>;
    async fn settleGatewayAttempt(&self, settlement: &GatewaySettlement) -> Result<GatewayAttempt>;
    async fn gatewayAttempt(&self, attemptId: &str) -> Result<GatewayAttempt>;
    async fn gatewayUsage(&self, query: &GatewayUsageQuery) -> Result<GatewayUsagePage>;
    /// Called only during exclusive Host recovery, never while workers are active.
    async fn recoverGatewayAttempts(&self, atUnixMs: u64) -> Result<u64>;
}

/// Stable within the owning operation, including lease takeover and output replay.
pub fn capabilityCallId(owner: &GatewayCallOwner, operation: &str) -> String {
    format!(
        "capability:{}",
        crate::StableJson::digest(&(owner, operation))
    )
}

/// Adapter-proven upper bound, not reported usage or an inferred price estimate.
#[derive(Clone, Debug)]
pub struct QuotaBound {
    pub metric: String,
    pub unit: String,
    pub currency: Option<String>,
    pub quantity: String,
}

pub fn quotaEstimates(
    groups: &[GatewayQuotaGroup],
    bounds: &[QuotaBound],
) -> Result<Vec<QuotaEstimate>> {
    use super::{Amount::Amount, invalid};
    let mut known = std::collections::BTreeMap::new();
    if bounds.len() > 64 {
        return Err(invalid("Too many adapter quota bounds"));
    }
    for bound in bounds {
        let amount = bound.quantity.parse::<Amount>()?;
        if known
            .insert((&bound.metric, &bound.unit, &bound.currency), amount)
            .is_some()
        {
            return Err(invalid("Duplicate adapter quota bound"));
        }
    }
    let mut result = vec![];
    for group in groups {
        for limit in &group.limits {
            if super::CostQuotas::isCostLimit(limit) {
                continue;
            }
            let quantity = known
                .get(&(&limit.metric, &limit.unit, &limit.currency))
                .ok_or_else(|| {
                    crate::Fault::new(
                        "gateway.quotaEstimateUnavailable",
                        "Native adapter has no conservative bound for a required quota metric",
                    )
                    .param("metric", limit.metric.clone())
                    .param("unit", limit.unit.clone())
                })?;
            result.push(QuotaEstimate {
                group: VersionRef {
                    id: group.id.clone(),
                    revision: group.revision,
                },
                limitId: limit.id.clone(),
                quantity: quantity.to_string(),
            });
        }
    }
    Ok(result)
}
