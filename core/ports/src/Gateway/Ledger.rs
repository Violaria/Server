//! Internal Host ledger ports. They do not grant public management authority.
use crate::{Result, SamplingKind};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub SelectionId: Option<String>,
    pub Intent: GatewayCallIntent,
    pub Route: Option<GatewayRouteSnapshot>,
    pub FixedTarget: Option<GatewayTargetIdentity>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallRecord {
    pub Spec: CallSpec,
    pub Ordinal: u64,
    /// Frozen from the execution store, never supplied by a model or client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub WorkspaceId: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DispatchAuthority {
    pub Owner: GatewayCallOwner,
    pub Fence: Option<GatewayExecutionFence>,
}

/// Estimates are conservative upper bounds for this attempt, per configured metric.
/// Periods, current limits and actual reservation identities are assigned by storage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuotaEstimate {
    pub Group: VersionRef,
    pub LimitId: String,
    pub Quantity: String,
}

#[derive(Clone, Debug)]
pub enum ExecutionReservation {
    /// An existing auxiliary hold; storage verifies the complete captured parent result.
    Selector {
        Id: String,
        CandidateAttempt: String,
        ResultDigest: String,
    },
    /// Existing journals may reserve before entering a driver. Attach exactly once.
    Account(GatewayExecutionBudgetRef),
    Workflow(GatewayWorkflowBudgetRef),
    /// New Run call sites can reserve the execution and gateway budgets atomically.
    ReserveRun {
        Kind: SamplingKind,
        Tokens: u64,
    },
}
/// The largest quantities one attempt can consume, from which storage bounds
/// its cost at the prices it pins.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostBound {
    /// Effective driver request facts. Background execution is not a batch API.
    pub RequestedTier: Option<String>,
    pub Batch: bool,
    pub InputTokens: u64,
    pub OutputTokens: u64,
    /// Native billable quantities with an exact (metric, unit) price.
    pub Quantities: std::collections::BTreeMap<(String, String), u64>,
    /// Provider tool uses by usage metric, such as `webSearch`.
    pub Requests: std::collections::BTreeMap<String, u64>,
}

#[derive(Clone, Debug)]
pub struct Admission {
    pub Decision: GatewayRouteDecision,
    pub EffectiveRequestDigest: Option<String>,
    /// Estimates of the quota limits on quantities; cost limits are bounded by storage from `bound`.
    pub Estimates: Vec<QuotaEstimate>,
    pub Bound: Option<CostBound>,
    pub Execution: Option<ExecutionReservation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AcceptedResponse {
    pub Settlement: GatewaySettlement,
    pub Payload: Value,
}

/// Hash the canonical dynamic payload, independent of serde feature unification.
pub fn ResponseDigest(Payload: &Value) -> Result<String> {
    crate::StableJson::ToVec(Payload)
        .map(|Bytes| crate::Digest(&Bytes))
        .map_err(super::Invalid)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UsageTotal {
    pub InstanceId: String,
    pub Consumer: String,
    pub Metric: String,
    pub Unit: String,
    pub Currency: Option<String>,
    pub Provenance: String,
    pub IncludedIn: Option<String>,
    pub KnownQuantity: String,
    pub UnknownAttempts: u64,
}

/// Totals for exactly one bounded export page. Metric inclusion, provenance and
/// currency are separate keys; callers must never add an included subset to its total.
pub fn PageTotals(Page: &GatewayUsagePage) -> Result<Vec<UsageTotal>> {
    use super::Amount::Amount;
    use std::collections::BTreeMap;
    let mut Totals = BTreeMap::<String, UsageTotal>::new();
    for Item in &Page.Items {
        let Attempt = &Item.Attempt;
        let mut UnknownKeys = std::collections::BTreeSet::new();
        let mut Add = |Metric: &str,
                       Unit: &str,
                       Currency: Option<&str>,
                       Provenance: &str,
                       Included: Option<&str>,
                       Quantity: Option<&str>|
         -> Result<()> {
            let Key = serde_json::to_string(&(
                Attempt.Decision.Target.Instance.Id.as_str(),
                Attempt.Decision.Consumer.as_str(),
                Metric,
                Unit,
                Currency,
                Provenance,
                Included,
            ))
            .expect("string tuple");
            let Total = Totals.entry(Key.clone()).or_insert_with(|| UsageTotal {
                InstanceId: Attempt.Decision.Target.Instance.Id.clone(),
                Consumer: Attempt.Decision.Consumer.clone(),
                Metric: Metric.into(),
                Unit: Unit.into(),
                Currency: Currency.map(str::to_owned),
                Provenance: Provenance.into(),
                IncludedIn: Included.map(str::to_owned),
                KnownQuantity: "0".into(),
                UnknownAttempts: 0,
            });
            if let Some(Quantity) = Quantity {
                Total.KnownQuantity = Total
                    .KnownQuantity
                    .parse::<Amount>()?
                    .CheckedAdd(Quantity.parse()?)?
                    .to_string();
            }
            if (Quantity.is_none() || Provenance == "Partial") && UnknownKeys.insert(Key) {
                Total.UnknownAttempts += 1;
            }
            Ok(())
        };
        if let Some(Usage) = &Attempt.Usage {
            for Quantity in &Usage.Quantities {
                let Provenance = serde_json::to_value(&Quantity.Provenance).expect("enum");
                Add(
                    &Quantity.Metric,
                    &Quantity.Unit,
                    None,
                    Provenance.as_str().expect("string enum"),
                    Quantity.IncludedIn.as_deref(),
                    Quantity.Quantity.as_deref(),
                )?;
            }
        }
        // A missing usage metric must stay visible when it had a reserved limit.
        let mut Missing = std::collections::BTreeSet::new();
        for Reservation in &Attempt.Reservations {
            if Reservation.Currency.is_none()
                && !Attempt.Usage.as_ref().is_some_and(|Usage| {
                    Usage.Quantities.iter().any(|Quantity| {
                        Quantity.Metric == Reservation.Metric && Quantity.Unit == Reservation.Unit
                    })
                })
                && Missing.insert((&Reservation.Metric, &Reservation.Unit))
            {
                Add(
                    &Reservation.Metric,
                    &Reservation.Unit,
                    None,
                    "Unavailable",
                    None,
                    if matches!(
                        Attempt.State,
                        GatewayAttemptState::Cancelled | GatewayAttemptState::Settled
                    ) && Attempt.DispatchEvidence == GatewayDispatchEvidence::NotSent
                    {
                        Some("0")
                    } else {
                        None
                    },
                )?;
            }
        }
        for Cost in super::SettledCosts(Attempt) {
            Add(
                "Cost",
                "Currency",
                Cost.Currency.as_deref(),
                &Cost.Provenance,
                None,
                Cost.Amount.as_deref(),
            )?;
        }
    }
    Ok(Totals.into_values().collect())
}

#[async_trait]
pub trait GatewayLedger: Send + Sync {
    /// Account identity comes from the accepted call, never from a driver or API body.
    async fn GatewayPrincipalRate(&self, Call: &str) -> Result<Option<(String, GatewayRateLimit)>>;
    async fn CheckpointGatewayInitial(
        &self,
        _Id: &str,
        _Initial: &super::Operations::RemoteInitialResponse,
        _At: u64,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Initial response journaling is unsupported",
        ))
    }
    async fn GatewayInitialResponse(
        &self,
        _Id: &str,
        _Operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn SupportsRemoteStream(&self) -> bool {
        false
    }
    async fn CheckpointGatewayFrame(
        &self,
        _Id: &str,
        _Frame: &super::Operations::RemoteStreamFrame,
        _At: u64,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Native frame journaling is unsupported",
        ))
    }
    async fn GatewayOperationFrames(
        &self,
        _Id: &str,
        _Operation: &ModelOperationResult,
    ) -> Result<Vec<ArmillaryProtocol::NativeStreamEvent>> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Native frame replay is unsupported",
        ))
    }

    /// Cancellation/cost cleanup never reopens execution authority.
    async fn AuthorizeGatewayCleanup(
        &self,
        _AttemptId: &str,
        _AtUnixMs: u64,
    ) -> Result<Option<super::Operations::RemoteOperation>> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Remote cleanup authorization is unsupported",
        ))
    }

    /// Accept executable remote output only under the current journal authority.
    async fn AcceptGatewayOperation(
        &self,
        _Response: &AcceptedResponse,
        _Authority: &DispatchAuthority,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Remote completion acceptance is unsupported",
        ))
    }

    async fn BindGatewayOperationRequest(
        &self,
        _AttemptId: &str,
        _Request: &super::Operations::RemoteModelRequest,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Frozen operation requests are unsupported",
        ))
    }
    async fn GatewayOperationRequest(
        &self,
        _AttemptId: &str,
    ) -> Result<super::Operations::RemoteModelRequest> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Frozen operation requests are unsupported",
        ))
    }

    async fn AuthorizeGatewayOperation(
        &self,
        _AttemptId: &str,
        _Authority: &DispatchAuthority,
    ) -> Result<super::Operations::RemoteOperationAccess> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Remote execution recovery is unsupported",
        ))
    }

    /// Persist terminal evidence and settle known cost without publishing a turn.
    async fn TerminateGatewayOperation(
        &self,
        _AttemptId: &str,
        _Receipt: &super::Operations::RemoteTermination,
        _AtUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Remote terminal receipts are unsupported",
        ))
    }

    async fn CheckpointGatewayOperation(
        &self,
        _AttemptId: &str,
        _Operation: &ModelOperationResult,
        _AtUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "This ledger has no durable remote-operation support",
        ))
    }
    async fn GatewayOperation(
        &self,
        _AttemptId: &str,
    ) -> Result<Option<super::Operations::RemoteOperation>> {
        Ok(None)
    }
    async fn CancelGatewayOperation(
        &self,
        _AttemptId: &str,
        _Reason: &str,
        _AtUnixMs: u64,
    ) -> Result<()> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Remote cleanup is unsupported",
        ))
    }
    async fn ObserveGatewayUsage(&self, AttemptId: &str, Usage: &GatewayUsage) -> Result<()>;
    async fn GatewayHealth(
        &self,
        Instance: &VersionRef,
        AtUnixMs: u64,
    ) -> Result<super::Health::HealthView>;
    async fn FailGatewayAttempt(
        &self,
        AttemptId: &str,
        Failure: &super::Health::FailureRecord,
    ) -> Result<GatewayAttempt>;
    async fn LatestGatewayAttempt(&self, CallId: &str) -> Result<Option<GatewayAttempt>>;
    async fn AcceptGatewayCall(&self, Spec: &CallSpec) -> Result<CallRecord>;
    async fn GatewayCall(&self, CallId: &str) -> Result<CallRecord>;
    async fn GatewayQuotaRequirements(
        &self,
        Decision: &GatewayRouteDecision,
    ) -> Result<Vec<GatewayQuotaGroup>>;
    async fn PrepareGatewayAttempt(&self, Admission: &Admission) -> Result<GatewayAttempt>;
    /// Returns true exactly once. A repeated marker never authorizes another send.
    async fn DispatchGatewayAttempt(&self, AttemptId: &str, AtUnixMs: u64) -> Result<bool>;
    /// Atomic compare-and-cancel: never releases a dispatched attempt's liability.
    async fn CheckpointCapability(&self, AttemptId: &str, RemoteId: &str) -> Result<()>;
    async fn CheckCapabilityRetrieval(&self, AttemptId: &str) -> Result<()>;
    async fn CheckGatewayDispatch(&self, AttemptId: &str) -> Result<()>;
    async fn CancelPreparedGatewayAttempt(
        &self,
        AttemptId: &str,
        Code: &str,
        AtUnixMs: u64,
    ) -> Result<bool>;
    async fn StreamGatewayAttempt(&self, AttemptId: &str, AtUnixMs: u64) -> Result<()>;
    async fn AcceptGatewayResponse(&self, Response: &AcceptedResponse) -> Result<()>;
    async fn GatewayResponse(&self, AttemptId: &str) -> Result<Option<AcceptedResponse>>;
    async fn SettleGatewayAttempt(&self, Settlement: &GatewaySettlement) -> Result<GatewayAttempt>;
    async fn GatewayAttempt(&self, AttemptId: &str) -> Result<GatewayAttempt>;
    async fn GatewayUsage(&self, Query: &GatewayUsageQuery) -> Result<GatewayUsagePage>;
    /// Called only during exclusive Host recovery, never while workers are active.
    async fn RecoverGatewayAttempts(&self, AtUnixMs: u64) -> Result<u64>;
}

/// Stable within the owning operation, including lease takeover and output replay.
pub fn CapabilityCallId(Owner: &GatewayCallOwner, Operation: &str) -> String {
    format!(
        "capability:{}",
        crate::StableJson::Digest(&(Owner, Operation))
    )
}

/// Adapter-proven upper bound, not reported usage or an inferred price estimate.
#[derive(Clone, Debug)]
pub struct QuotaBound {
    pub Metric: String,
    pub Unit: String,
    pub Currency: Option<String>,
    pub Quantity: String,
}

pub fn QuotaEstimates(
    Groups: &[GatewayQuotaGroup],
    Bounds: &[QuotaBound],
) -> Result<Vec<QuotaEstimate>> {
    use super::{Amount::Amount, Invalid};
    let mut Known = std::collections::BTreeMap::new();
    if Bounds.len() > 64 {
        return Err(Invalid("Too many adapter quota bounds"));
    }
    for Bound in Bounds {
        let Amount = Bound.Quantity.parse::<Amount>()?;
        if Known
            .insert((&Bound.Metric, &Bound.Unit, &Bound.Currency), Amount)
            .is_some()
        {
            return Err(Invalid("Duplicate adapter quota bound"));
        }
    }
    let mut Result = vec![];
    for Group in Groups {
        for Limit in &Group.Limits {
            if super::CostQuotas::IsCostLimit(Limit) {
                continue;
            }
            let Quantity = Known
                .get(&(&Limit.Metric, &Limit.Unit, &Limit.Currency))
                .ok_or_else(|| {
                    crate::Fault::New(
                        "Gateway.QuotaEstimateUnavailable",
                        "Native adapter has no conservative bound for a required quota metric",
                    )
                    .Param("Metric", Limit.Metric.clone())
                    .Param("Unit", Limit.Unit.clone())
                })?;
            Result.push(QuotaEstimate {
                Group: VersionRef {
                    Id: Group.Id.clone(),
                    Revision: Group.Revision,
                },
                LimitId: Limit.Id.clone(),
                Quantity: Quantity.to_string(),
            });
        }
    }
    Ok(Result)
}
