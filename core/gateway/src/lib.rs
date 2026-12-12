//! Model Gateway Core’s pure routing layer. Host dispatch and durable accounting are separate.
//!
//! Resolution ordering and named refusals are ported from Nanako's Astra:
//! Astra Server 6c82522c45011c1e817093811c3298722a3a8fe7,
//! AstraServerCore/Core/Llm/LlmGateway.cpp, resolveIn/resolveRoute/admissible.
//! Rust owns snapshots; no C++ pointer-retention pool or in-memory billing queue.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::Gateway::Ledger::{
    Admission, CallSpec, ExecutionReservation, GatewayLedger, QuotaEstimate,
};
use ArmillaryServerPorts::Gateway::Snapshot::{InstancePolicy, Version};
pub use ArmillaryServerPorts::Gateway::Snapshot::{TargetId, TargetIdentity, ValidateSnapshot};
use ArmillaryServerPorts::{
    Fault,
    Gateway::{GatewayConfigurationStore, Invalid, Kinds, ValidateRoute},
    Result,
};
use serde_json::json;
use std::collections::BTreeMap;
pub mod Dispatch;
pub mod RouteAdmission;

pub struct RoutedAdmission<'a> {
    pub AttemptId: &'a str,
    pub Candidates: &'a [CandidateAdmission],
    pub Estimates: Vec<QuotaEstimate>,
    /// The call's largest consumption, from which cost limits are reserved.
    pub Bound: Option<ArmillaryServerPorts::Gateway::Ledger::CostBound>,
    pub Execution: Option<ExecutionReservation>,
    pub NowUnixMs: u64,
    /// Adapter-rendered digests keyed by candidate ID. Selection happens only
    /// after accepting the durable call ordinal, so no single hash is known yet.
    /// Empty is allowed for ledger-only callers; it never authorizes dispatch.
    pub EffectiveRequestDigests: BTreeMap<String, String>,
}

/// Accept the frozen call before selecting. A replay uses the durable decision and
/// verifies the same admission request; it never rotates to another backend.
pub async fn PrepareRoutedCall(
    Ledger: &dyn GatewayLedger,
    Spec: &CallSpec,
    Request: RoutedAdmission<'_>,
) -> Result<GatewayAttempt> {
    PrepareSelected(Ledger, Spec, Request, None).await
}

/// A new physical attempt is always explicit. The target must pass the same
/// current native/capacity checks, and storage atomically proves retry eligibility.
pub async fn PrepareRoutedRetry(
    Ledger: &dyn GatewayLedger,
    Spec: &CallSpec,
    Request: RoutedAdmission<'_>,
    CandidateId: &str,
) -> Result<GatewayAttempt> {
    PrepareSelected(Ledger, Spec, Request, Some(CandidateId)).await
}
async fn PrepareSelected(
    Ledger: &dyn GatewayLedger,
    Spec: &CallSpec,
    Request: RoutedAdmission<'_>,
    RetryTarget: Option<&str>,
) -> Result<GatewayAttempt> {
    let Call = Ledger.AcceptGatewayCall(Spec).await?;
    let Decision = match Ledger.GatewayAttempt(Request.AttemptId).await {
        Ok(Saved) => Saved.Decision,
        Err(Error) if Error.Code == "Gateway.AttemptMissing" => {
            let Snapshot = Call
                .Spec
                .Route
                .as_ref()
                .ok_or_else(|| Invalid("Routed admission requires a frozen route"))?;
            let Prior = Ledger
                .LatestGatewayAttempt(&Call.Spec.Intent.CallId)
                .await?;
            if Prior.is_some() != RetryTarget.is_some() {
                return Err(Fault::New(
                    "Gateway.RetryNotAdmitted",
                    "New attempts require the explicit retry entry point",
                ));
            }
            let mut Candidates = Request
                .Candidates
                .iter()
                .map(|Candidate| CandidateAdmission {
                    Id: Candidate.Id.clone(),
                    Rejection: Candidate.Rejection.clone(),
                })
                .collect::<Vec<_>>();
            for Candidate in &mut Candidates {
                if Candidate.Rejection.is_some() {
                    continue;
                }
                let Target = Snapshot
                    .Targets
                    .iter()
                    .find(|Target| TargetId(Target) == Candidate.Id)
                    .ok_or_else(|| Invalid("Unknown admission candidate"))?;
                let Health = Ledger
                    .GatewayHealth(&TargetIdentity(Target).Instance, Request.NowUnixMs)
                    .await?;
                if Health
                    .CooldownUntilMs
                    .is_some_and(|Until| Until > Request.NowUnixMs)
                {
                    Candidate.Rejection = Some(GatewayRejection::Cooldown);
                } else if Call.Spec.Intent.Purpose != GatewayPurpose::Probe
                    && Health.CircuitEnabled
                    && (Health.State.Trial.is_some()
                        || Health
                            .State
                            .OpenUntilMs
                            .is_some_and(|Until| Until > Request.NowUnixMs))
                {
                    Candidate.Rejection = Some(GatewayRejection::Circuit);
                }
            }
            let mut Decision = SelectTarget(
                Snapshot,
                &Candidates,
                DecisionContext {
                    CallId: &Call.Spec.Intent.CallId,
                    AttemptId: Request.AttemptId,
                    Consumer: &Call.Spec.Intent.Consumer,
                    Ordinal: Call.Ordinal,
                    NowUnixMs: Request.NowUnixMs,
                },
            )?;
            if let Some(Id) = RetryTarget {
                if !Decision
                    .Candidates
                    .iter()
                    .any(|Candidate| Candidate.CandidateId == Id && Candidate.Reason.is_none())
                {
                    return Err(Fault::New(
                        "Gateway.RetryTargetRejected",
                        "Explicit retry target is not admissible",
                    )
                    .Param("Candidates", json!(Decision.Candidates)));
                }
                let Target = Snapshot
                    .Targets
                    .iter()
                    .find(|Target| TargetId(Target) == Id)
                    .expect("validated candidate");
                Decision.Target = TargetIdentity(Target);
                let Policy = InstancePolicy(Target);
                Decision.InstancePolicy = Some(Version(&Policy.Id, Policy.Revision));
                for Candidate in &mut Decision.Candidates {
                    if Candidate.Reason.is_none() {
                        Candidate.State = if Candidate.CandidateId == Id {
                            GatewayCandidateState::Selected
                        } else {
                            GatewayCandidateState::Eligible
                        };
                    }
                }
            }
            Decision
        }
        Err(Error) => return Err(Error),
    };
    if Decision.CallId != Call.Spec.Intent.CallId {
        return Err(Invalid("Attempt belongs to another call"));
    }
    let EffectiveRequestDigest = if Request.EffectiveRequestDigests.is_empty() {
        None
    } else {
        let Selected = Decision
            .Candidates
            .iter()
            .find(|Candidate| Candidate.State == GatewayCandidateState::Selected)
            .ok_or_else(|| Invalid("Decision has no selected candidate"))?;
        Some(
            Request
                .EffectiveRequestDigests
                .get(&Selected.CandidateId)
                .ok_or_else(|| Invalid("Selected candidate has no compiled native request"))?
                .clone(),
        )
    };
    Ledger
        .PrepareGatewayAttempt(&Admission {
            Decision,
            EffectiveRequestDigest,
            Estimates: Request.Estimates,
            Bound: Request.Bound,
            Execution: Request.Execution,
        })
        .await
}

pub enum RouteSelector<'a> {
    Name(&'a str),
    /// An exact route revision.
    Revision(&'a VersionRef),
    /// A route a configuration names by ID, at the revision the current
    /// resolution uses.
    Reference(&'a ConfigRef),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResolutionSource {
    Explicit,
    Consumer,
    Default,
}

#[derive(Debug)]
pub struct ResolvedRoute {
    pub Route: GatewayRoute,
    pub Source: ResolutionSource,
}

async fn Versioned(
    Store: &dyn GatewayConfigurationStore,
    Id: &str,
    Exact: Option<&VersionRef>,
) -> Result<GatewayRoute> {
    // Current disablement overrides an old consumer revision; it never redirects it.
    let Latest = Store.GatewayRouteNamed(Id).await?;
    if !Latest.Enabled {
        return Err(Fault::New(
            "Gateway.RouteDisabled",
            "Route is currently disabled",
        ));
    }
    let Configuration = match Exact {
        Some(Reference) => Store.GatewayConfiguration(Kinds::Routes, Reference).await?,
        None => {
            Store
                .ResolvedGatewayConfiguration(Kinds::Routes, &ConfigRef { Id: Id.into() })
                .await?
        }
    };
    match Configuration {
        GatewayConfiguration::Routes(Config) => Ok(Config.Value),
        _ => Err(Invalid("Expected route configuration")),
    }
}

/// Astra's explicit -> consumer -> configured default order; errors never fall through.
pub async fn ResolveRoute(
    Store: &dyn GatewayConfigurationStore,
    Explicit: Option<RouteSelector<'_>>,
    Consumer: &str,
    Default: Option<&VersionRef>,
) -> Result<ResolvedRoute> {
    let (Route, Source) = if let Some(Explicit) = Explicit {
        let Route = match Explicit {
            RouteSelector::Name(Name) => Store.GatewayRouteNamed(Name).await?,
            RouteSelector::Revision(Reference) => {
                Versioned(Store, &Reference.Id, Some(Reference)).await?
            }
            RouteSelector::Reference(Reference) => Versioned(Store, &Reference.Id, None).await?,
        };
        (Route, ResolutionSource::Explicit)
    } else if let Some(Binding) = Store.GatewayConsumer(Consumer).await? {
        if !Binding.Enabled {
            return Err(Fault::New(
                "Gateway.ConsumerDisabled",
                "Consumer binding is disabled",
            ));
        }
        (
            Versioned(Store, &Binding.Route.Id, None).await?,
            ResolutionSource::Consumer,
        )
    } else if let Some(Default) = Default {
        (
            Versioned(Store, &Default.Id, Some(Default)).await?,
            ResolutionSource::Default,
        )
    } else {
        return Err(Fault::New(
            "Gateway.RouteUnknown",
            "No explicit, consumer or default route is configured",
        ));
    };
    ValidateRoute(&Route)?;
    if !Route.Enabled {
        return Err(Fault::New(
            "Gateway.RouteDisabled",
            "Route revision is disabled",
        ));
    }
    Ok(ResolvedRoute { Route, Source })
}

/// Admission results for *every* candidate. The dispatcher must provide current
/// authorization, native, capacity, quota, health and resource checks before calling
/// selection; this pure routine does not acquire permits or send provider requests.
pub struct CandidateAdmission {
    pub Id: String,
    pub Rejection: Option<GatewayRejection>,
}

pub struct DecisionContext<'a> {
    pub CallId: &'a str,
    pub AttemptId: &'a str,
    pub Consumer: &'a str,
    pub Ordinal: u64,
    pub NowUnixMs: u64,
}

/// Deterministic selection. Ordinals belong to durable admission, not this module;
/// recovery loads the persisted decision rather than calling selection a second time.
pub fn SelectTarget(
    Snapshot: &GatewayRouteSnapshot,
    Admissions: &[CandidateAdmission],
    Context: DecisionContext<'_>,
) -> Result<GatewayRouteDecision> {
    ValidateSnapshot(Snapshot)?;
    if !Snapshot.Route.Enabled {
        return Err(Fault::New(
            "Gateway.RouteDisabled",
            "Route revision is disabled",
        ));
    }
    let ById: BTreeMap<_, _> = Admissions
        .iter()
        .map(|Admission| (Admission.Id.as_str(), Admission.Rejection.clone()))
        .collect();
    if ById.len() != Admissions.len()
        || ById.len() != Snapshot.Targets.len()
        || Snapshot
            .Targets
            .iter()
            .any(|Target| !ById.contains_key(TargetId(Target)))
    {
        return Err(Invalid("Every candidate requires one admission result"));
    }
    let Targets: BTreeMap<_, _> = Snapshot
        .Targets
        .iter()
        .map(|Target| (TargetId(Target), Target))
        .collect();
    let mut Decisions = Vec::new();
    let mut Eligible = Vec::new();
    for Candidate in &Snapshot.Route.Candidates {
        let Target = Targets[Candidate.Id.as_str()];
        let Policy = InstancePolicy(Target);
        let Rejection = if !Policy.Enabled {
            Some(GatewayRejection::Disabled)
        } else {
            ById[Candidate.Id.as_str()].clone()
        };
        if Rejection.is_none() {
            Eligible.push(Candidate);
        }
        Decisions.push(GatewayCandidateDecision {
            CandidateId: Candidate.Id.clone(),
            State: if Rejection.is_some() {
                GatewayCandidateState::Rejected
            } else {
                GatewayCandidateState::Eligible
            },
            Reason: Rejection,
        });
    }
    if Eligible.is_empty() {
        return Err(Fault::New(
            "Gateway.NoAdmissibleTarget",
            "Every route candidate was rejected",
        )
        .Param("Candidates", json!(Decisions)));
    }
    let Selected = match Snapshot.Route.Strategy {
        GatewayStrategy::Priority => *Eligible
            .iter()
            .min_by_key(|Candidate| Candidate.Priority)
            .expect("nonempty"),
        GatewayStrategy::RoundRobin => Eligible[(Context.Ordinal % Eligible.len() as u64) as usize],
        GatewayStrategy::Weighted => {
            let Total: u64 = Eligible.iter().map(|Candidate| Candidate.Weight).sum();
            let mut Index = Context.Ordinal % Total;
            *Eligible
                .iter()
                .find(|Candidate| {
                    if Index < Candidate.Weight {
                        true
                    } else {
                        Index -= Candidate.Weight;
                        false
                    }
                })
                .expect("positive weights")
        }
    };
    for Decision in &mut Decisions {
        if Decision.CandidateId == Selected.Id {
            Decision.State = GatewayCandidateState::Selected;
        }
    }
    let Policy = InstancePolicy(Targets[Selected.Id.as_str()]);
    let Decision = GatewayRouteDecision {
        SelectionId: None,
        CallId: Context.CallId.into(),
        AttemptId: Context.AttemptId.into(),
        Consumer: Context.Consumer.into(),
        Route: Some(Version(&Snapshot.Route.Id, Snapshot.Route.Revision)),
        Policy: Some(Version(&Snapshot.Policy.Id, Snapshot.Policy.Revision)),
        InstancePolicy: Some(Version(&Policy.Id, Policy.Revision)),
        Target: TargetIdentity(Targets[Selected.Id.as_str()]),
        SelectionOrdinal: Context.Ordinal,
        Candidates: Decisions,
        DecidedAtUnixMs: Context.NowUnixMs,
    };
    ValidateDocument("GatewayRouteDecision", &json!(Decision)).map_err(Invalid)?;
    Ok(Decision)
}
