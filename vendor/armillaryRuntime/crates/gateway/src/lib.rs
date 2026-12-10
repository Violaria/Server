//! Model Gateway Core’s pure routing layer. Host dispatch and durable accounting are separate.
//!
//! Resolution ordering and named refusals are ported from Nanako's Astra:
//! Astra Server 6c82522c45011c1e817093811c3298722a3a8fe7,
//! AstraServerCore/Core/Llm/LlmGateway.cpp, resolveIn/resolveRoute/admissible.
//! Rust owns snapshots; no C++ pointer-retention pool or in-memory billing queue.
use armillaryCore::gateway::ledger::{
    Admission, CallSpec, ExecutionReservation, GatewayLedger, QuotaEstimate,
};
use armillaryCore::gateway::snapshot::{instancePolicy, version};
pub use armillaryCore::gateway::snapshot::{targetId, targetIdentity, validateSnapshot};
use armillaryCore::{
    Fault, Result,
    gateway::{GatewayConfigurationStore, invalid, kinds, validateRoute},
};
use armillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeMap;
pub mod admission;
pub mod dispatch;

pub struct RoutedAdmission<'a> {
    pub attemptId: &'a str,
    pub candidates: &'a [CandidateAdmission],
    pub estimates: Vec<QuotaEstimate>,
    pub execution: Option<ExecutionReservation>,
    pub nowUnixMs: u64,
    /// Adapter-rendered digests keyed by candidate ID. Selection happens only
    /// after accepting the durable call ordinal, so no single hash is known yet.
    /// Empty is allowed for ledger-only callers; it never authorizes dispatch.
    pub effectiveRequestDigests: BTreeMap<String, String>,
}

/// Accept the frozen call before selecting. A replay uses the durable decision and
/// verifies the same admission request; it never rotates to another backend.
pub async fn prepareRoutedCall(
    ledger: &dyn GatewayLedger,
    spec: &CallSpec,
    request: RoutedAdmission<'_>,
) -> Result<GatewayAttempt> {
    prepareSelected(ledger, spec, request, None).await
}

/// A new physical attempt is always explicit. The target must pass the same
/// current native/capacity checks, and storage atomically proves retry eligibility.
pub async fn prepareRoutedRetry(
    ledger: &dyn GatewayLedger,
    spec: &CallSpec,
    request: RoutedAdmission<'_>,
    candidateId: &str,
) -> Result<GatewayAttempt> {
    prepareSelected(ledger, spec, request, Some(candidateId)).await
}
async fn prepareSelected(
    ledger: &dyn GatewayLedger,
    spec: &CallSpec,
    request: RoutedAdmission<'_>,
    retryTarget: Option<&str>,
) -> Result<GatewayAttempt> {
    let call = ledger.acceptGatewayCall(spec).await?;
    let decision = match ledger.gatewayAttempt(request.attemptId).await {
        Ok(saved) => saved.decision,
        Err(error) if error.code == "gateway.attemptMissing" => {
            let snapshot = call
                .spec
                .route
                .as_ref()
                .ok_or_else(|| invalid("Routed admission requires a frozen route"))?;
            let prior = ledger
                .latestGatewayAttempt(&call.spec.intent.callId)
                .await?;
            if prior.is_some() != retryTarget.is_some() {
                return Err(Fault::new(
                    "gateway.retryNotAdmitted",
                    "New attempts require the explicit retry entry point",
                ));
            }
            let mut candidates = request
                .candidates
                .iter()
                .map(|candidate| CandidateAdmission {
                    id: candidate.id.clone(),
                    rejection: candidate.rejection.clone(),
                })
                .collect::<Vec<_>>();
            for candidate in &mut candidates {
                if candidate.rejection.is_some() {
                    continue;
                }
                let target = snapshot
                    .targets
                    .iter()
                    .find(|target| targetId(target) == candidate.id)
                    .ok_or_else(|| invalid("Unknown admission candidate"))?;
                let health = ledger
                    .gatewayHealth(&targetIdentity(target).instance, request.nowUnixMs)
                    .await?;
                if health
                    .cooldownUntilMs
                    .is_some_and(|until| until > request.nowUnixMs)
                {
                    candidate.rejection = Some(GatewayRejection::Cooldown);
                } else if call.spec.intent.purpose != GatewayPurpose::Probe
                    && health.circuitEnabled
                    && (health.state.trial.is_some()
                        || health
                            .state
                            .openUntilMs
                            .is_some_and(|until| until > request.nowUnixMs))
                {
                    candidate.rejection = Some(GatewayRejection::Circuit);
                }
            }
            let mut decision = selectTarget(
                snapshot,
                &candidates,
                DecisionContext {
                    callId: &call.spec.intent.callId,
                    attemptId: request.attemptId,
                    consumer: &call.spec.intent.consumer,
                    ordinal: call.ordinal,
                    nowUnixMs: request.nowUnixMs,
                },
            )?;
            if let Some(id) = retryTarget {
                if !decision
                    .candidates
                    .iter()
                    .any(|candidate| candidate.candidateId == id && candidate.reason.is_none())
                {
                    return Err(Fault::new(
                        "gateway.retryTargetRejected",
                        "Explicit retry target is not admissible",
                    )
                    .param("candidates", json!(decision.candidates)));
                }
                let target = snapshot
                    .targets
                    .iter()
                    .find(|target| targetId(target) == id)
                    .expect("validated candidate");
                decision.target = targetIdentity(target);
                let policy = instancePolicy(target);
                decision.instancePolicy = Some(version(&policy.id, policy.revision));
                for candidate in &mut decision.candidates {
                    if candidate.reason.is_none() {
                        candidate.state = if candidate.candidateId == id {
                            GatewayCandidateState::Selected
                        } else {
                            GatewayCandidateState::Eligible
                        };
                    }
                }
            }
            decision
        }
        Err(error) => return Err(error),
    };
    if decision.callId != call.spec.intent.callId {
        return Err(invalid("Attempt belongs to another call"));
    }
    let effectiveRequestDigest = if request.effectiveRequestDigests.is_empty() {
        None
    } else {
        let selected = decision
            .candidates
            .iter()
            .find(|candidate| candidate.state == GatewayCandidateState::Selected)
            .ok_or_else(|| invalid("Decision has no selected candidate"))?;
        Some(
            request
                .effectiveRequestDigests
                .get(&selected.candidateId)
                .ok_or_else(|| invalid("Selected candidate has no compiled native request"))?
                .clone(),
        )
    };
    ledger
        .prepareGatewayAttempt(&Admission {
            decision,
            effectiveRequestDigest,
            estimates: request.estimates,
            bound: None,
            execution: request.execution,
        })
        .await
}

pub enum RouteSelector<'a> {
    Name(&'a str),
    Revision(&'a VersionRef),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResolutionSource {
    Explicit,
    Consumer,
    Default,
}

#[derive(Debug)]
pub struct ResolvedRoute {
    pub route: GatewayRoute,
    pub source: ResolutionSource,
}

async fn versioned(
    store: &dyn GatewayConfigurationStore,
    reference: &VersionRef,
) -> Result<GatewayRoute> {
    // Current disablement overrides an old consumer revision; it never redirects it.
    let latest = store.gatewayRouteNamed(&reference.id).await?;
    if !latest.enabled {
        return Err(Fault::new(
            "gateway.routeDisabled",
            "Route is currently disabled",
        ));
    }
    match store.gatewayConfiguration(kinds::ROUTES, reference).await? {
        GatewayConfiguration::Routes(config) => Ok(config.value),
        _ => Err(invalid("Expected route configuration")),
    }
}

/// Astra's explicit -> consumer -> configured default order; errors never fall through.
pub async fn resolveRoute(
    store: &dyn GatewayConfigurationStore,
    explicit: Option<RouteSelector<'_>>,
    consumer: &str,
    default: Option<&VersionRef>,
) -> Result<ResolvedRoute> {
    let (route, source) = if let Some(explicit) = explicit {
        let route = match explicit {
            RouteSelector::Name(name) => store.gatewayRouteNamed(name).await?,
            RouteSelector::Revision(reference) => versioned(store, reference).await?,
        };
        (route, ResolutionSource::Explicit)
    } else if let Some(binding) = store.gatewayConsumer(consumer).await? {
        if !binding.enabled {
            return Err(Fault::new(
                "gateway.consumerDisabled",
                "Consumer binding is disabled",
            ));
        }
        (
            versioned(store, &binding.route).await?,
            ResolutionSource::Consumer,
        )
    } else if let Some(default) = default {
        (versioned(store, default).await?, ResolutionSource::Default)
    } else {
        return Err(Fault::new(
            "gateway.routeUnknown",
            "No explicit, consumer or default route is configured",
        ));
    };
    validateRoute(&route)?;
    if !route.enabled {
        return Err(Fault::new(
            "gateway.routeDisabled",
            "Route revision is disabled",
        ));
    }
    Ok(ResolvedRoute { route, source })
}

fn localityRank(value: &GatewayLocality) -> u8 {
    match value {
        GatewayLocality::Local => 0,
        GatewayLocality::Lan => 1,
        GatewayLocality::External => 2,
    }
}

/// Admission results for *every* candidate. The dispatcher must provide current
/// authorization, native, capacity, quota, health and resource checks before calling
/// selection; this pure routine does not acquire permits or send provider requests.
pub struct CandidateAdmission {
    pub id: String,
    pub rejection: Option<GatewayRejection>,
}

pub struct DecisionContext<'a> {
    pub callId: &'a str,
    pub attemptId: &'a str,
    pub consumer: &'a str,
    pub ordinal: u64,
    pub nowUnixMs: u64,
}

/// Deterministic selection. Ordinals belong to durable admission, not this module;
/// recovery loads the persisted decision rather than calling selection a second time.
pub fn selectTarget(
    snapshot: &GatewayRouteSnapshot,
    admissions: &[CandidateAdmission],
    context: DecisionContext<'_>,
) -> Result<GatewayRouteDecision> {
    validateSnapshot(snapshot)?;
    if !snapshot.route.enabled {
        return Err(Fault::new(
            "gateway.routeDisabled",
            "Route revision is disabled",
        ));
    }
    let byId: BTreeMap<_, _> = admissions
        .iter()
        .map(|admission| (admission.id.as_str(), admission.rejection.clone()))
        .collect();
    if byId.len() != admissions.len()
        || byId.len() != snapshot.targets.len()
        || snapshot
            .targets
            .iter()
            .any(|target| !byId.contains_key(targetId(target)))
    {
        return Err(invalid("Every candidate requires one admission result"));
    }
    let targets: BTreeMap<_, _> = snapshot
        .targets
        .iter()
        .map(|target| (targetId(target), target))
        .collect();
    let mut decisions = Vec::new();
    let mut eligible = Vec::new();
    for candidate in &snapshot.route.candidates {
        let target = targets[candidate.id.as_str()];
        let policy = instancePolicy(target);
        let rejection = if !policy.enabled {
            Some(GatewayRejection::Disabled)
        } else if localityRank(&policy.locality) > localityRank(&snapshot.policy.maximumLocality) {
            Some(GatewayRejection::Locality)
        } else {
            byId[candidate.id.as_str()].clone()
        };
        if rejection.is_none() {
            eligible.push(candidate);
        }
        decisions.push(GatewayCandidateDecision {
            candidateId: candidate.id.clone(),
            state: if rejection.is_some() {
                GatewayCandidateState::Rejected
            } else {
                GatewayCandidateState::Eligible
            },
            reason: rejection,
        });
    }
    if eligible.is_empty() {
        return Err(Fault::new(
            "gateway.noAdmissibleTarget",
            "Every route candidate was rejected",
        )
        .param("candidates", json!(decisions)));
    }
    let selected = match snapshot.route.strategy {
        GatewayStrategy::Priority => *eligible
            .iter()
            .min_by_key(|candidate| candidate.priority)
            .expect("nonempty"),
        GatewayStrategy::RoundRobin => eligible[(context.ordinal % eligible.len() as u64) as usize],
        GatewayStrategy::Weighted => {
            let total: u64 = eligible.iter().map(|candidate| candidate.weight).sum();
            let mut index = context.ordinal % total;
            *eligible
                .iter()
                .find(|candidate| {
                    if index < candidate.weight {
                        true
                    } else {
                        index -= candidate.weight;
                        false
                    }
                })
                .expect("positive weights")
        }
    };
    for decision in &mut decisions {
        if decision.candidateId == selected.id {
            decision.state = GatewayCandidateState::Selected;
        }
    }
    let policy = instancePolicy(targets[selected.id.as_str()]);
    let decision = GatewayRouteDecision {
        selectionId: None,
        callId: context.callId.into(),
        attemptId: context.attemptId.into(),
        consumer: context.consumer.into(),
        route: Some(version(&snapshot.route.id, snapshot.route.revision)),
        policy: Some(version(&snapshot.policy.id, snapshot.policy.revision)),
        instancePolicy: Some(version(&policy.id, policy.revision)),
        target: targetIdentity(targets[selected.id.as_str()]),
        selectionOrdinal: context.ordinal,
        candidates: decisions,
        decidedAtUnixMs: context.nowUnixMs,
    };
    validate("GatewayRouteDecision", &json!(decision)).map_err(invalid)?;
    Ok(decision)
}
