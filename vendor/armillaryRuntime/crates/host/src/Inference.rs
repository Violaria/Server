//! Existing Session targets enter the gateway without acquiring an implicit pool.
use crate::*;
use ArmillaryCore::{
    EventSink, Journal, LanguageModel, ModelOutcome, ModelOutput, SamplingKind,
    SamplingReservation,
    Gateway::{GatewayConfigurationStore, Dispatch::ModelDispatch, Ledger::*},
    Inference::ModelRequest,
};
use ArmillaryGateway::{
    RouteAdmission::{ModelInput, PreparedModel},
    Dispatch::ModelPhase,
};
use async_trait::async_trait;

mod Calls;
mod Candidates;
mod Operations;
mod Selection;
mod Selector;

pub(crate) struct GovernedModel {
    store: Store,
    drivers: Arc<ModelDrivers>,
}
impl GovernedModel {
    pub fn new(store: Store, drivers: Arc<ModelDrivers>) -> Arc<Self> {
        Arc::new(Self { store, drivers })
    }
    async fn prepare(
        &self,
        request: ModelRequest<'_>,
    ) -> Result<(PreparedModel, Option<VersionRef>)> {
        let selected = request.context.gatewaySelection.as_ref().ok_or_else(|| {
            Fault::new(
                "gateway.selectionRequired",
                "Select a configured route before model dispatch",
            )
        })?;
        let choice = selected
            .choice
            .as_ref()
            .ok_or_else(|| Fault::new("gateway.selectionPending", "Model choice is not frozen"))?;
        let target = selected
            .intent
            .route
            .targets
            .iter()
            .find(|target| ArmillaryGateway::targetIdentity(target) == choice.target)
            .ok_or_else(|| Fault::new("gateway.selectionTarget", "Selected target missing"))?;
        let GatewayFrozenTarget::Model(target) = target else {
            return Err(Fault::new(
                "gateway.selectionTarget",
                "Expected model target",
            ));
        };
        let policy = &target.instancePolicy;
        Ok((
            PreparedModel::admit(
                self.drivers.clone(),
                target,
                &selected.intent.route.policy,
                &selected.intent.route.route.requirements,
                ModelInput {
                    owner: ArmillaryCore::InferenceOwner::Session(request.context),
                    messages: request.messages,
                    tools: request.tools,
                    remaining: request.remainingTokens,
                },
            )?,
            Some(VersionRef {
                id: policy.id.clone(),
                revision: policy.revision,
            }),
        ))
    }
    async fn admit(
        &self,
        prepared: &PreparedModel,
        policy: Option<VersionRef>,
        authority: &DispatchAuthority,
        operation: Operation<'_>,
    ) -> Result<GatewayAttempt> {
        let now = now();
        let consumer = match &authority.owner {
            GatewayCallOwner::Run(_) => "deferent",
            GatewayCallOwner::Agent(_) => "epicycle",
            GatewayCallOwner::Workflow(_) => "escapement",
            GatewayCallOwner::Client(_) => "client",
            _ => {
                return Err(Fault::new(
                    "gateway.owner",
                    "Journal inference requires an execution owner",
                ));
            }
        };
        let suffix = if matches!(
            operation.execution,
            Some(ExecutionReservation::Selector { .. })
        ) {
            "select"
        } else {
            match operation.purpose {
                GatewayPurpose::Measure => "measure",
                GatewayPurpose::Summarize => "summarize",
                _ => "generate",
            }
        };
        let selected = prepared.modelSelection();
        let mut spec = CallSpec {
            selectionId: selected.map(|selected| selected.intent.id.clone()),
            intent: GatewayCallIntent {
                callId: operation.id.into(),
                owner: authority.owner.clone(),
                consumer: format!("{consumer}.{suffix}"),
                purpose: operation.purpose.clone(),
                requestDigest: prepared.requestDigest().into(),
                createdAtUnixMs: now,
                executionFence: authority.fence.clone(),
            },
            route: selected.map(|selected| selected.intent.route.clone()),
            fixedTarget: selected.is_none().then(|| prepared.target().clone()),
        };
        match self.store.gatewayCall(operation.id).await {
            Ok(prior) => spec.intent.createdAtUnixMs = prior.spec.intent.createdAtUnixMs,
            Err(error) if error.code == "gateway.callMissing" => {}
            Err(error) => return Err(error),
        }
        self.store.acceptGatewayCall(&spec).await?;
        let attemptId = format!("{}:1", operation.id);
        if let Some(prior) = self.store.latestGatewayAttempt(operation.id).await? {
            if prior.state != GatewayAttemptState::Prepared {
                return Err(Fault::new(
                    "gateway.replayRequired",
                    "Accepted or uncertain inference must be reconciled, never resent",
                ));
            }
            return Ok(prior);
        }
        let decision = GatewayRouteDecision {
            selectionId: spec.selectionId.clone(),
            callId: operation.id.into(),
            attemptId,
            consumer: spec.intent.consumer,
            route: selected.map(|selected| {
                ArmillaryCore::Gateway::Snapshot::version(
                    &selected.intent.route.route.id,
                    selected.intent.route.route.revision,
                )
            }),
            policy: selected.map(|selected| {
                ArmillaryCore::Gateway::Snapshot::version(
                    &selected.intent.route.policy.id,
                    selected.intent.route.policy.revision,
                )
            }),
            target: prepared.target().clone(),
            instancePolicy: policy,
            selectionOrdinal: selected.map_or(0, |selected| selected.ordinal),
            candidates: selected
                .map(|selection| {
                    selection
                        .choice
                        .as_ref()
                        .expect("frozen choice")
                        .candidates
                        .clone()
                })
                // A call without a selection has exactly its fixed target as candidate.
                .unwrap_or_else(|| {
                    vec![GatewayCandidateDecision {
                        candidateId: "fixed".into(),
                        state: GatewayCandidateState::Selected,
                        reason: None,
                    }]
                }),
            decidedAtUnixMs: now,
        };
        let mut estimates = Vec::new();
        for group in self.store.gatewayQuotaRequirements(&decision).await? {
            for limit in &group.limits {
                // Storage bounds cost limits at the prices it pins for the attempt.
                if ArmillaryCore::Gateway::CostQuotas::isCostLimit(limit) {
                    continue;
                }
                let quantity=if limit.currency.is_none() && limit.unit=="token" && ["input","output"].contains(&limit.metric.as_str()) {
                    if operation.purpose==GatewayPurpose::Measure {
                        operation.measurementUsage.quantities.iter().find(|quantity|quantity.metric==limit.metric && quantity.unit==limit.unit && quantity.provenance==GatewayUsageProvenance::Reported).and_then(|quantity|quantity.quantity.clone())
                    } else { Some(if limit.metric=="output" {operation.outputLimit} else {operation.contextLimit}.to_string()) }
                } else {None}.ok_or_else(||Fault::new("gateway.quotaEstimateUnavailable","This native operation has no conservative bound for a required quota metric").param("metric",limit.metric.clone()).param("unit",limit.unit.clone()))?;
                estimates.push(QuotaEstimate {
                    group: VersionRef {
                        id: group.id.clone(),
                        revision: group.revision,
                    },
                    limitId: limit.id.clone(),
                    quantity,
                });
            }
        }
        self.store
            .prepareGatewayAttempt(&Admission {
                decision,
                effectiveRequestDigest: Some(prepared.effectiveRequestDigest().into()),
                estimates,
                bound: Some(if operation.purpose == GatewayPurpose::Measure {
                    ArmillaryCore::Gateway::Ledger::CostBound::default()
                } else {
                    ArmillaryCore::Gateway::Ledger::CostBound {
                        inputTokens: operation.contextLimit,
                        outputTokens: operation.outputLimit,
                        requests: prepared.providerToolUses(),
                        ..Default::default()
                    }
                }),
                execution: operation.execution,
            })
            .await
    }
    async fn measure(
        &self,
        request: ModelRequest<'_>,
        prepared: &PreparedModel,
        policy: Option<VersionRef>,
        authority: &DispatchAuthority,
    ) -> Result<ContextMeasurement> {
        let measurementUsage = self
            .drivers
            .measurementUsage(&request.context.inference())?;
        let id = format!("measure:{}", ArmillaryCore::id());
        let attempt = self
            .admit(
                prepared,
                policy,
                authority,
                Operation {
                    id: &id,
                    purpose: GatewayPurpose::Measure,
                    execution: None,
                    outputLimit: 0,
                    contextLimit: request.context.snapshot.binding.contextTokens,
                    measurementUsage: &measurementUsage,
                },
            )
            .await?;
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                ModelPhase::Measure,
                authority,
            )
            .await?;
        prepared.measure(grant).await
    }
}
struct Operation<'a> {
    id: &'a str,
    purpose: GatewayPurpose,
    execution: Option<ExecutionReservation>,
    outputLimit: u64,
    contextLimit: u64,
    measurementUsage: &'a GatewayUsage,
}
pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; ledger timestamps only order events.
        .unwrap_or_default()
        .as_millis() as u64
}
#[async_trait]
impl LanguageModel for GovernedModel {
    async fn selectOwned(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        slot: &str,
    ) -> Result<SessionContext> {
        self.select(request, journal, slot).await
    }
    async fn generate(
        &self,
        _context: &SessionContext,
        _messages: &[Message],
        _tools: &[ArmillaryCore::ToolSpec],
        _remaining: u64,
        _events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        Err(Fault::new(
            "gateway.ownerRequired",
            "Inference must carry its journal and sampling reservation",
        ))
    }
    async fn measureOwned(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
    ) -> Result<ContextMeasurement> {
        let authority = journal.inferenceAuthority()?;
        let (prepared, policy) = self.prepare(request).await?;
        self.measure(request, &prepared, policy, &authority).await
    }
    async fn generateOwned(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        reservation: &SamplingReservation,
        kind: SamplingKind,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let outcome = self
            .generateResultOwned(request, journal, reservation, kind, events)
            .await?;
        self.resolveCandidates(request, journal, reservation, outcome)
            .await
    }
    async fn generateResultOwned(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        reservation: &SamplingReservation,
        kind: SamplingKind,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let authority = journal.inferenceAuthority()?;
        let execution = journal.inferenceReservation(reservation).await?;
        let id = format!(
            "sampling:{}",
            ArmillaryCore::StableJson::digest(&json!([authority.owner, reservation.id]))
        );
        let attemptId = format!("{id}:1");
        if self.store.gatewayOperation(&attemptId).await?.is_some() {
            return self
                .resumeOperation(request.context, journal, &execution, &attemptId, events)
                .await;
        }
        let (prepared, policy) = self.prepare(request).await?;
        if let Some(response) = self.store.gatewayResponse(&attemptId).await? {
            let call = self.store.gatewayCall(&id).await?;
            let attempt = self.store.gatewayAttempt(&attemptId).await?;
            let sameBudget = match &execution {
                ExecutionReservation::Account(reservation) => {
                    attempt.executionBudget.as_ref() == Some(reservation)
                }
                ExecutionReservation::Workflow(reservation) => {
                    attempt.workflowBudget.as_ref() == Some(reservation)
                }
                _ => false,
            };
            if call.spec.intent.owner != authority.owner
                || call.spec.intent.requestDigest != prepared.requestDigest()
                || attempt.decision.target != *prepared.target()
                || attempt.effectiveRequestDigest.as_deref()
                    != Some(prepared.effectiveRequestDigest())
                || !sameBudget
            {
                return Err(Fault::new(
                    "gateway.resultConflict",
                    "Saved inference belongs to a different journal request",
                ));
            }
            let output = ModelOutcome::fromReceipt(&response.payload)?;
            output.validate(&request.context.inference(), reservation.tokens)?;
            return Ok(output);
        }
        if self
            .store
            .latestGatewayAttempt(&id)
            .await?
            .is_some_and(|attempt| attempt.state != GatewayAttemptState::Prepared)
        {
            return Err(Fault::new(
                "gateway.replayRequired",
                "Dispatched inference has no retrievable remote identity; creation cannot be repeated",
            ));
        }
        // Measure this exact prepared request. Meter calls have their own durable
        // attempt and do not consume another sampling turn or GPU permit.
        let measured = self
            .measure(request, &prepared, policy.clone(), &authority)
            .await?;
        let composition = ArmillaryCore::Context::inputComposition(request, &measured.requestId)?;
        events
            .emit(
                ArmillaryCore::Context::INPUT_COMPOSITION_EVENT,
                json!(composition),
            )
            .await?;
        let mut reading = measured.clone();
        reading.compaction = ArmillaryCore::AutomaticCompaction::compactionReading(
            &request.context.snapshot,
            &measured,
        );
        events
            .emit("extension.context.measured", json!(reading))
            .await?;
        ArmillaryCore::Context::requireFit(&measured)?;
        let usage = self
            .drivers
            .measurementUsage(&request.context.inference())?;
        let attempt = self
            .admit(
                &prepared,
                policy,
                &authority,
                Operation {
                    id: &id,
                    purpose: if kind == SamplingKind::Main {
                        GatewayPurpose::Generate
                    } else {
                        GatewayPurpose::Summarize
                    },
                    execution: Some(execution),
                    outputLimit: measured.reservedOutputTokens,
                    contextLimit: measured.effectiveContextTokens,
                    measurementUsage: &usage,
                },
            )
            .await?;
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                ModelPhase::Generate,
                &authority,
            )
            .await?;
        let outcome = prepared.generateResult(grant, events).await?;
        if matches!(outcome.result, ModelInferenceResult::Operation(_)) {
            self.pollOperation(
                &prepared,
                request.context,
                journal,
                &attempt.attemptId,
                events,
            )
            .await
        } else {
            Ok(outcome)
        }
    }
}
