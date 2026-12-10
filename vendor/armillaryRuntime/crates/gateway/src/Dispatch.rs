//! Dispatch requires both the existing Host resource permit and the durable
//! send marker. Grants are consumed once; recovery reads the saved response.
use crate::{RouteAdmission::*, *};
use ArmillaryCore::{
    CapabilityOutput, EventSink, InferenceOwner, ModelOutcome, ModelOutput, ResourcePermit,
    ResourceScheduler,
    Gateway::Ledger::{AcceptedResponse, DispatchAuthority, responseDigest},
};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

mod Cleanup;
mod Operations;
mod Probe;
pub use Probe::PreparedProbe;

pub enum ModelPhase {
    Measure,
    Generate,
}
pub struct DispatchGrant {
    ledger: Arc<dyn GatewayLedger>,
    attempt: GatewayAttempt,
    permit: ResourcePermit,
    digest: String,
    inputDigest: String,
    scope: String,
    purpose: GatewayPurpose,
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        // A clock before the epoch reads as zero; ledger timestamps only order events.
        .unwrap_or_default()
        .as_millis() as u64
}
/// The identity of whom a dispatch serves: a Session's execution, a client's
/// call, or nobody for Host and memory work.
fn scope(owner: Option<InferenceOwner<'_>>) -> String {
    match owner {
        None => ArmillaryCore::StableJson::digest(&None::<()>),
        Some(InferenceOwner::Session(context)) => ArmillaryCore::StableJson::digest(&Some((
            &context.sessionId,
            &context.runId,
            &context.workspaceId,
        ))),
        Some(InferenceOwner::Call(call)) => ArmillaryCore::StableJson::digest(
            &json!({"call": call.callId, "principal": call.principalId}),
        ),
    }
}
struct Request<'a> {
    target: &'a GatewayTargetIdentity,
    digest: &'a str,
    inputDigest: &'a str,
    owner: Option<InferenceOwner<'a>>,
    instance: &'a BackendInstance,
    policy: &'a GatewayPolicy,
    frozen: Option<&'a GatewayFrozenTarget>,
    requirements: &'a GatewayNativeRequirements,
    cancel: &'a CancellationToken,
    scheduler: Arc<ResourceScheduler>,
    purposes: &'a [GatewayPurpose],
    outputTokens: Option<u64>,
    authority: Option<&'a DispatchAuthority>,
}
async fn grant(
    ledger: Arc<dyn GatewayLedger>,
    id: &str,
    request: Request<'_>,
) -> Result<DispatchGrant> {
    let attempt = ledger.gatewayAttempt(id).await?;
    let call = ledger.gatewayCall(&attempt.callId).await?;
    let retrieving = call.spec.intent.purpose == GatewayPurpose::Capability
        && attempt.remoteCapabilityId.is_some()
        && matches!(
            attempt.state,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Uncertain
        );
    if !retrieving && attempt.state != GatewayAttemptState::Prepared {
        return Err(Fault::new(
            "gateway.replayRequired",
            "Use the saved response or reconcile the dispatched attempt; do not send again",
        ));
    }
    if &attempt.decision.target != request.target
        || call.spec.intent.requestDigest != request.inputDigest
        || attempt.effectiveRequestDigest.as_deref() != Some(request.digest)
        || !request.purposes.contains(&call.spec.intent.purpose)
    {
        return Err(invalid(
            "Prepared native request disagrees with its durable attempt",
        ));
    }
    if let Some(snapshot) = &call.spec.route
        && (request.policy != &snapshot.policy
            || request.requirements != &snapshot.route.requirements
            || request
                .frozen
                .is_none_or(|frozen| !snapshot.targets.contains(frozen)))
    {
        return Err(invalid("Prepared admission differs from the frozen route"));
    }
    if let Some(authority) = request.authority {
        if authority.owner != call.spec.intent.owner
            || authority.fence != call.spec.intent.executionFence
        {
            return Err(Fault::new(
                "gateway.executionFence",
                "Worker authority differs from the accepted call",
            ));
        }
    } else if call.spec.intent.executionFence.is_some()
        || !matches!(
            call.spec.intent.owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Host(_)
        )
    {
        return Err(Fault::new(
            "gateway.executionFence",
            "Dispatch requires the actual worker authority",
        ));
    }
    if let Some(InferenceOwner::Session(context)) = request.owner
        && call.workspaceId.as_deref() != Some(context.workspaceId.as_str())
    {
        return Err(Fault::new(
            "gateway.owner",
            "Prepared request belongs to another workspace",
        ));
    }
    let owned = match (&call.spec.intent.owner, request.owner) {
        (GatewayCallOwner::Run(owner), Some(InferenceOwner::Session(context))) => {
            owner.sessionId == context.sessionId && owner.runId == context.runId
        }
        (GatewayCallOwner::Agent(owner), Some(InferenceOwner::Session(context))) => {
            owner.sessionId == context.sessionId
        }
        (GatewayCallOwner::Workflow(owner), Some(InferenceOwner::Session(context))) => {
            owner.sessionId == context.sessionId
        }
        (GatewayCallOwner::Job(owner), Some(InferenceOwner::Session(context))) => {
            owner.sessionId == context.sessionId
        }
        (GatewayCallOwner::Client(owner), Some(InferenceOwner::Call(call))) => {
            owner.callId == call.callId && owner.principalId == call.principalId
        }
        (GatewayCallOwner::Host(_) | GatewayCallOwner::SpaceJob(_), None) => true,
        _ => false,
    };
    if !owned {
        return Err(Fault::new(
            "gateway.owner",
            "Prepared request has a different execution scope",
        ));
    }
    if let Some(required) = request.outputTokens {
        let requiredAmount: ArmillaryCore::Gateway::Amount::Amount =
            required.to_string().parse()?;
        for reservation in &attempt.reservations {
            if reservation.metric == "output"
                && reservation.unit == "token"
                && reservation.currency.is_none()
                && reservation
                    .quantity
                    .parse::<ArmillaryCore::Gateway::Amount::Amount>()?
                    < requiredAmount
            {
                return Err(Fault::new(
                    "gateway.quotaEstimate",
                    "Compiled output allowance exceeds its quota reservation",
                ));
            }
        }
        let reserved = attempt
            .executionBudget
            .as_ref()
            .map(|budget| budget.reservedOutputTokens)
            .or_else(|| {
                attempt
                    .workflowBudget
                    .as_ref()
                    .map(|budget| budget.reservedOutputTokens)
            })
            .or_else(|| {
                attempt
                    .selectorBudget
                    .as_ref()
                    .map(|budget| budget.reservedOutputTokens)
            });
        if reserved.is_some_and(|available| required > available) {
            return Err(Fault::new(
                "gateway.budget",
                "Compiled output allowance exceeds the journal reservation",
            ));
        }
    }
    let mut pending = PendingAttempt {
        ledger: ledger.clone(),
        id: id.into(),
        armed: !retrieving,
    };
    let permit = match request
        .scheduler
        .acquireForJob(
            match &call.spec.intent.owner {
                GatewayCallOwner::Job(owner) => Some(owner.jobId.as_str()),
                _ => None,
            },
            &request.instance.resourceGroup,
            request.instance.maxConcurrency,
            request.policy.maxQueued,
            request.policy.maxQueueMs,
            request.cancel,
        )
        .await
    {
        Ok(permit) => permit,
        Err(error) => {
            pending.cancel(&error.code).await?;
            return Err(error);
        }
    };
    if request.cancel.is_cancelled() {
        pending.cancel("run.cancelled").await?;
        return Err(Fault::cancelled());
    }
    // Store rechecks the current worker fence, budget and all quota scopes in
    // the same transaction as the send marker, after waiting for the GPU.
    if retrieving {
        ledger.checkCapabilityRetrieval(id).await?;
    } else {
        match ledger.dispatchGatewayAttempt(id, now()).await {
            Ok(true) => pending.armed = false,
            Ok(false) => {
                return Err(Fault::new(
                    "gateway.replayRequired",
                    "Another caller already owns this dispatch attempt",
                ));
            }
            Err(error) => {
                pending.cancel(&error.code).await?;
                return Err(error);
            }
        }
    }
    Ok(DispatchGrant {
        ledger,
        attempt,
        permit,
        digest: request.digest.into(),
        inputDigest: request.inputDigest.into(),
        scope: scope(request.owner),
        purpose: call.spec.intent.purpose,
    })
}
struct PendingAttempt {
    ledger: Arc<dyn GatewayLedger>,
    id: String,
    armed: bool,
}
impl PendingAttempt {
    async fn cancel(&mut self, code: &str) -> Result<()> {
        if !self.armed {
            return Ok(());
        }
        self.ledger
            .cancelPreparedGatewayAttempt(&self.id, code, now())
            .await?;
        self.armed = false;
        Ok(())
    }
}
impl Drop for PendingAttempt {
    fn drop(&mut self) {
        if self.armed
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let ledger = self.ledger.clone();
            let id = self.id.clone();
            runtime.spawn(async move {
                // Exclusive Host recovery performs the same refund if shutdown
                // stops this cleanup or durable storage is temporarily unavailable.
                let _ = ledger
                    .cancelPreparedGatewayAttempt(&id, "gateway.waitDropped", now())
                    .await;
            });
        }
    }
}
impl DispatchGrant {
    fn check(
        &self,
        target: &GatewayTargetIdentity,
        digest: &str,
        inputDigest: &str,
        owner: Option<InferenceOwner<'_>>,
    ) -> Result<()> {
        if &self.attempt.decision.target != target
            || self.digest != digest
            || self.inputDigest != inputDigest
            || self.scope != scope(owner)
        {
            return Err(invalid(
                "Dispatch grant does not belong to this prepared request",
            ));
        }
        Ok(())
    }
    fn response(&self, payload: Value, usage: GatewayUsage) -> Result<AcceptedResponse> {
        let settlement = GatewaySettlement {
            operationId: format!(
                "dispatch:{}",
                ArmillaryCore::digest(self.attempt.attemptId.as_bytes())
            ),
            attemptId: self.attempt.attemptId.clone(),
            state: "settled".into(),
            dispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            costs: ArmillaryCore::Gateway::Accounting::attemptEstimate(&self.attempt, &usage)?,
            usage,
            resultDigest: Some(responseDigest(&payload)?),
            errorCode: None,
            settledAtUnixMs: now(),
        };
        Ok(AcceptedResponse {
            settlement,
            payload,
        })
    }
    async fn accept(&self, payload: Value, usage: GatewayUsage) -> Result<()> {
        let response = self.response(payload, usage)?;
        let settlement = &response.settlement;
        self.ledger.acceptGatewayResponse(&response).await?;
        if self.attempt.executionBudget.is_none()
            && self.attempt.workflowBudget.is_none()
            && self.attempt.selectorBudget.is_none()
        {
            self.ledger.settleGatewayAttempt(settlement).await?;
        }
        Ok(())
    }
    async fn failed(&self, error: &Fault) -> Result<()> {
        self.ledger
            .failGatewayAttempt(
                &self.attempt.attemptId,
                &ArmillaryCore::Gateway::Health::FailureRecord {
                    // A fault without driver evidence is an unknown failure, the kind that is never retried.
                    evidence: error.inference.as_deref().cloned().unwrap_or(
                        ArmillaryCore::Gateway::Health::DriverFailure {
                            kind: ArmillaryCore::Gateway::Health::FailureKind::Unknown,
                            retryAfterMs: None,
                        },
                    ),
                    errorCode: error.code.clone(),
                    atUnixMs: now(),
                },
            )
            .await?;
        Ok(())
    }
}
struct StreamEvents<'a> {
    grant: &'a DispatchGrant,
    downstream: &'a dyn EventSink,
    started: tokio::sync::OnceCell<()>,
    usage: std::sync::Mutex<Option<GatewayUsage>>,
}
#[async_trait]
impl EventSink for StreamEvents<'_> {
    async fn remoteInitial(
        &self,
        initial: &ArmillaryCore::Gateway::Operations::RemoteInitialResponse,
    ) -> Result<()> {
        self.grant
            .ledger
            .checkpointGatewayInitial(&self.grant.attempt.attemptId, initial, now())
            .await
    }
    async fn remoteInitialResponse(
        &self,
        operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        self.grant
            .ledger
            .gatewayInitialResponse(&self.grant.attempt.attemptId, operation)
            .await
    }

    fn supportsRemoteStream(&self) -> bool {
        self.grant.ledger.supportsRemoteStream()
    }
    async fn remoteFrame(
        &self,
        frame: &ArmillaryCore::Gateway::Operations::RemoteStreamFrame,
    ) -> Result<()> {
        self.grant
            .ledger
            .checkpointGatewayFrame(&self.grant.attempt.attemptId, frame, now())
            .await
    }
    async fn remoteFrames(
        &self,
        operation: &ModelOperationResult,
    ) -> Result<Vec<ArmillaryProtocol::NativeStreamEvent>> {
        self.grant
            .ledger
            .gatewayOperationFrames(&self.grant.attempt.attemptId, operation)
            .await
    }

    async fn remoteOperation(&self, operation: &ModelOperationResult) -> Result<()> {
        self.grant
            .ledger
            .checkpointGatewayOperation(&self.grant.attempt.attemptId, operation, now())
            .await
    }
    async fn usage(&self, usage: &GatewayUsage) -> Result<()> {
        ArmillaryCore::Gateway::validateUsage(usage)?;
        self.grant
            .ledger
            .observeGatewayUsage(&self.grant.attempt.attemptId, usage)
            .await?;
        *self
            .usage
            .lock()
            .map_err(|_| invalid("Usage state is unavailable"))? = Some(usage.clone());
        self.downstream.usage(usage).await
    }
    async fn emit(&self, kind: &str, value: Value) -> Result<()> {
        if kind.starts_with("model.") && self.grant.attempt.state != GatewayAttemptState::Uncertain
        {
            self.started
                .get_or_try_init(|| async {
                    self.grant
                        .ledger
                        .streamGatewayAttempt(&self.grant.attempt.attemptId, now())
                        .await
                })
                .await?;
        }
        self.downstream.emit(kind, value).await
    }
}
impl PreparedModel {
    pub async fn grant(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
        phase: ModelPhase,
    ) -> Result<DispatchGrant> {
        self.grantChecked(ledger, attemptId, phase, None).await
    }
    pub async fn grantFor(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
        phase: ModelPhase,
        authority: &DispatchAuthority,
    ) -> Result<DispatchGrant> {
        self.grantChecked(ledger, attemptId, phase, Some(authority))
            .await
    }
    async fn grantChecked(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
        phase: ModelPhase,
        authority: Option<&DispatchAuthority>,
    ) -> Result<DispatchGrant> {
        self.recheck()?;
        if matches!(phase, ModelPhase::Generate) {
            let measurement = self
                .measurement
                .lock()
                .map_err(|_| invalid("Measurement state is unavailable"))?;
            let value = measurement.as_ref().ok_or_else(|| {
                Fault::new(
                    "gateway.measurementRequired",
                    "Measure the prepared request before generation",
                )
            })?;
            ArmillaryCore::Context::requireFit(value)?;
        }
        if matches!(phase, ModelPhase::Generate)
            && self.target.profile.as_deref() == Some("background")
        {
            ledger
                .bindGatewayOperationRequest(
                    attemptId,
                    self.originalRequest
                        .as_ref()
                        .ok_or_else(|| invalid("Original background request is absent"))?,
                )
                .await?;
        }
        let purposes = match phase {
            ModelPhase::Measure => vec![GatewayPurpose::Measure],
            ModelPhase::Generate => vec![GatewayPurpose::Generate, GatewayPurpose::Summarize],
        };
        grant(
            ledger,
            attemptId,
            Request {
                authority,
                target: &self.target,
                digest: &self.check.digest,
                inputDigest: &self.inputDigest,
                owner: Some(self.scope.owner()),
                instance: self.scope.inference().instance,
                policy: &self.policy,
                frozen: Some(&self.frozen),
                requirements: &self.requirements,
                cancel: &self.scope.inference().control.cancel,
                scheduler: self.backend.scheduler(),
                purposes: &purposes,
                outputTokens: matches!(phase, ModelPhase::Generate)
                    .then_some(self.check.outputTokens),
            },
        )
        .await
    }
    pub async fn measure(&self, grant: DispatchGrant) -> Result<ContextMeasurement> {
        grant.check(
            &self.target,
            &self.check.digest,
            &self.inputDigest,
            Some(self.scope.owner()),
        )?;
        if grant.purpose != GatewayPurpose::Measure {
            return Err(invalid(
                "Measurement requires its own attributed dispatch grant",
            ));
        }
        let result = async {
            grant
                .ledger
                .checkGatewayDispatch(&grant.attempt.attemptId)
                .await?;
            self.recheck()?;
            let value = self
                .backend
                .measureGranted(
                    &grant.permit,
                    &self.scope.inference(),
                    &self.messages,
                    &self.tools,
                    self.check.outputTokens,
                )
                .await?;
            ValidateDocument("ContextMeasurement", &json!(value)).map_err(invalid)?;
            let binding = self.scope.inference().binding;
            let contextOutput = ArmillaryCore::Context::contextOutputTokens(&value);
            let fit = value
                .inputTokens
                .checked_add(contextOutput)
                .is_some_and(|total| total <= value.effectiveContextTokens);
            if value.binding != version(&binding.id, binding.revision)
                || value.configuredContextTokens != binding.contextTokens
                || value.effectiveContextTokens > binding.contextTokens
                || self
                    .requirements
                    .minimumContextTokens
                    .is_some_and(|minimum| value.effectiveContextTokens < minimum)
                || value.sequenceOutputTokens != self.check.sequenceOutputTokens
                || value.reservedOutputTokens != self.check.outputTokens
                || value.fits != fit
                || value.remainingInputTokens
                    != value
                        .effectiveContextTokens
                        .saturating_sub(value.inputTokens)
                        .saturating_sub(contextOutput)
            {
                return Err(Fault::new(
                    "gateway.measurementMismatch",
                    "Context measurement differs from the selected request or target",
                ));
            }
            Ok((
                value,
                self.backend.measurementUsage(&self.scope.inference())?,
            ))
        }
        .await;
        match result {
            Ok((value, usage)) => {
                grant.accept(json!(value), usage).await?;
                *self
                    .measurement
                    .lock()
                    .map_err(|_| invalid("Measurement state is unavailable"))? =
                    Some(value.clone());
                Ok(value)
            }
            Err(error) => {
                grant.failed(&error).await?;
                Err(error)
            }
        }
    }
    pub async fn generate(
        &self,
        grant: DispatchGrant,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.generateResult(grant, events).await?.intoMessage()
    }
    pub async fn generateResult(
        &self,
        grant: DispatchGrant,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        grant.check(
            &self.target,
            &self.check.digest,
            &self.inputDigest,
            Some(self.scope.owner()),
        )?;
        if !matches!(
            grant.purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        ) {
            return Err(invalid("Generation requires a generation dispatch grant"));
        }
        let sink = StreamEvents {
            grant: &grant,
            downstream: events,
            started: tokio::sync::OnceCell::new(),
            usage: std::sync::Mutex::new(None),
        };
        let result = async {
            grant
                .ledger
                .checkGatewayDispatch(&grant.attempt.attemptId)
                .await?;
            self.recheck()?;
            let output = self
                .backend
                .generateResultMeasuredGranted(
                    &grant.permit,
                    &self.scope.inference(),
                    &self.messages,
                    &self.tools,
                    self.check.outputTokens,
                    &sink,
                )
                .await?;
            output.validate(&self.scope.inference(), self.check.outputTokens)?;
            if let ModelInferenceResult::Operation(operation) = &output.result {
                let saved = grant
                    .ledger
                    .gatewayOperation(&grant.attempt.attemptId)
                    .await?;
                if saved
                    .as_ref()
                    .is_none_or(|saved| &saved.operation != operation)
                {
                    return Err(Fault::new(
                        "model.operationContext",
                        "Driver did not persist its remote operation before returning",
                    ));
                }
            }
            Ok(output)
        }
        .await;
        match result {
            Ok(output) => {
                if matches!(output.result, ModelInferenceResult::Operation(_)) {
                    // Pending creation is evidence only. The original reservation
                    // remains held while the Host retrieves this exact remote ID.
                    return Ok(output);
                }
                let mut usage = sink
                    .usage
                    .lock()
                    .map_err(|_| invalid("Usage state is unavailable"))?
                    .clone()
                    // A driver that reports no usage is charged the estimate of its output.
                    .unwrap_or_else(|| {
                        ArmillaryCore::Gateway::Accounting::estimatedOutput(output.outputTokens)
                    });
                // The output counter of the result remains an estimate if the adapter
                // does not provide that metric through the typed usage channel.
                if let Some(quantity) = usage
                    .quantities
                    .iter_mut()
                    .find(|quantity| quantity.metric == "output" && quantity.quantity.is_none())
                {
                    quantity.quantity = Some(output.outputTokens.to_string());
                    quantity.provenance = GatewayUsageProvenance::Estimated;
                }
                grant.accept(output.receipt(), usage).await?;
                Ok(output)
            }
            Err(error) => {
                grant.failed(&error).await?;
                Err(error)
            }
        }
    }
}
impl PreparedCapability {
    pub async fn grant(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
    ) -> Result<DispatchGrant> {
        self.grantChecked(ledger, attemptId, None).await
    }
    pub async fn grantFor(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
        authority: &DispatchAuthority,
    ) -> Result<DispatchGrant> {
        self.grantChecked(ledger, attemptId, Some(authority)).await
    }
    async fn grantChecked(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        attemptId: &str,
        authority: Option<&DispatchAuthority>,
    ) -> Result<DispatchGrant> {
        self.recheck()?;
        let purpose = match self.resolved.capability.id.as_str() {
            "text.embedding" => GatewayPurpose::Embed,
            "text.rerank" => GatewayPurpose::Rerank,
            _ => GatewayPurpose::Capability,
        };
        grant(
            ledger,
            attemptId,
            Request {
                authority,
                target: &self.target,
                digest: &self.digest,
                inputDigest: &self.inputDigest,
                owner: self.context.as_ref().map(InferenceOwner::Session),
                instance: &self.resolved.instance,
                policy: &self.policy,
                frozen: Some(&self.frozen),
                requirements: &self.requirements,
                cancel: &self.cancel,
                scheduler: self.backend.scheduler(),
                purposes: &[purpose],
                outputTokens: None,
            },
        )
        .await
    }
    pub async fn invoke(&self, grant: DispatchGrant) -> Result<CapabilityOutput> {
        grant.check(
            &self.target,
            &self.digest,
            &self.inputDigest,
            self.context.as_ref().map(InferenceOwner::Session),
        )?;
        let result = async {
            if grant.attempt.remoteCapabilityId.is_some() {
                grant
                    .ledger
                    .checkCapabilityRetrieval(&grant.attempt.attemptId)
                    .await?;
            } else {
                grant
                    .ledger
                    .checkGatewayDispatch(&grant.attempt.attemptId)
                    .await?;
            }
            self.recheck()?;
            self.backend
                .invokeGranted(
                    &grant.permit,
                    self.context.as_ref(),
                    &self.cancel,
                    &self.resolved,
                    &grant.attempt.attemptId,
                    &self.input,
                )
                .await
        }
        .await;
        match result {
            Ok(output) => {
                grant
                    .accept(
                        json!({"data":output.data,"summary":output.summary,"usage":output.usage,"artifacts":output.artifacts}),
                        self.backend.nativeUsage(&self.resolved, &output.usage)?,
                    )
                    .await?;
                Ok(output)
            }
            Err(error) => {
                // A failed poll or download says nothing about whether submission was billed.
                let current = grant
                    .ledger
                    .gatewayAttempt(&grant.attempt.attemptId)
                    .await?;
                if current.state == GatewayAttemptState::Dispatched {
                    if current.remoteCapabilityId.is_some() {
                        grant
                            .failed(&Fault::new(
                                &error.code,
                                "Remote capability outcome needs reconciliation",
                            ))
                            .await?;
                    } else {
                        grant.failed(&error).await?;
                    }
                }

                Err(error)
            }
        }
    }
}
