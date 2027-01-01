//! Dispatch requires both the existing Host resource permit and the durable
//! send marker. Grants are consumed once; recovery reads the saved response.
use crate::{RouteAdmission::*, *};
use ArmillaryServerPorts::{
    CapabilityOutput, EventSink,
    Gateway::Ledger::{AcceptedResponse, DispatchAuthority, ResponseDigest},
    GatewayAdmission, InferenceOwner, ModelOutcome, ModelOutput, RateCharge, ResourcePermit,
    ResourceScheduler,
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
    Ledger: Arc<dyn GatewayLedger>,
    Attempt: GatewayAttempt,
    Permit: ResourcePermit,
    Scheduler: Arc<ResourceScheduler>,
    Digest: String,
    InputDigest: String,
    Scope: String,
    Purpose: GatewayPurpose,
}
fn Now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        // A clock before the epoch reads as zero; ledger timestamps only order events.
        .unwrap_or_default()
        .as_millis() as u64
}
/// The identity of whom a dispatch serves: a Session's execution, a client's
/// call, or nobody for Host and memory work.
fn Scope(Owner: Option<InferenceOwner<'_>>) -> String {
    match Owner {
        None => ArmillaryServerPorts::StableJson::Digest(&None::<()>),
        Some(InferenceOwner::Session(Context)) => ArmillaryServerPorts::StableJson::Digest(&Some(
            (&Context.SessionId, &Context.RunId, &Context.WorkspaceId),
        )),
        Some(InferenceOwner::Call(Call)) => ArmillaryServerPorts::StableJson::Digest(
            &json!({"Call": Call.CallId, "Principal": Call.PrincipalId}),
        ),
    }
}
struct Request<'a> {
    Target: &'a GatewayTargetIdentity,
    Digest: &'a str,
    InputDigest: &'a str,
    Owner: Option<InferenceOwner<'a>>,
    Instance: &'a BackendInstance,
    Policy: &'a GatewayPolicy,
    Frozen: Option<&'a GatewayFrozenTarget>,
    RatePolicy: &'a GatewayInstancePolicy,
    Charge: RateCharge,
    Requirements: &'a GatewayNativeRequirements,
    Cancel: &'a CancellationToken,
    Scheduler: Arc<ResourceScheduler>,
    Purposes: &'a [GatewayPurpose],
    OutputTokens: Option<u64>,
    Authority: Option<&'a DispatchAuthority>,
}
async fn Grant(
    Ledger: Arc<dyn GatewayLedger>,
    Id: &str,
    Request: Request<'_>,
) -> Result<DispatchGrant> {
    let mut Attempt = Ledger.GatewayAttempt(Id).await?;
    let Call = Ledger.GatewayCall(&Attempt.CallId).await?;
    let Retrieving = Call.Spec.Intent.Purpose == GatewayPurpose::Capability
        && Attempt.RemoteCapabilityId.is_some()
        && matches!(
            Attempt.State,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Uncertain
        );
    if !Retrieving && Attempt.State != GatewayAttemptState::Prepared {
        return Err(Fault::New(
            "Gateway.ReplayRequired",
            "Use the saved response or reconcile the dispatched attempt; do not send again",
        ));
    }
    CheckPrepared(&Attempt, &Call, &Request)?;
    let mut Pending = PendingAttempt {
        Ledger: Ledger.clone(),
        Id: Id.into(),
        Armed: !Retrieving,
    };
    let Job = match &Call.Spec.Intent.Owner {
        GatewayCallOwner::Job(Owner) => Some(Owner.JobId.as_str()),
        _ => None,
    };
    let Admission = async {
        // Measuring a prepared request is not another inference. Its measured
        // input is charged once, on generation.
        if Call.Spec.Intent.Purpose == GatewayPurpose::Measure {
            return Request
                .Scheduler
                .AcquireForJob(
                    Job,
                    &Request.Instance.ResourceGroup,
                    Request.Instance.MaxConcurrency,
                    Request.Policy.MaxQueued,
                    Request.Policy.MaxQueueMs,
                    Request.Cancel,
                )
                .await;
        }
        let Interactive = matches!(
            Call.Spec.Intent.Owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Client(_)
        ) && !matches!(
            Call.Spec.Intent.Purpose,
            GatewayPurpose::Summarize | GatewayPurpose::Probe
        );
        Request
            .Scheduler
            .AcquireGateway(GatewayAdmission {
                Job,
                Group: &Request.Instance.ResourceGroup,
                Capacity: Request.Instance.MaxConcurrency,
                Policy: Request.Policy,
                Instance: Request.RatePolicy,
                Principal: Ledger.GatewayPrincipalRate(&Attempt.CallId).await?,
                Charge: if Retrieving {
                    RateCharge::default()
                } else {
                    Request.Charge
                },
                Interactive,
                Cancel: Request.Cancel,
            })
            .await
    }
    .await;
    let mut Permit = match Admission {
        Ok(Permit) => Permit,
        Err(Error) => {
            Pending.Cancel(&Error.Code).await?;
            return Err(Error);
        }
    };
    if Request.Cancel.is_cancelled() {
        Pending.Cancel("Run.Cancelled").await?;
        return Err(Fault::Cancelled());
    }
    // Store rechecks the current worker fence, budget and all quota scopes in
    // the same transaction as the send marker, after waiting for the GPU.
    if Retrieving {
        Ledger.CheckCapabilityRetrieval(Id).await?;
    } else {
        let SentAt = Now();
        match Ledger.DispatchGatewayAttempt(Id, SentAt).await {
            Ok(true) => {
                Pending.Armed = false;
                // Settle using the same marker that the Store and recovery use.
                Attempt.DispatchedAtUnixMs = Some(SentAt);
            }
            Ok(false) => {
                return Err(Fault::New(
                    "Gateway.ReplayRequired",
                    "Another caller already owns this dispatch attempt",
                ));
            }
            Err(Error) => {
                Pending.Cancel(&Error.Code).await?;
                return Err(Error);
            }
        }
    }
    Permit.CommitRate(Id);
    Ok(DispatchGrant {
        Scheduler: Request.Scheduler,
        Ledger,
        Attempt,
        Permit,
        Digest: Request.Digest.into(),
        InputDigest: Request.InputDigest.into(),
        Scope: Scope(Request.Owner),
        Purpose: Call.Spec.Intent.Purpose,
    })
}

/// Checks that a prepared request still matches its durable attempt, its frozen
/// route, the worker authority, its owner and its output reservations.
fn CheckPrepared(
    Attempt: &GatewayAttempt,
    Call: &ArmillaryServerPorts::Gateway::Ledger::CallRecord,
    Request: &Request<'_>,
) -> Result<()> {
    if &Attempt.Decision.Target != Request.Target
        || Call.Spec.Intent.RequestDigest != Request.InputDigest
        || Attempt.EffectiveRequestDigest.as_deref() != Some(Request.Digest)
        || !Request.Purposes.contains(&Call.Spec.Intent.Purpose)
    {
        return Err(Invalid(
            "Prepared native request disagrees with its durable attempt",
        ));
    }
    if let Some(Snapshot) = &Call.Spec.Route
        && (Request.Policy != &Snapshot.Policy
            || Request.Requirements != &Snapshot.Route.Requirements
            || Request
                .Frozen
                .is_none_or(|Frozen| !Snapshot.Targets.contains(Frozen)))
    {
        return Err(Invalid("Prepared admission differs from the frozen route"));
    }
    if let Some(Authority) = Request.Authority {
        if Authority.Owner != Call.Spec.Intent.Owner
            || Authority.Fence != Call.Spec.Intent.ExecutionFence
        {
            return Err(Fault::New(
                "Gateway.ExecutionFence",
                "Worker authority differs from the accepted call",
            ));
        }
    } else if Call.Spec.Intent.ExecutionFence.is_some()
        || !matches!(
            Call.Spec.Intent.Owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Host(_)
        )
    {
        return Err(Fault::New(
            "Gateway.ExecutionFence",
            "Dispatch requires the actual worker authority",
        ));
    }
    if let Some(InferenceOwner::Session(Context)) = Request.Owner
        && Call.WorkspaceId.as_deref() != Some(Context.WorkspaceId.as_str())
    {
        return Err(Fault::New(
            "Gateway.Owner",
            "Prepared request belongs to another workspace",
        ));
    }
    let Owned = match (&Call.Spec.Intent.Owner, Request.Owner) {
        (GatewayCallOwner::Run(Owner), Some(InferenceOwner::Session(Context))) => {
            Owner.SessionId == Context.SessionId && Owner.RunId == Context.RunId
        }
        (GatewayCallOwner::Agent(Owner), Some(InferenceOwner::Session(Context))) => {
            Owner.SessionId == Context.SessionId
        }
        (GatewayCallOwner::Workflow(Owner), Some(InferenceOwner::Session(Context))) => {
            Owner.SessionId == Context.SessionId
        }
        (GatewayCallOwner::Job(Owner), Some(InferenceOwner::Session(Context))) => {
            Owner.SessionId == Context.SessionId
        }
        (GatewayCallOwner::Client(Owner), Some(InferenceOwner::Call(Call))) => {
            Owner.CallId == Call.CallId && Owner.PrincipalId == Call.PrincipalId
        }
        (GatewayCallOwner::Host(Owner), Some(InferenceOwner::Session(Context))) => {
            Owner.SessionId.as_deref() == Some(Context.SessionId.as_str())
                && Context.RunId.is_empty()
        }
        (GatewayCallOwner::Host(Owner), None) => Owner.SessionId.is_none(),
        (GatewayCallOwner::SpaceJob(_), None) => true,
        _ => false,
    };
    if !Owned {
        return Err(Fault::New(
            "Gateway.Owner",
            "Prepared request has a different execution scope",
        ));
    }
    if let Some(Required) = Request.OutputTokens {
        let RequiredAmount: ArmillaryServerPorts::Gateway::Amount::Amount =
            Required.to_string().parse()?;
        for Reservation in &Attempt.Reservations {
            if Reservation.Metric == "Output"
                && Reservation.Unit == "Token"
                && Reservation.Currency.is_none()
                && Reservation
                    .Quantity
                    .parse::<ArmillaryServerPorts::Gateway::Amount::Amount>()?
                    < RequiredAmount
            {
                return Err(Fault::New(
                    "Gateway.QuotaEstimate",
                    "Compiled output allowance exceeds its quota reservation",
                ));
            }
        }
        let Reserved = Attempt
            .ExecutionBudget
            .as_ref()
            .map(|Budget| Budget.ReservedOutputTokens)
            .or_else(|| {
                Attempt
                    .WorkflowBudget
                    .as_ref()
                    .map(|Budget| Budget.ReservedOutputTokens)
            })
            .or_else(|| {
                Attempt
                    .SelectorBudget
                    .as_ref()
                    .map(|Budget| Budget.ReservedOutputTokens)
            });
        if Reserved.is_some_and(|Available| Required > Available) {
            return Err(Fault::New(
                "Gateway.Budget",
                "Compiled output allowance exceeds the journal reservation",
            ));
        }
    }
    Ok(())
}
struct PendingAttempt {
    Ledger: Arc<dyn GatewayLedger>,
    Id: String,
    Armed: bool,
}
impl PendingAttempt {
    async fn Cancel(&mut self, Code: &str) -> Result<()> {
        if !self.Armed {
            return Ok(());
        }
        self.Ledger
            .CancelPreparedGatewayAttempt(&self.Id, Code, Now())
            .await?;
        self.Armed = false;
        Ok(())
    }
}
impl Drop for PendingAttempt {
    fn drop(&mut self) {
        if self.Armed
            && let Ok(Runtime) = tokio::runtime::Handle::try_current()
        {
            let Ledger = self.Ledger.clone();
            let Id = self.Id.clone();
            Runtime.spawn(async move {
                // Exclusive Host recovery performs the same refund if shutdown
                // stops this cleanup or durable storage is temporarily unavailable.
                if Ledger
                    .CancelPreparedGatewayAttempt(&Id, "Gateway.WaitDropped", Now())
                    .await
                    .is_err()
                {
                    eprintln!("Prepared gateway cancellation failed");
                }
            });
        }
    }
}
fn SettleRate(Scheduler: &ResourceScheduler, Attempt: &str, Usage: &GatewayUsage) {
    if let Some(Output) = Usage
        .Quantities
        .iter()
        .find(|Q| {
            Q.Metric == "Output"
                && Q.Unit == "Token"
                && Q.Provenance == GatewayUsageProvenance::Reported
        })
        .and_then(|Q| Q.Quantity.as_deref())
        .and_then(|Q| Q.parse::<u64>().ok())
    {
        Scheduler.SettleRate(Attempt, Output);
    }
}
impl DispatchGrant {
    fn Check(
        &self,
        Target: &GatewayTargetIdentity,
        Digest: &str,
        InputDigest: &str,
        Owner: Option<InferenceOwner<'_>>,
    ) -> Result<()> {
        if &self.Attempt.Decision.Target != Target
            || self.Digest != Digest
            || self.InputDigest != InputDigest
            || self.Scope != Scope(Owner)
        {
            return Err(Invalid(
                "Dispatch grant does not belong to this prepared request",
            ));
        }
        Ok(())
    }
    fn Response(&self, Payload: Value, Usage: GatewayUsage) -> Result<AcceptedResponse> {
        let Settlement = GatewaySettlement {
            OperationId: format!(
                "dispatch:{}",
                ArmillaryServerPorts::Digest(self.Attempt.AttemptId.as_bytes())
            ),
            AttemptId: self.Attempt.AttemptId.clone(),
            State: "Settled".into(),
            DispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            Costs: ArmillaryServerPorts::Gateway::Accounting::AttemptEstimate(
                &self.Attempt,
                &Usage,
            )?,
            Usage,
            ResultDigest: Some(ResponseDigest(&Payload)?),
            ErrorCode: None,
            SettledAtUnixMs: Now(),
        };
        Ok(AcceptedResponse {
            Settlement,
            Payload,
        })
    }
    async fn Accept(&self, Payload: Value, Usage: GatewayUsage) -> Result<()> {
        let Response = self.Response(Payload, Usage)?;
        let Settlement = &Response.Settlement;
        self.Ledger.AcceptGatewayResponse(&Response).await?;
        SettleRate(&self.Scheduler, &self.Attempt.AttemptId, &Settlement.Usage);
        if self.Attempt.ExecutionBudget.is_none()
            && self.Attempt.WorkflowBudget.is_none()
            && self.Attempt.SelectorBudget.is_none()
        {
            self.Ledger.SettleGatewayAttempt(Settlement).await?;
        }
        Ok(())
    }
    async fn Failed(&self, Error: &Fault) -> Result<()> {
        self.Ledger
            .FailGatewayAttempt(
                &self.Attempt.AttemptId,
                &ArmillaryServerPorts::Gateway::Health::FailureRecord {
                    // A fault without driver evidence is an unknown failure, the kind that is never retried.
                    Evidence: Error.Inference.as_deref().map_or_else(
                        || ArmillaryServerPorts::Gateway::Health::DriverFailure {
                            Kind: ArmillaryServerPorts::Gateway::Health::FailureKind::Unknown,
                            RetryAfterMs: None,
                        },
                        Clone::clone,
                    ),
                    ErrorCode: Error.Code.clone(),
                    AtUnixMs: Now(),
                },
            )
            .await?;
        Ok(())
    }
}
struct StreamEvents<'a> {
    Grant: &'a DispatchGrant,
    Downstream: &'a dyn EventSink,
    Started: tokio::sync::OnceCell<()>,
    Usage: std::sync::Mutex<Option<GatewayUsage>>,
}
#[async_trait]
impl EventSink for StreamEvents<'_> {
    fn AttemptId(&self) -> Option<&str> {
        Some(&self.Grant.Attempt.AttemptId)
    }
    fn JournalsOperations(&self) -> bool {
        self.Grant.Attempt.ExecutionBudget.is_some() || self.Grant.Attempt.WorkflowBudget.is_some()
    }
    async fn RemoteInitial(
        &self,
        Initial: &ArmillaryServerPorts::Gateway::Operations::RemoteInitialResponse,
    ) -> Result<()> {
        self.Grant
            .Ledger
            .CheckpointGatewayInitial(&self.Grant.Attempt.AttemptId, Initial, Now())
            .await
    }
    async fn RemoteInitialResponse(
        &self,
        Operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        self.Grant
            .Ledger
            .GatewayInitialResponse(&self.Grant.Attempt.AttemptId, Operation)
            .await
    }

    fn SupportsRemoteStream(&self) -> bool {
        self.Grant.Ledger.SupportsRemoteStream()
    }
    async fn RemoteFrame(
        &self,
        Frame: &ArmillaryServerPorts::Gateway::Operations::RemoteStreamFrame,
    ) -> Result<()> {
        self.Grant
            .Ledger
            .CheckpointGatewayFrame(&self.Grant.Attempt.AttemptId, Frame, Now())
            .await
    }
    async fn RemoteFrames(
        &self,
        Operation: &ModelOperationResult,
    ) -> Result<Vec<ArmillaryProtocol::NativeStreamEvent>> {
        self.Grant
            .Ledger
            .GatewayOperationFrames(&self.Grant.Attempt.AttemptId, Operation)
            .await
    }

    async fn RemoteOperation(&self, Operation: &ModelOperationResult) -> Result<()> {
        self.Grant
            .Ledger
            .CheckpointGatewayOperation(&self.Grant.Attempt.AttemptId, Operation, Now())
            .await
    }
    async fn Usage(&self, Usage: &GatewayUsage) -> Result<()> {
        ArmillaryServerPorts::Gateway::ValidateUsage(Usage)?;
        self.Grant
            .Ledger
            .ObserveGatewayUsage(&self.Grant.Attempt.AttemptId, Usage)
            .await?;
        *self
            .Usage
            .lock()
            .map_err(|_| Invalid("Usage state is unavailable"))? = Some(Usage.clone());
        self.Downstream.Usage(Usage).await
    }
    async fn Emit(&self, Kind: &str, Value: Value) -> Result<()> {
        if Kind.starts_with("Model.") && self.Grant.Attempt.State != GatewayAttemptState::Uncertain
        {
            self.Started
                .get_or_try_init(|| async {
                    self.Grant
                        .Ledger
                        .StreamGatewayAttempt(&self.Grant.Attempt.AttemptId, Now())
                        .await
                })
                .await?;
        }
        self.Downstream.Emit(Kind, Value).await
    }
}
impl PreparedModel {
    pub async fn Grant(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
        Phase: ModelPhase,
    ) -> Result<DispatchGrant> {
        self.GrantChecked(Ledger, AttemptId, Phase, None).await
    }
    pub async fn GrantFor(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
        Phase: ModelPhase,
        Authority: &DispatchAuthority,
    ) -> Result<DispatchGrant> {
        self.GrantChecked(Ledger, AttemptId, Phase, Some(Authority))
            .await
    }
    async fn GrantChecked(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
        Phase: ModelPhase,
        Authority: Option<&DispatchAuthority>,
    ) -> Result<DispatchGrant> {
        self.Recheck()?;
        let mut Charge = RateCharge::default();
        if matches!(Phase, ModelPhase::Generate) {
            let Measurement = self
                .Measurement
                .lock()
                .map_err(|_| Invalid("Measurement state is unavailable"))?;
            let Value = Measurement.as_ref().ok_or_else(|| {
                Fault::New(
                    "Gateway.MeasurementRequired",
                    "Measure the prepared request before generation",
                )
            })?;
            ArmillaryServerPorts::Context::RequireFit(Value)?;
            Charge = RateCharge {
                Input: Value.InputTokens,
                Output: self.Check.OutputTokens,
            };
        }
        if matches!(Phase, ModelPhase::Generate)
            && self.OriginalRequest.is_some()
            && (self.Target.Driver != "Armillary" || Authority.is_some())
        {
            Ledger
                .BindGatewayOperationRequest(
                    AttemptId,
                    self.OriginalRequest
                        .as_ref()
                        .ok_or_else(|| Invalid("Original background request is absent"))?,
                )
                .await?;
        }
        let Purposes = match Phase {
            ModelPhase::Measure => vec![GatewayPurpose::Measure],
            ModelPhase::Generate => vec![GatewayPurpose::Generate, GatewayPurpose::Summarize],
        };
        Grant(
            Ledger,
            AttemptId,
            Request {
                Authority,
                Target: &self.Target,
                Digest: &self.Check.Digest,
                InputDigest: &self.InputDigest,
                Owner: Some(self.Scope.Owner()),
                Instance: self.Scope.Inference().Instance,
                Policy: &self.Policy,
                Frozen: Some(&self.Frozen),
                Requirements: &self.Requirements,
                Cancel: &self.Scope.Inference().Control.Cancel,
                Scheduler: self.Backend.Scheduler(),
                Purposes: &Purposes,
                RatePolicy: InstancePolicy(&self.Frozen),
                Charge,
                OutputTokens: matches!(Phase, ModelPhase::Generate)
                    .then_some(self.Check.OutputTokens),
            },
        )
        .await
    }
    /// Generation relies on these facts, whether the reading is new or kept from this turn.
    fn CheckMeasurement(&self, Value: &ContextMeasurement) -> Result<()> {
        ValidateDocument("ContextMeasurement", &json!(Value)).map_err(Invalid)?;
        let Binding = self.Scope.Inference().Binding;
        let ContextOutput = ArmillaryServerPorts::Context::ContextOutputTokens(Value);
        let Fit = Value
            .InputTokens
            .checked_add(ContextOutput)
            .is_some_and(|Total| Total <= Value.EffectiveContextTokens);
        if Value.Binding != Version(&Binding.Id, Binding.Revision)
            || Value.ConfiguredContextTokens != Binding.ContextTokens
            || Value.EffectiveContextTokens > Binding.ContextTokens
            || self
                .Requirements
                .MinimumContextTokens
                .is_some_and(|Minimum| Value.EffectiveContextTokens < Minimum)
            || Value.SequenceOutputTokens != self.Check.SequenceOutputTokens
            || Value.ReservedOutputTokens != self.Check.OutputTokens
            || Value.Fits != Fit
            || Value.RemainingInputTokens
                != Value
                    .EffectiveContextTokens
                    .saturating_sub(Value.InputTokens)
                    .saturating_sub(ContextOutput)
        {
            return Err(Fault::New(
                "Gateway.MeasurementMismatch",
                "Context measurement differs from the selected request or target",
            ));
        }
        Ok(())
    }
    /// Accepts a reading already made for this exact target and effective request.
    pub fn AcceptReading(&self, Reading: &ArmillaryServerPorts::Context::Reading) -> Result<bool> {
        if Reading.Target != self.Target || Reading.EffectiveRequestDigest != self.Check.Digest {
            return Ok(false);
        }
        self.CheckMeasurement(&Reading.Measurement)?;
        *self
            .Measurement
            .lock()
            .map_err(|_| Invalid("Measurement state is unavailable"))? =
            Some(Reading.Measurement.clone());
        Ok(true)
    }
    pub async fn Measure(&self, Grant: DispatchGrant) -> Result<ContextMeasurement> {
        Grant.Check(
            &self.Target,
            &self.Check.Digest,
            &self.InputDigest,
            Some(self.Scope.Owner()),
        )?;
        if Grant.Purpose != GatewayPurpose::Measure {
            return Err(Invalid(
                "Measurement requires its own attributed dispatch grant",
            ));
        }
        let Result = async {
            Grant
                .Ledger
                .CheckGatewayDispatch(&Grant.Attempt.AttemptId)
                .await?;
            self.Recheck()?;
            let Value = self
                .Backend
                .MeasureGranted(
                    &Grant.Permit,
                    &self.Scope.Inference(),
                    &self.Messages,
                    &self.Tools,
                    self.Check.OutputTokens,
                )
                .await?;
            self.CheckMeasurement(&Value)?;
            Ok((
                Value,
                self.Backend.MeasurementUsage(&self.Scope.Inference())?,
            ))
        }
        .await;
        match Result {
            Ok((Value, Usage)) => {
                Grant.Accept(json!(Value), Usage).await?;
                *self
                    .Measurement
                    .lock()
                    .map_err(|_| Invalid("Measurement state is unavailable"))? =
                    Some(Value.clone());
                Ok(Value)
            }
            Err(Error) => {
                Grant.Failed(&Error).await?;
                Err(Error)
            }
        }
    }
    pub async fn Generate(
        &self,
        Grant: DispatchGrant,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.GenerateResult(Grant, Events).await?.IntoMessage()
    }
    pub async fn GenerateResult(
        &self,
        Grant: DispatchGrant,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        Grant.Check(
            &self.Target,
            &self.Check.Digest,
            &self.InputDigest,
            Some(self.Scope.Owner()),
        )?;
        if !matches!(
            Grant.Purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        ) {
            return Err(Invalid("Generation requires a generation dispatch grant"));
        }
        let Sink = StreamEvents {
            Grant: &Grant,
            Downstream: Events,
            Started: tokio::sync::OnceCell::new(),
            Usage: std::sync::Mutex::new(None),
        };
        let Result = async {
            Grant
                .Ledger
                .CheckGatewayDispatch(&Grant.Attempt.AttemptId)
                .await?;
            self.Recheck()?;
            let Output = self
                .Backend
                .GenerateResultMeasuredGranted(
                    &Grant.Permit,
                    &self.Scope.Inference(),
                    &self.Messages,
                    &self.Tools,
                    self.Check.OutputTokens,
                    &Sink,
                )
                .await?;
            Output.Validate(&self.Scope.Inference(), self.Check.OutputTokens)?;
            if let ModelInferenceResult::Operation(Operation) = &Output.Result {
                let Saved = Grant
                    .Ledger
                    .GatewayOperation(&Grant.Attempt.AttemptId)
                    .await?;
                if Saved
                    .as_ref()
                    .is_none_or(|Saved| &Saved.Operation != Operation)
                {
                    return Err(Fault::New(
                        "Model.OperationContext",
                        "Driver did not persist its remote operation before returning",
                    ));
                }
            }
            Ok(Output)
        }
        .await;
        match Result {
            Ok(Output) => {
                if matches!(Output.Result, ModelInferenceResult::Operation(_)) {
                    // Pending creation is evidence only. The original reservation
                    // remains held while the Host retrieves this exact remote ID.
                    return Ok(Output);
                }
                let mut Usage = // A driver that reports no usage is charged the estimate of its output.
Sink
                    .Usage
                    .lock()
                    .map_err(|_| Invalid("Usage state is unavailable"))?.as_ref().map_or_else(|| {
                        ArmillaryServerPorts::Gateway::Accounting::EstimatedOutput(
                            Output.OutputTokens,
                        )
                    }, Clone::clone);
                // The output counter of the result remains an estimate if the adapter
                // does not provide that metric through the typed usage channel.
                if let Some(Quantity) = Usage
                    .Quantities
                    .iter_mut()
                    .find(|Quantity| Quantity.Metric == "Output" && Quantity.Quantity.is_none())
                {
                    Quantity.Quantity = Some(Output.OutputTokens.to_string());
                    Quantity.Provenance = GatewayUsageProvenance::Estimated;
                }
                Grant.Accept(Output.Receipt(), Usage).await?;
                Ok(Output)
            }
            Err(Error) => {
                Grant.Failed(&Error).await?;
                Err(Error)
            }
        }
    }
}
impl PreparedCapability {
    pub async fn Grant(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
    ) -> Result<DispatchGrant> {
        self.GrantChecked(Ledger, AttemptId, None).await
    }
    pub async fn GrantFor(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
        Authority: &DispatchAuthority,
    ) -> Result<DispatchGrant> {
        self.GrantChecked(Ledger, AttemptId, Some(Authority)).await
    }
    async fn GrantChecked(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        AttemptId: &str,
        Authority: Option<&DispatchAuthority>,
    ) -> Result<DispatchGrant> {
        self.Recheck()?;
        let Purpose = match self.Resolved.Capability.Id.as_str() {
            "Text.Embedding" => GatewayPurpose::Embed,
            "Text.Rerank" => GatewayPurpose::Rerank,
            _ => GatewayPurpose::Capability,
        };
        Grant(
            Ledger,
            AttemptId,
            Request {
                Authority,
                Target: &self.Target,
                Digest: &self.Digest,
                InputDigest: &self.InputDigest,
                Owner: self.Context.as_ref().map(InferenceOwner::Session),
                Instance: &self.Resolved.Instance,
                Policy: &self.Policy,
                Frozen: Some(&self.Frozen),
                Requirements: &self.Requirements,
                Cancel: &self.Cancel,
                Scheduler: self.Backend.Scheduler(),
                Purposes: &[Purpose],
                RatePolicy: InstancePolicy(&self.Frozen),
                Charge: self.Backend.RateCharge(&self.Resolved, &self.Input)?,
                OutputTokens: None,
            },
        )
        .await
    }
    pub async fn Invoke(&self, Grant: DispatchGrant) -> Result<CapabilityOutput> {
        Grant.Check(
            &self.Target,
            &self.Digest,
            &self.InputDigest,
            self.Context.as_ref().map(InferenceOwner::Session),
        )?;
        let Result = async {
            if Grant.Attempt.RemoteCapabilityId.is_some() {
                Grant
                    .Ledger
                    .CheckCapabilityRetrieval(&Grant.Attempt.AttemptId)
                    .await?;
            } else {
                Grant
                    .Ledger
                    .CheckGatewayDispatch(&Grant.Attempt.AttemptId)
                    .await?;
            }
            self.Recheck()?;
            self.Backend
                .InvokeGranted(
                    &Grant.Permit,
                    self.Context.as_ref(),
                    &self.Cancel,
                    &self.Resolved,
                    &Grant.Attempt.AttemptId,
                    &self.Input,
                )
                .await
        }
        .await;
        match Result {
            Ok(Output) => {
                Grant
                    .Accept(
                        json!({"Data":Output.Data,"Summary":Output.Summary,"Usage":Output.Usage,"Artifacts":Output.Artifacts}),
                        self.Backend.NativeUsage(&self.Resolved, &Output.Usage)?,
                    )
                    .await?;
                Ok(Output)
            }
            Err(Error) => {
                // A failed poll or download says nothing about whether submission was billed.
                let Current = Grant
                    .Ledger
                    .GatewayAttempt(&Grant.Attempt.AttemptId)
                    .await?;
                if Current.State == GatewayAttemptState::Dispatched {
                    if Current.RemoteCapabilityId.is_some() {
                        Grant
                            .Failed(&Fault::New(
                                &Error.Code,
                                "Remote capability outcome needs reconciliation",
                            ))
                            .await?;
                    } else {
                        Grant.Failed(&Error).await?;
                    }
                }

                Err(Error)
            }
        }
    }
}
