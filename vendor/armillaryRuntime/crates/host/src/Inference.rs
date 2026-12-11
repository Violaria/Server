//! Existing Session targets enter the gateway without acquiring an implicit pool.
use crate::*;
use ArmillaryCore::{
    EventSink,
    Gateway::{Dispatch::ModelDispatch, GatewayConfigurationStore, Ledger::*},
    Inference::ModelRequest,
    Journal, LanguageModel, ModelOutcome, ModelOutput, SamplingKind, SamplingReservation,
};
use ArmillaryGateway::{
    Dispatch::ModelPhase,
    RouteAdmission::{ModelInput, PreparedModel},
};
use async_trait::async_trait;

mod Calls;
mod Candidates;
mod Operations;
mod Selection;
mod Selector;

pub(crate) struct GovernedModel {
    Store: Store,
    Drivers: Arc<ModelDrivers>,
}
impl GovernedModel {
    pub fn New(Store: Store, Drivers: Arc<ModelDrivers>) -> Arc<Self> {
        Arc::new(Self { Store, Drivers })
    }
    async fn Prepare(
        &self,
        Request: ModelRequest<'_>,
    ) -> Result<(PreparedModel, Option<VersionRef>)> {
        let Selected = Request.Context.GatewaySelection.as_ref().ok_or_else(|| {
            Fault::New(
                "Gateway.SelectionRequired",
                "Select a configured route before model dispatch",
            )
        })?;
        let Choice = Selected
            .Choice
            .as_ref()
            .ok_or_else(|| Fault::New("Gateway.SelectionPending", "Model choice is not frozen"))?;
        let Target = Selected
            .Intent
            .Route
            .Targets
            .iter()
            .find(|Target| ArmillaryGateway::TargetIdentity(Target) == Choice.Target)
            .ok_or_else(|| Fault::New("Gateway.SelectionTarget", "Selected target missing"))?;
        let GatewayFrozenTarget::Model(Target) = Target else {
            return Err(Fault::New(
                "Gateway.SelectionTarget",
                "Expected model target",
            ));
        };
        let Policy = &Target.InstancePolicy;
        Ok((
            PreparedModel::Admit(
                self.Drivers.clone(),
                Target,
                &Selected.Intent.Route.Policy,
                &Selected.Intent.Route.Route.Requirements,
                ModelInput {
                    Owner: ArmillaryCore::InferenceOwner::Session(Request.Context),
                    Messages: Request.Messages,
                    Tools: Request.Tools,
                    Remaining: Request.RemainingTokens,
                },
            )?,
            Some(VersionRef {
                Id: Policy.Id.clone(),
                Revision: Policy.Revision,
            }),
        ))
    }
    async fn Admit(
        &self,
        Prepared: &PreparedModel,
        Policy: Option<VersionRef>,
        Authority: &DispatchAuthority,
        Operation: Operation<'_>,
    ) -> Result<GatewayAttempt> {
        let Now = Now();
        let Consumer = match &Authority.Owner {
            GatewayCallOwner::Run(_) => "Deferent",
            GatewayCallOwner::Agent(_) => "Epicycle",
            GatewayCallOwner::Workflow(_) => "Escapement",
            GatewayCallOwner::Client(_) => "Client",
            _ => {
                return Err(Fault::New(
                    "Gateway.Owner",
                    "Journal inference requires an execution owner",
                ));
            }
        };
        let Suffix = if matches!(
            Operation.Execution,
            Some(ExecutionReservation::Selector { .. })
        ) {
            "Select"
        } else {
            match Operation.Purpose {
                GatewayPurpose::Measure => "Measure",
                GatewayPurpose::Summarize => "Summarize",
                _ => "Generate",
            }
        };
        let Selected = Prepared.ModelSelection();
        let mut Spec = CallSpec {
            SelectionId: Selected.map(|Selected| Selected.Intent.Id.clone()),
            Intent: GatewayCallIntent {
                CallId: Operation.Id.into(),
                Owner: Authority.Owner.clone(),
                Consumer: format!("{Consumer}.{Suffix}"),
                Purpose: Operation.Purpose.clone(),
                RequestDigest: Prepared.RequestDigest().into(),
                CreatedAtUnixMs: Now,
                ExecutionFence: Authority.Fence.clone(),
            },
            Route: Selected.map(|Selected| Selected.Intent.Route.clone()),
            FixedTarget: Selected.is_none().then(|| Prepared.Target().clone()),
        };
        match self.Store.GatewayCall(Operation.Id).await {
            Ok(Prior) => Spec.Intent.CreatedAtUnixMs = Prior.Spec.Intent.CreatedAtUnixMs,
            Err(Error) if Error.Code == "Gateway.CallMissing" => {}
            Err(Error) => return Err(Error),
        }
        self.Store.AcceptGatewayCall(&Spec).await?;
        let AttemptId = format!("{}:1", Operation.Id);
        if let Some(Prior) = self.Store.LatestGatewayAttempt(Operation.Id).await? {
            if Prior.State != GatewayAttemptState::Prepared {
                return Err(Fault::New(
                    "Gateway.ReplayRequired",
                    "Accepted or uncertain inference must be reconciled, never resent",
                ));
            }
            return Ok(Prior);
        }
        let Decision = GatewayRouteDecision {
            SelectionId: Spec.SelectionId.clone(),
            CallId: Operation.Id.into(),
            AttemptId,
            Consumer: Spec.Intent.Consumer,
            Route: Selected.map(|Selected| {
                ArmillaryCore::Gateway::Snapshot::Version(
                    &Selected.Intent.Route.Route.Id,
                    Selected.Intent.Route.Route.Revision,
                )
            }),
            Policy: Selected.map(|Selected| {
                ArmillaryCore::Gateway::Snapshot::Version(
                    &Selected.Intent.Route.Policy.Id,
                    Selected.Intent.Route.Policy.Revision,
                )
            }),
            Target: Prepared.Target().clone(),
            InstancePolicy: Policy,
            SelectionOrdinal: Selected.map_or(0, |Selected| Selected.Ordinal),
            Candidates: Selected
                .map(|Selection| {
                    Selection
                        .Choice
                        .as_ref()
                        .expect("frozen choice")
                        .Candidates
                        .clone()
                })
                // A call without a selection has exactly its fixed target as candidate.
                .unwrap_or_else(|| {
                    vec![GatewayCandidateDecision {
                        CandidateId: "fixed".into(),
                        State: GatewayCandidateState::Selected,
                        Reason: None,
                    }]
                }),
            DecidedAtUnixMs: Now,
        };
        let mut Estimates = Vec::new();
        for Group in self.Store.GatewayQuotaRequirements(&Decision).await? {
            for Limit in &Group.Limits {
                // Storage bounds cost limits at the prices it pins for the attempt.
                if ArmillaryCore::Gateway::CostQuotas::IsCostLimit(Limit) {
                    continue;
                }
                let Quantity=if Limit.Currency.is_none() && Limit.Unit=="Token" && ["Input","Output"].contains(&Limit.Metric.as_str()) {
                    if Operation.Purpose==GatewayPurpose::Measure {
                        Operation.MeasurementUsage.Quantities.iter().find(|Quantity|Quantity.Metric==Limit.Metric && Quantity.Unit==Limit.Unit && Quantity.Provenance==GatewayUsageProvenance::Reported).and_then(|Quantity|Quantity.Quantity.clone())
                    } else { Some(if Limit.Metric=="Output" {Operation.OutputLimit} else {Operation.ContextLimit}.to_string()) }
                } else {None}.ok_or_else(||Fault::New("Gateway.QuotaEstimateUnavailable","This native operation has no conservative bound for a required quota metric").Param("Metric",Limit.Metric.clone()).Param("Unit",Limit.Unit.clone()))?;
                Estimates.push(QuotaEstimate {
                    Group: VersionRef {
                        Id: Group.Id.clone(),
                        Revision: Group.Revision,
                    },
                    LimitId: Limit.Id.clone(),
                    Quantity,
                });
            }
        }
        self.Store
            .PrepareGatewayAttempt(&Admission {
                Decision,
                EffectiveRequestDigest: Some(Prepared.EffectiveRequestDigest().into()),
                Estimates,
                Bound: Some(if Operation.Purpose == GatewayPurpose::Measure {
                    ArmillaryCore::Gateway::Ledger::CostBound::default()
                } else {
                    ArmillaryCore::Gateway::Ledger::CostBound {
                        InputTokens: Operation.ContextLimit,
                        OutputTokens: Operation.OutputLimit,
                        Requests: Prepared.ProviderToolUses(),
                        ..Default::default()
                    }
                }),
                Execution: Operation.Execution,
            })
            .await
    }
    async fn Measure(
        &self,
        Request: ModelRequest<'_>,
        Prepared: &PreparedModel,
        Policy: Option<VersionRef>,
        Authority: &DispatchAuthority,
    ) -> Result<ContextMeasurement> {
        let MeasurementUsage = self
            .Drivers
            .MeasurementUsage(&Request.Context.Inference())?;
        let Id = format!("measure:{}", ArmillaryCore::Id());
        let Attempt = self
            .Admit(
                Prepared,
                Policy,
                Authority,
                Operation {
                    Id: &Id,
                    Purpose: GatewayPurpose::Measure,
                    Execution: None,
                    OutputLimit: 0,
                    ContextLimit: Request.Context.Snapshot.Binding.ContextTokens,
                    MeasurementUsage: &MeasurementUsage,
                },
            )
            .await?;
        let Grant = Prepared
            .GrantFor(
                Arc::new(self.Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Measure,
                Authority,
            )
            .await?;
        Prepared.Measure(Grant).await
    }
}
struct Operation<'a> {
    Id: &'a str,
    Purpose: GatewayPurpose,
    Execution: Option<ExecutionReservation>,
    OutputLimit: u64,
    ContextLimit: u64,
    MeasurementUsage: &'a GatewayUsage,
}
pub(crate) fn Now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; ledger timestamps only order events.
        .unwrap_or_default()
        .as_millis() as u64
}
#[async_trait]
impl LanguageModel for GovernedModel {
    async fn SelectOwned(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn Journal,
        Slot: &str,
    ) -> Result<SessionContext> {
        self.Select(Request, Journal, Slot).await
    }
    async fn Generate(
        &self,
        _Context: &SessionContext,
        _Messages: &[Message],
        _Tools: &[ArmillaryCore::ToolSpec],
        _Remaining: u64,
        _Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        Err(Fault::New(
            "Gateway.OwnerRequired",
            "Inference must carry its journal and sampling reservation",
        ))
    }
    async fn MeasureOwned(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn Journal,
    ) -> Result<ContextMeasurement> {
        let Authority = Journal.InferenceAuthority()?;
        let (Prepared, Policy) = self.Prepare(Request).await?;
        self.Measure(Request, &Prepared, Policy, &Authority).await
    }
    async fn GenerateOwned(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn Journal,
        Reservation: &SamplingReservation,
        Kind: SamplingKind,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let Outcome = self
            .GenerateResultOwned(Request, Journal, Reservation, Kind, Events)
            .await?;
        self.ResolveCandidates(Request, Journal, Reservation, Outcome)
            .await
    }
    async fn GenerateResultOwned(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn Journal,
        Reservation: &SamplingReservation,
        Kind: SamplingKind,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Authority = Journal.InferenceAuthority()?;
        let Execution = Journal.InferenceReservation(Reservation).await?;
        let Id = format!(
            "sampling:{}",
            ArmillaryCore::StableJson::Digest(&json!([Authority.Owner, Reservation.Id]))
        );
        let AttemptId = format!("{Id}:1");
        if self.Store.GatewayOperation(&AttemptId).await?.is_some() {
            return self
                .ResumeOperation(Request.Context, Journal, &Execution, &AttemptId, Events)
                .await;
        }
        let (Prepared, Policy) = self.Prepare(Request).await?;
        if let Some(Response) = self.Store.GatewayResponse(&AttemptId).await? {
            let Call = self.Store.GatewayCall(&Id).await?;
            let Attempt = self.Store.GatewayAttempt(&AttemptId).await?;
            let SameBudget = match &Execution {
                ExecutionReservation::Account(Reservation) => {
                    Attempt.ExecutionBudget.as_ref() == Some(Reservation)
                }
                ExecutionReservation::Workflow(Reservation) => {
                    Attempt.WorkflowBudget.as_ref() == Some(Reservation)
                }
                _ => false,
            };
            if Call.Spec.Intent.Owner != Authority.Owner
                || Call.Spec.Intent.RequestDigest != Prepared.RequestDigest()
                || Attempt.Decision.Target != *Prepared.Target()
                || Attempt.EffectiveRequestDigest.as_deref()
                    != Some(Prepared.EffectiveRequestDigest())
                || !SameBudget
            {
                return Err(Fault::New(
                    "Gateway.ResultConflict",
                    "Saved inference belongs to a different journal request",
                ));
            }
            let Output = ModelOutcome::FromReceipt(&Response.Payload)?;
            Output.Validate(&Request.Context.Inference(), Reservation.Tokens)?;
            return Ok(Output);
        }
        if self
            .Store
            .LatestGatewayAttempt(&Id)
            .await?
            .is_some_and(|Attempt| Attempt.State != GatewayAttemptState::Prepared)
        {
            return Err(Fault::New(
                "Gateway.ReplayRequired",
                "Dispatched inference has no retrievable remote identity; creation cannot be repeated",
            ));
        }
        // Measure this exact prepared request. Meter calls have their own durable
        // attempt and do not consume another sampling turn or GPU permit.
        let Measured = self
            .Measure(Request, &Prepared, Policy.clone(), &Authority)
            .await?;
        let Composition = ArmillaryCore::Context::InputComposition(Request, &Measured.RequestId)?;
        Events
            .Emit(
                ArmillaryCore::Context::InputCompositionEvent,
                json!(Composition),
            )
            .await?;
        let mut Reading = Measured.clone();
        Reading.Compaction = ArmillaryCore::AutomaticCompaction::CompactionReading(
            &Request.Context.Snapshot,
            &Measured,
        );
        Events
            .Emit("Extension.Context.Measured", json!(Reading))
            .await?;
        ArmillaryCore::Context::RequireFit(&Measured)?;
        let Usage = self
            .Drivers
            .MeasurementUsage(&Request.Context.Inference())?;
        let Attempt = self
            .Admit(
                &Prepared,
                Policy,
                &Authority,
                Operation {
                    Id: &Id,
                    Purpose: if Kind == SamplingKind::Main {
                        GatewayPurpose::Generate
                    } else {
                        GatewayPurpose::Summarize
                    },
                    Execution: Some(Execution),
                    OutputLimit: Measured.ReservedOutputTokens,
                    ContextLimit: Measured.EffectiveContextTokens,
                    MeasurementUsage: &Usage,
                },
            )
            .await?;
        let Grant = Prepared
            .GrantFor(
                Arc::new(self.Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Generate,
                &Authority,
            )
            .await?;
        let Outcome = Prepared.GenerateResult(Grant, Events).await?;
        if matches!(Outcome.Result, ModelInferenceResult::Operation(_)) {
            self.PollOperation(
                &Prepared,
                Request.Context,
                Journal,
                &Attempt.AttemptId,
                Events,
            )
            .await
        } else {
            Ok(Outcome)
        }
    }
}
