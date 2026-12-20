//! The Model API: Routes as client-callable models, and calls to them. A call
//! chooses its candidate when it is accepted, runs once through the gateway
//! as a call owned by its principal, and records its outcome.
use super::*;
use ArmillaryGateway::{
    DecisionContext, ResolveRoute,
    RouteAdmission::{AdmitModelRoute, ModelInput},
    RouteSelector, SelectTarget, TargetIdentity,
};
use ArmillaryServerPorts::{
    CallContext, ModelControls,
    Principals::{Caller, Resource},
};
use ArmillaryStore::ModelCallSettlement;

use crate::Inference::Now;
mod Images;

fn Unavailable(Model: &str) -> Fault {
    Fault::New(
        "Model.Unavailable",
        "The model is disabled or has no admissible candidate",
    )
    .Param("Model", Model)
}

/// The model targets of a frozen Route.
fn Models(Snapshot: &GatewayRouteSnapshot) -> impl Iterator<Item = &GatewayFrozenModelTarget> {
    Snapshot.Targets.iter().filter_map(|Target| match Target {
        GatewayFrozenTarget::Model(Target) => Some(Target),
        GatewayFrozenTarget::Capability(_) => None,
    })
}

/// The client contract of a Route: what every candidate supports.
fn Contract(
    Snapshot: &GatewayRouteSnapshot,
    Inputs: Vec<ModelCallInput>,
    Controls: std::collections::BTreeMap<String, ArmillaryProtocol::ModelControlContract>,
) -> Result<ModelContract> {
    let Bindings: Vec<_> = Models(Snapshot)
        .map(|Target| &Target.Model.Binding)
        .collect();
    let mut Capabilities: Vec<String> = Vec::new();
    if let Some(First) = Bindings.first() {
        Capabilities = First
            .Capabilities
            .iter()
            .filter(|Capability| {
                Bindings
                    .iter()
                    .all(|Binding| Binding.Capabilities.contains(Capability))
            })
            .cloned()
            .collect();
    }
    let Route = &Snapshot.Route;
    let Unavailable = || Unavailable(&Route.Id);
    let ContextTokens = Bindings
        .iter()
        .map(|Binding| Binding.ContextTokens)
        .min()
        .ok_or_else(Unavailable)?;
    let MaxOutputTokens = Bindings
        .iter()
        .map(|Binding| Binding.MaxOutputTokens)
        .min()
        .ok_or_else(Unavailable)?;
    Ok(ModelContract {
        Terms: None,
        Model: Route.Id.clone(),
        Revision: Route.Revision,
        Aliases: Route.Aliases.clone(),
        Enabled: Route.Enabled,
        Capabilities,
        ContextTokens,
        MaxOutputTokens,
        Inputs,
        ControlsDigest: ArmillaryServerPorts::StableJson::Digest(&Controls),
        Controls,
    })
}

fn Message(CallId: &str, Index: usize, Value: &ModelCallMessage) -> Message {
    Message {
        Id: format!("{CallId}:{Index}"),
        Role: Value.Role.clone(),
        Blocks: Value.Blocks.clone(),
        Source: None,
        Skill: None,
        Native: None,
    }
}

fn Tool(Value: &ModelCallTool) -> ArmillaryServerPorts::ToolSpec {
    ArmillaryServerPorts::ToolSpec {
        Freeform: None,
        Name: Value.Name.clone(),
        Description: Value.Description.clone(),
        InputSchema: Value.InputSchema.clone(),
        OutputSchema: json!({}),
        SideEffect: SideEffect::None,
        ImplementationDigest: ArmillaryServerPorts::StableJson::Digest(Value),
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
            "Client.Function",
            ToolApprovalKind::Never,
            ToolScope::Main,
        ),
    }
}

impl GatewayService {
    /// A Route by ID or alias, optionally pinned as `name@revision`.
    async fn ModelRoute(&self, Model: &str) -> Result<GatewayRoute> {
        let Missing = || Fault::New("Model.NotFound", "No such model").Param("Model", Model);
        // A route that exists and is switched off reads as disabled, not absent.
        let Unresolved = |Error: Fault| {
            if Error.Code == "Gateway.RouteDisabled" {
                Fault::New("Model.Disabled", "The model's route is switched off")
                    .Param("Model", Model)
            } else {
                Missing()
            }
        };
        let (Name, Revision) = match Model.split_once('@') {
            Some((Name, Revision)) => (Name, Some(Revision.parse::<u64>().map_err(|_| Missing())?)),
            None => (Model, None),
        };
        let Named = ResolveRoute(&self.Store, Some(RouteSelector::Name(Name)), "Client", None)
            .await
            .map_err(Unresolved)?
            .Route;
        match Revision {
            None => Ok(Named),
            Some(Revision) => {
                let Pinned = VersionRef {
                    Id: Named.Id.clone(),
                    Revision,
                };
                Ok(ResolveRoute(
                    &self.Store,
                    Some(RouteSelector::Revision(&Pinned)),
                    "Client",
                    None,
                )
                .await
                .map_err(Unresolved)?
                .Route)
            }
        }
    }

    /// A Route the caller may call, by ID or alias; any other reads as absent.
    async fn GrantedRoute(&self, Caller: &Caller, Model: &str) -> Result<GatewayRoute> {
        let Route = match self.ModelRoute(Model).await {
            // Only a caller allowed the route learns that it is switched off.
            Err(Error) if Error.Code == "Model.Disabled" => {
                use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
                let Name = Model.split_once('@').map_or(Model, |(Name, _)| Name);
                let Route = self.Store.GatewayRouteNamed(Name).await?;
                Caller.Require(Resource::Models, &Route.Id, || {
                    Fault::New("Model.NotFound", "No such model").Param("Model", Model)
                })?;
                return Err(Error);
            }
            Other => Other?,
        };
        Caller.Require(Resource::Models, &Route.Id, || {
            Fault::New("Model.NotFound", "No such model").Param("Model", Model)
        })?;
        Ok(Route)
    }

    /// The contract of one client-callable model.
    pub async fn Model(&self, Caller: &Caller, Model: &str) -> Result<ModelContract> {
        let Route = self.GrantedRoute(Caller, Model).await?;
        let Snapshot = self.Configuration.FreezeRoute(Route).await?;
        let mut Result = Contract(
            &Snapshot,
            self.CallInputs(&Snapshot)?,
            self.Configuration.RouteControls(&Snapshot),
        )?;
        Result.Terms = Some(self.Store.ModelTerms(&Snapshot, Now()).await?);
        Ok(Result)
    }

    /// Client-callable models, by Route ID, after the cursor of a previous page.
    pub async fn Models(&self, Caller: &Caller, After: Option<&str>) -> Result<ModelList> {
        use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
        let Page = self
            .Store
            .GatewayConfigurations(&GatewayConfigListRequest {
                Kind: ArmillaryServerPorts::Gateway::Kinds::Routes.into(),
                Limit: ArmillaryProtocol::LimitListPage,
                AfterId: After.map(Into::into),
            })
            .await?;
        let mut Items = Vec::new();
        for Item in Page.Items {
            let GatewayConfiguration::Routes(Route) = Item else {
                continue;
            };
            if !Caller.Allows(Resource::Models, &Route.Value.Id) {
                continue;
            }
            // A Route that names a capability is not a client model.
            if let Ok(Snapshot) = self.Configuration.FreezeRoute(Route.Value).await {
                Items.push(Contract(
                    &Snapshot,
                    self.CallInputs(&Snapshot)?,
                    self.Configuration.RouteControls(&Snapshot),
                )?);
            }
        }
        Ok(ModelList {
            Items,
            Next: Page.NextId,
        })
    }

    /// Accepts a call of `principal` and starts it. The candidate is chosen
    /// here and recorded with the call; a repeated key returns the call. A
    /// continuation keeps the Route revision and candidate of the call it
    /// follows and fails rather than switching when that candidate is out.
    pub async fn CreateModelCall(
        self: &Arc<Self>,
        Caller: &Caller,
        Model: &str,
        Key: &str,
        Request: ModelCallRequest,
    ) -> Result<ModelCall> {
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        if !Caller.HasScope(&Scope::CallsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Submitting a model call requires calls:write",
            ));
        }
        let Principal = Caller.Owner();
        if let Some(Existing) = self
            .Store
            .ModelCallByKey(Principal, Key, &Request, Model)
            .await?
        {
            Caller.Require(Resource::Models, &Existing.Model.Route.Id, || {
                Fault::New("Call.NotFound", "Model call does not exist")
            })?;
            return Ok(Existing);
        }
        if Request
            .OutputSchema
            .as_ref()
            .is_some_and(|Schema| !Schema.is_object())
        {
            return Err(Fault::New(
                "Request.Invalid",
                "outputSchema must be a JSON Schema object",
            ));
        }
        let Lineage = match &Request.After {
            Some(After) => {
                self.ModelCall(Caller, After).await?;
                self.Store.ModelCallLineage(Principal, After).await?
            }
            None => Vec::new(),
        };
        let Route = self.GrantedRoute(Caller, Model).await?;
        if !Route.Enabled {
            return Err(Unavailable(Model));
        }
        let Snapshot = match Lineage.last() {
            Some(Last) if Last.Target.Route.Id != Route.Id => {
                return Err(Fault::New(
                    "Call.ContinuationModel",
                    "A continuation calls the model of the call it follows",
                ));
            }
            Some(Last) => self.FrozenRoute(&Last.Target.Route).await?,
            None => self.Configuration.FreezeRoute(Route).await?,
        };
        let Seen = Contract(
            &Snapshot,
            self.CallInputs(&Snapshot)?,
            self.Configuration.RouteControls(&Snapshot),
        )?;
        if Request
            .ExpectedRevision
            .is_some_and(|Revision| Revision != Seen.Revision)
        {
            return Err(Fault::New(
                "Call.ContractChanged",
                "Probe the remote model again before calling this revision",
            ));
        }
        if Request.OutputSchema.is_some() && !Seen.Inputs.contains(&ModelCallInput::OutputSchema) {
            return Err(Fault::New(
                "Call.InputUnsupported",
                "The model does not accept an output schema",
            )
            .Param("Input", "OutputSchema"));
        }
        Images::Check(&Request, &Seen, false)?;
        let Remaining = AdmittedOutput(&Request, &Seen)?;
        let CallId = format!("call_{}", ArmillaryServerPorts::Id());
        let First = Models(&Snapshot).next().ok_or_else(|| Unavailable(Model))?;
        if let Some(Controls) = &Request.Controls {
            ModelControls::ValidateOffered(&Seen.Controls, Controls)?;
        }
        let Base = CallContext(
            Principal,
            &CallId,
            &First.Model,
            &Request,
            &Lineage,
            Arc::new(Control::default()),
        );
        let Messages = History(&Lineage, &CallId, &Request);
        let Tools: Vec<_> = Request.Tools.iter().flatten().map(Tool).collect();
        let mut Pool = AdmitModelRoute(
            self.Driver.clone(),
            &Snapshot,
            ModelInput {
                Owner: ArmillaryServerPorts::InferenceOwner::Call(&Base),
                Messages: &Messages,
                Tools: &Tools,
                Remaining,
            },
        )?;
        let Timestamp = Now();
        self.Inference
            .ScreenCandidates(&Snapshot, &mut Pool.Admissions, Timestamp)
            .await?;
        let Chosen = match Lineage.last() {
            Some(Last) => {
                let Pinned = &Last.Target.Candidate;
                if Pool
                    .Admissions
                    .iter()
                    .any(|Candidate| &Candidate.Id == Pinned && Candidate.Rejection.is_none())
                {
                    Models(&Snapshot).find(|Target| &Target.Id == Pinned)
                } else {
                    None
                }
                .ok_or_else(|| {
                    Fault::New(
                        "Call.ContinuationUnavailable",
                        "The candidate of the continued call is unavailable",
                    )
                    .Param("Candidate", Pinned.clone())
                })?
            }
            None => {
                let Decision = SelectTarget(
                    &Snapshot,
                    &Pool.Admissions,
                    DecisionContext {
                        CallId: &CallId,
                        AttemptId: &CallId,
                        Consumer: "Client.Select",
                        Ordinal: self.Store.NextRouteOrdinal(&Snapshot).await?,
                        NowUnixMs: Timestamp,
                    },
                )
                .map_err(|_| Unavailable(Model))?;
                Models(&Snapshot)
                    .find(|Target| {
                        TargetIdentity(&GatewayFrozenTarget::Model((*Target).clone()))
                            == Decision.Target
                    })
                    .ok_or_else(|| Unavailable(Model))?
            }
        };
        let Target = ModelCallTarget {
            Route: VersionRef {
                Id: Snapshot.Route.Id.clone(),
                Revision: Snapshot.Route.Revision,
            },
            Candidate: Chosen.Id.clone(),
            Recipe: VersionRef {
                Id: Chosen.Model.Binding.Id.clone(),
                Revision: Chosen.Model.Binding.Revision,
            },
            Instance: VersionRef {
                Id: Chosen.Model.Instance.Id.clone(),
                Revision: Chosen.Model.Instance.Revision,
            },
            ProviderModel: Chosen.Model.Binding.ProviderModel.clone(),
        };
        let (Call, Accepted) = self
            .Store
            .AcceptModelCall(&CallId, Caller, Key, Model, &Request, &Target)
            .await?;
        if Accepted {
            self.SpawnModelCall(Call.Id.clone()).await;
        }
        Ok(Call)
    }

    /// Compiles a call's request for every candidate of the model without
    /// inference, reservation or state change. A caller that may read
    /// configuration sees each native request; others see field paths and
    /// sources.
    pub async fn PreviewModelCall(
        &self,
        Caller: &Caller,
        Model: &str,
        Request: ModelCallRequest,
    ) -> Result<ModelCallPreview> {
        let Reveal = Caller.HasScope(&Scope::ConfigurationRead);
        let Principal = Caller.Owner();
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Route = self.GrantedRoute(Caller, Model).await?;
        let Snapshot = self.Configuration.FreezeRoute(Route).await?;
        let Seen = Contract(
            &Snapshot,
            self.CallInputs(&Snapshot)?,
            self.Configuration.RouteControls(&Snapshot),
        )?;
        let Remaining = AdmittedOutput(&Request, &Seen)?;
        Images::Check(&Request, &Seen, true)?;
        let Tools: Vec<_> = Request.Tools.iter().flatten().map(Tool).collect();
        let Unsupported: Vec<_> = Request
            .OutputSchema
            .iter()
            .map(|_| ModelCallInput::OutputSchema)
            .filter(|Input| !Seen.Inputs.contains(Input))
            .collect();
        let mut Candidates = Vec::new();
        for Target in Models(&Snapshot) {
            let Call = CallContext(
                Principal,
                "preview",
                &Target.Model,
                &Request,
                &[],
                Arc::new(Control::default()),
            );
            let (Fields, Conflicts, Compiled) =
                match self
                    .Driver
                    .PreviewRequest(&Call.Inference(), &Tools, Remaining)
                {
                    Ok(Compiled) => (
                        Compiled
                            .Sources
                            .iter()
                            .take(1024)
                            .map(|(Path, Source)| ModelCallPreviewField {
                                Path: Path.clone(),
                                Source: (*Source).into(),
                            })
                            .collect(),
                        Vec::new(),
                        Reveal.then_some(Compiled.Body),
                    ),
                    Err(Fault) => (Vec::new(), vec![Fault.Code], None),
                };
            Candidates.push(ModelCallPreviewCandidate {
                Candidate: Target.Id.clone(),
                Recipe: VersionRef {
                    Id: Target.Model.Binding.Id.clone(),
                    Revision: Target.Model.Binding.Revision,
                },
                Instance: VersionRef {
                    Id: Target.Model.Instance.Id.clone(),
                    Revision: Target.Model.Instance.Revision,
                },
                ProviderModel: Target.Model.Binding.ProviderModel.clone(),
                Request: Compiled,
                Fields,
                Conflicts,
                UnsupportedInputs: Unsupported.clone(),
            });
        }
        Ok(ModelCallPreview { Candidates })
    }

    /// The inputs every model candidate of a Route accepts.
    fn CallInputs(&self, Snapshot: &GatewayRouteSnapshot) -> Result<Vec<ModelCallInput>> {
        let mut Inputs = vec![ModelCallInput::Tools];
        let mut Schema = true;
        for Target in Models(Snapshot).filter(|T| T.Model.Instance.Driver == "Armillary") {
            let Contract: ModelContract =
                serde_json::from_value(Target.Model.Binding.Parameters["Contract"].clone())
                    .map_err(|_| Fault::New("Model.Contract", "Remote contract is invalid"))?;
            Inputs.retain(|Input| Contract.Inputs.contains(Input));
            Schema &= Contract.Inputs.contains(&ModelCallInput::OutputSchema);
        }
        for Target in Models(Snapshot) {
            Schema &= self
                .Driver
                .AcceptsOutputSchema(&Target.Model.Instance.Driver)?;
        }
        if Schema {
            Inputs.push(ModelCallInput::OutputSchema);
        }
        Ok(Inputs)
    }

    /// A Route revision frozen as a call recorded it.
    async fn FrozenRoute(&self, Route: &VersionRef) -> Result<GatewayRouteSnapshot> {
        let Route = ResolveRoute(
            &self.Store,
            Some(RouteSelector::Revision(Route)),
            "Client",
            None,
        )
        .await?
        .Route;
        self.Configuration.FreezeRoute(Route).await
    }

    pub async fn ModelCall(&self, Caller: &Caller, Id: &str) -> Result<ModelCall> {
        let Call = self.Store.ModelCall(Caller.Owner(), Id).await?;
        Caller.Require(Resource::Models, &Call.Model.Route.Id, || {
            Fault::New("Call.NotFound", "Model call does not exist")
        })?;
        Ok(Call)
    }
    pub async fn ModelCalls(
        &self,
        Caller: &Caller,
        After: Option<&str>,
        Limit: u64,
    ) -> Result<ModelCallPage> {
        let Models = match Caller.Access().map(|A| &A.Grants.Models) {
            Some(ArmillaryProtocol::ResourceGrant::Ids(List)) => Some(List.Ids.as_slice()),
            _ => None,
        };
        self.Store
            .GrantedModelCalls(Caller.Owner(), After, Limit, Models)
            .await
    }
    pub async fn ModelCallEvents(
        &self,
        Caller: &Caller,
        Id: &str,
        After: u64,
    ) -> Result<Vec<ModelCallEvent>> {
        self.ModelCall(Caller, Id).await?;
        self.Store.ModelCallEvents(Caller.Owner(), Id, After).await
    }
    /// Live output deltas of a running call of the caller, or nothing when it
    /// is not running in this Gateway.
    pub async fn ModelCallDeltas(
        &self,
        Caller: &Caller,
        Id: &str,
    ) -> Result<Option<tokio::sync::broadcast::Receiver<ModelCallEvent>>> {
        self.ModelCall(Caller, Id).await?;
        Ok(self
            .CallControls
            .lock()
            .await
            .get(Id)
            .map(|Running| Running.Deltas.subscribe()))
    }
    /// A subscription to one call's record; read its events, then wait.
    pub async fn SubscribeModelCall(&self, Id: &str) -> Result<ArmillaryStore::Subscription> {
        self.Store
            .Subscribe(ArmillaryStore::Topic::ModelCall(Id.into()))
            .await
    }

    /// Stops a call: a queued call ends cancelled; a running call's worker is
    /// interrupted and records the outcome its provider confirms.
    pub async fn CancelModelCall(&self, Caller: &Caller, Id: &str) -> Result<ModelCall> {
        let Principal = Caller.Owner();
        let Call = self.ModelCall(Caller, Id).await?;
        match Call.Status {
            ModelCallStatus::Queued => {
                self.Store
                    .SettleModelCall(
                        Id,
                        &ModelCallSettlement {
                            Status: ModelCallStatus::Cancelled,
                            Output: None,
                            StopReason: None,
                            Usage: None,
                            Cost: None,
                            Error: None,
                            Reply: None,
                        },
                    )
                    .await
            }
            ModelCallStatus::Running => {
                if let Some(Running) = self.CallControls.lock().await.get(Id) {
                    Running.Control.Cancel.cancel();
                }
                self.Store.ModelCall(Principal, Id).await
            }
            _ => Ok(Call),
        }
    }

    /// Calls a stopped Host left: a queued call runs now; a running call may
    /// already have reached its provider, so it ends unknown and is never resent.
    pub(crate) fn ResumeModelCalls(self: &Arc<Self>) {
        let Gateway = self.clone();
        let Work = async move {
            for (Id, Status) in Gateway.Store.UnfinishedModelCalls().await? {
                match Status {
                    ModelCallStatus::Queued => Gateway.SpawnModelCall(Id).await,
                    _ => {
                        Gateway
                            .Store
                            .SettleModelCall(
                                &Id,
                                &ModelCallSettlement {
                                    Status: ModelCallStatus::Unknown,
                                    Output: None,
                                    StopReason: None,
                                    Usage: None,
                                    Cost: None,
                                    Error: Some(
                                        Fault::New(
                                            "Call.Interrupted",
                                            "The Host stopped while the call was running",
                                        )
                                        .ErrorInfo(&Id),
                                    ),
                                    Reply: None,
                                },
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        };
        crate::Supervision::Supervise(&self.Tasks, Work, |Exit| async move {
            match Exit {
                Ok(Ok(())) => {}
                Ok(Err(Error)) | Err(Error) => {
                    eprintln!("Unfinished model calls were not resumed: {}", Error.Code)
                }
            }
        });
    }

    pub(crate) async fn SpawnModelCall(self: &Arc<Self>, Id: String) {
        let Control = Arc::new(Control::default());
        let (Deltas, _) = tokio::sync::broadcast::channel(LiveDeltas);
        self.CallControls.lock().await.insert(
            Id.clone(),
            RunningCall {
                Control: Control.clone(),
                Deltas: Deltas.clone(),
            },
        );
        let Gateway = self.clone();
        let Work = async move {
            let Settlement = Gateway.RunModelCall(&Id, Control, Deltas).await;
            Gateway.CallControls.lock().await.remove(&Id);
            Gateway
                .Store
                .SettleModelCall(&Id, &Settlement)
                .await
                .map(|_| ())
        };
        crate::Supervision::Supervise(&self.Tasks, Work, |Exit| async move {
            match Exit {
                Ok(Ok(())) => {}
                Ok(Err(Error)) | Err(Error) => {
                    eprintln!("Model call ended without its record: {}", Error.Code)
                }
            }
        });
    }

    /// Runs an accepted call once and returns its terminal outcome.
    async fn RunModelCall(
        &self,
        Id: &str,
        Control: Arc<Control>,
        Deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    ) -> ModelCallSettlement {
        let Failed = |Error: Fault| {
            let Status = if Error.Code == "Task.Cancelled" || Control.Cancel.is_cancelled() {
                ModelCallStatus::Cancelled
            } else if Error.Code == "Gateway.ReplayRequired" {
                ModelCallStatus::Unknown
            } else {
                ModelCallStatus::Failed
            };
            ModelCallSettlement {
                Status,
                Output: None,
                StopReason: None,
                Usage: None,
                Cost: None,
                Error: Some(Error.ErrorInfo(Id)),
                Reply: None,
            }
        };
        match self.ExecuteModelCall(Id, &Control, Deltas).await {
            Ok(Settlement) => Settlement,
            Err(Error) => Failed(Error),
        }
    }

    async fn ExecuteModelCall(
        &self,
        Id: &str,
        Control: &Arc<Control>,
        Deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    ) -> Result<ModelCallSettlement> {
        let mut Accepted = self.Store.AcceptedModelCall(Id).await?;
        if !self.Store.StartModelCall(Id).await? {
            return Err(Fault::New(
                "Call.InvalidTransition",
                "Call is no longer queued",
            ));
        }
        // Live deltas carry the sequence of the latest durable event, where a
        // reconnecting reader resumes.
        let Sequence = self
            .Store
            .ModelCallEvents(&Accepted.PrincipalId, Id, 0)
            .await?
            .last()
            .map(|Event| Event.Sequence.clone())
            .ok_or_else(|| Fault::New("Call.InvalidTransition", "A running call has events"))?;
        let Events = CallEvents {
            Deltas,
            Sequence,
            Block: std::sync::Mutex::new(None),
        };
        self.ImportCallImages(Id, &mut Accepted.Request, Control)
            .await?;
        let Request = &Accepted.Request;
        let Lineage = match &Request.After {
            Some(After) => {
                self.Store
                    .ModelCallLineage(&Accepted.PrincipalId, After)
                    .await?
            }
            None => Vec::new(),
        };
        let Snapshot = self.FrozenRoute(&Accepted.Target.Route).await?;
        let Target = Models(&Snapshot)
            .find(|Target| Target.Id == Accepted.Target.Candidate)
            .ok_or_else(|| Unavailable(&Accepted.Target.Route.Id))?;
        let Call = CallContext(
            &Accepted.PrincipalId,
            Id,
            &Target.Model,
            Request,
            &Lineage,
            Control.clone(),
        );
        let Messages = History(&Lineage, Id, Request);
        let Tools: Vec<_> = Request.Tools.iter().flatten().map(Tool).collect();
        let Remaining = match Request.MaxOutputTokens {
            Some(Limit) => Limit,
            None => Target.Model.Binding.MaxOutputTokens,
        };
        let Outcome = self
            .Inference
            .GenerateCall(
                &Call,
                Target,
                &Snapshot.Policy,
                &Snapshot.Route.Requirements,
                ModelInput {
                    Owner: ArmillaryServerPorts::InferenceOwner::Call(&Call),
                    Messages: &Messages,
                    Tools: &Tools,
                    Remaining,
                },
                &Events,
            )
            .await?;
        let Reply = Outcome.Output.Message;
        let (Blocks, Media) = self.ExportCallMedia(&Call, &Reply).await?;
        Ok(ModelCallSettlement {
            Status: ModelCallStatus::Completed,
            Output: (!Blocks.is_empty()).then(|| ModelCallMessage {
                Media,
                Images: None,
                Role: "Assistant".into(),
                Blocks,
            }),
            StopReason: None,
            Usage: Outcome.Attempt.Usage,
            Cost: Outcome.Attempt.Costs.into_iter().flatten().next(),
            Error: None,
            Reply: Some(Reply),
        })
    }
}

/// The output limit a request admits within the model's contract.
fn AdmittedOutput(Request: &ModelCallRequest, Seen: &ModelContract) -> Result<u64> {
    match Request.MaxOutputTokens {
        Some(Limit) if Limit > Seen.MaxOutputTokens => Err(Fault::New(
            "Request.Invalid",
            "MaxOutputTokens exceeds the model's output limit",
        )
        .Param("Maximum", Seen.MaxOutputTokens)),
        Some(Limit) => Ok(Limit),
        None => Ok(Seen.MaxOutputTokens),
    }
}

fn CallContext(
    Principal: &str,
    CallId: &str,
    Model: &ResolvedModel,
    Request: &ModelCallRequest,
    Lineage: &[ArmillaryStore::CallTurn],
    Control: Arc<Control>,
) -> CallContext {
    CallContext {
        Via: Request.Via.iter().flatten().cloned().collect(),
        AllowedNativeTools: Request.AllowedNativeTools.clone(),
        PrincipalId: Principal.into(),
        CallId: CallId.into(),
        Binding: Model.Binding.clone(),
        Instance: Model.Instance.clone(),
        Controls: Request.Controls.clone(),
        System: Request.System.clone(),
        Control,
        OutputSchema: Request.OutputSchema.clone(),
        Lineage: Lineage.iter().map(|Turn| Turn.Id.clone()).collect(),
    }
}

/// The conversation of a call: each continued call's messages and reply,
/// oldest first, then this call's messages.
fn History(
    Lineage: &[ArmillaryStore::CallTurn],
    CallId: &str,
    Request: &ModelCallRequest,
) -> Vec<Message> {
    let mut Messages = Vec::new();
    for Turn in Lineage {
        Messages.extend(
            Turn.Request
                .Messages
                .iter()
                .enumerate()
                .map(|(Index, Value)| Message(&Turn.Id, Index, Value)),
        );
        Messages.push(Turn.Reply.clone());
    }
    Messages.extend(
        Request
            .Messages
            .iter()
            .enumerate()
            .map(|(Index, Value)| Message(CallId, Index, Value)),
    );
    Messages
}

/// How many live deltas a slow subscriber may lag before it misses some;
/// the terminal event carries the complete output either way.
const LiveDeltas: usize = 1024;

/// A model call running in this Host: its control and its live deltas.
pub(crate) struct RunningCall {
    Control: Arc<Control>,
    Deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
}

/// Live output of a call. Status events are durable in the Store; output
/// deltas go only to current subscribers.
struct CallEvents {
    Deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    Sequence: String,
    /// The kind of the block the latest delta extended, and its index.
    Block: std::sync::Mutex<Option<(String, u64)>>,
}
#[async_trait::async_trait]
impl ArmillaryServerPorts::EventSink for CallEvents {
    async fn Emit(&self, Kind: &str, Payload: Value) -> Result<()> {
        let Kind = match Kind {
            "Model.Text" => "Text",
            "Model.Reasoning" => "Reasoning",
            _ => return Ok(()),
        };
        let Some(Text) = Payload["Text"].as_str() else {
            return Ok(());
        };
        let Block = {
            let mut Current = self
                .Block
                .lock()
                .map_err(|_| Fault::New("Call.Events", "Live output state is unavailable"))?;
            let Index = match Current.as_ref() {
                Some((Previous, Index)) if Previous == Kind => *Index,
                Some((_, Index)) => Index + 1,
                None => 0,
            };
            *Current = Some((Kind.into(), Index));
            Index
        };
        let Event = ModelCallEvent {
            Sequence: self.Sequence.clone(),
            Kind: "Output.Delta".into(),
            Call: None,
            Delta: Some(ModelCallDelta {
                Block,
                Kind: Kind.into(),
                Text: Some(Text.into()),
                ToolCallId: None,
                ToolName: None,
                Arguments: None,
            }),
        };
        // A delta without a subscriber reaches nobody; the call's output is
        // complete in its terminal event.
        if self.Deltas.send(Event).is_err() {
            return Ok(());
        }
        Ok(())
    }
}

#[cfg(test)]
mod LiveTests {
    use super::*;
    use ArmillaryServerPorts::EventSink;

    #[tokio::test]
    async fn TextAndReasoningBecomeNumberedBlocksOfLiveDeltas() {
        let (Deltas, mut Receiver) = tokio::sync::broadcast::channel(16);
        let Events = CallEvents {
            Deltas,
            Sequence: "2".into(),
            Block: std::sync::Mutex::new(None),
        };
        for (Kind, Text) in [
            ("Model.Reasoning", "think"),
            ("Model.Reasoning", "ing"),
            ("Extension.Model.Request", "ignored"),
            ("Model.Text", "Hello"),
            ("Model.Text", " there"),
        ] {
            Events.Emit(Kind, json!({"Text": Text})).await.unwrap();
        }
        let mut Seen = Vec::new();
        while let Ok(Event) = Receiver.try_recv() {
            assert_eq!(Event.Sequence, "2");
            assert_eq!(Event.Kind, "Output.Delta");
            let Delta = Event.Delta.unwrap();
            Seen.push((Delta.Block, Delta.Kind, Delta.Text.unwrap()));
        }
        assert_eq!(
            Seen,
            [
                (0, "Reasoning".to_string(), "think".to_string()),
                (0, "Reasoning".into(), "ing".into()),
                (1, "Text".into(), "Hello".into()),
                (1, "Text".into(), " there".into()),
            ]
        );
    }
}
