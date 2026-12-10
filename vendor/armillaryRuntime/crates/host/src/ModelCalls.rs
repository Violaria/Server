//! The Model API: Routes as client-callable models, and calls to them. A call
//! chooses its candidate when it is accepted, runs once through the gateway
//! as a call owned by its principal, and records its outcome.
use crate::*;
use ArmillaryCore::{
    CallContext, ModelControls,
    Principals::{Caller, Resource},
};
use ArmillaryGateway::{
    DecisionContext, RouteSelector,
    RouteAdmission::{ModelInput, admitModelRoute},
    resolveRoute, selectTarget, targetIdentity,
};
use ArmillaryStore::ModelCallSettlement;

use crate::Inference::now;

fn unavailable(model: &str) -> Fault {
    Fault::new(
        "model.unavailable",
        "The model is disabled or has no admissible candidate",
    )
    .param("model", model)
}

/// The model targets of a frozen Route.
fn models(snapshot: &GatewayRouteSnapshot) -> impl Iterator<Item = &GatewayFrozenModelTarget> {
    snapshot.targets.iter().filter_map(|target| match target {
        GatewayFrozenTarget::Model(target) => Some(target),
        GatewayFrozenTarget::Capability(_) => None,
    })
}

/// The client contract of a Route: what every candidate supports.
fn contract(
    snapshot: &GatewayRouteSnapshot,
    inputs: Vec<ModelCallInput>,
    controls: std::collections::BTreeMap<String, ArmillaryProtocol::ModelControlContract>,
) -> Result<ModelContract> {
    let bindings: Vec<_> = models(snapshot)
        .map(|target| &target.model.binding)
        .collect();
    let mut capabilities: Vec<String> = Vec::new();
    if let Some(first) = bindings.first() {
        capabilities = first
            .capabilities
            .iter()
            .filter(|capability| {
                bindings
                    .iter()
                    .all(|binding| binding.capabilities.contains(capability))
            })
            .cloned()
            .collect();
    }
    let route = &snapshot.route;
    let unavailable = || unavailable(&route.id);
    let contextTokens = bindings
        .iter()
        .map(|binding| binding.contextTokens)
        .min()
        .ok_or_else(unavailable)?;
    let maxOutputTokens = bindings
        .iter()
        .map(|binding| binding.maxOutputTokens)
        .min()
        .ok_or_else(unavailable)?;
    Ok(ModelContract {
        model: route.id.clone(),
        revision: route.revision,
        aliases: route.aliases.clone(),
        enabled: route.enabled,
        capabilities,
        contextTokens,
        maxOutputTokens,
        inputs,
        controlsDigest: ArmillaryCore::StableJson::digest(&controls),
        controls,
    })
}

fn message(callId: &str, index: usize, value: &ModelCallMessage) -> Message {
    Message {
        id: format!("{callId}:{index}"),
        role: value.role.clone(),
        blocks: value.blocks.clone(),
        source: None,
        skill: None,
        native: None,
    }
}

fn tool(value: &ModelCallTool) -> ArmillaryCore::ToolSpec {
    ArmillaryCore::ToolSpec {
        name: value.name.clone(),
        description: value.description.clone(),
        inputSchema: value.inputSchema.clone(),
        outputSchema: json!({}),
        sideEffect: SideEffect::None,
        implementationDigest: ArmillaryCore::StableJson::digest(value),
        attributes: ArmillaryCore::ToolAttributePolicy::declared(
            "client.function",
            ToolApprovalKind::Never,
            ToolScope::Main,
        ),
    }
}

impl Host {
    /// A Route by ID or alias, optionally pinned as `name@revision`.
    async fn modelRoute(&self, model: &str) -> Result<GatewayRoute> {
        let missing = || Fault::new("model.notFound", "No such model").param("model", model);
        // A route that exists and is switched off reads as disabled, not absent.
        let unresolved = |error: Fault| {
            if error.code == "gateway.routeDisabled" {
                Fault::new("model.disabled", "The model's route is switched off")
                    .param("model", model)
            } else {
                missing()
            }
        };
        let (name, revision) = match model.split_once('@') {
            Some((name, revision)) => (name, Some(revision.parse::<u64>().map_err(|_| missing())?)),
            None => (model, None),
        };
        let named = resolveRoute(&self.store, Some(RouteSelector::Name(name)), "client", None)
            .await
            .map_err(unresolved)?
            .route;
        match revision {
            None => Ok(named),
            Some(revision) => {
                let pinned = VersionRef {
                    id: named.id.clone(),
                    revision,
                };
                Ok(resolveRoute(
                    &self.store,
                    Some(RouteSelector::Revision(&pinned)),
                    "client",
                    None,
                )
                .await
                .map_err(unresolved)?
                .route)
            }
        }
    }

    /// A Route the caller may call, by ID or alias; any other reads as absent.
    async fn grantedRoute(&self, caller: &Caller, model: &str) -> Result<GatewayRoute> {
        let route = match self.modelRoute(model).await {
            // Only a caller allowed the route learns that it is switched off.
            Err(error) if error.code == "model.disabled" => {
                use ArmillaryCore::Gateway::GatewayConfigurationStore;
                let name = model.split_once('@').map_or(model, |(name, _)| name);
                let route = self.store.gatewayRouteNamed(name).await?;
                caller.require(Resource::Models, &route.id, || {
                    Fault::new("model.notFound", "No such model").param("model", model)
                })?;
                return Err(error);
            }
            other => other?,
        };
        caller.require(Resource::Models, &route.id, || {
            Fault::new("model.notFound", "No such model").param("model", model)
        })?;
        Ok(route)
    }

    /// The contract of one client-callable model.
    pub async fn model(&self, caller: &Caller, model: &str) -> Result<ModelContract> {
        let route = self.grantedRoute(caller, model).await?;
        let snapshot = self.freezeRoute(route).await?;
        contract(
            &snapshot,
            self.callInputs(&snapshot)?,
            self.routeControls(&snapshot),
        )
    }

    /// Client-callable models, by Route ID, after the cursor of a previous page.
    pub async fn models(&self, caller: &Caller, after: Option<&str>) -> Result<ModelList> {
        use ArmillaryCore::Gateway::GatewayConfigurationStore;
        let page = self
            .store
            .gatewayConfigurations(&GatewayConfigListRequest {
                kind: ArmillaryCore::Gateway::Kinds::ROUTES.into(),
                limit: ArmillaryProtocol::LimitListPage,
                afterId: after.map(Into::into),
            })
            .await?;
        let mut items = Vec::new();
        for item in page.items {
            let GatewayConfiguration::Routes(route) = item else {
                continue;
            };
            if !caller.allows(Resource::Models, &route.value.id) {
                continue;
            }
            // A Route that names a capability is not a client model.
            if let Ok(snapshot) = self.freezeRoute(route.value).await {
                items.push(contract(
                    &snapshot,
                    self.callInputs(&snapshot)?,
                    self.routeControls(&snapshot),
                )?);
            }
        }
        Ok(ModelList {
            items,
            next: page.nextId,
        })
    }

    /// Accepts a call of `principal` and starts it. The candidate is chosen
    /// here and recorded with the call; a repeated key returns the call. A
    /// continuation keeps the Route revision and candidate of the call it
    /// follows and fails rather than switching when that candidate is out.
    pub async fn createModelCall(
        self: &Arc<Self>,
        caller: &Caller,
        model: &str,
        key: &str,
        request: ModelCallRequest,
    ) -> Result<ModelCall> {
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        if !caller.hasScope(&Scope::CallsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Submitting a model call requires calls:write",
            ));
        }
        let principal = caller.owner();
        if let Some(existing) = self
            .store
            .modelCallByKey(principal, key, &request, model)
            .await?
        {
            return Ok(existing);
        }
        if request
            .outputSchema
            .as_ref()
            .is_some_and(|schema| !schema.is_object())
        {
            return Err(Fault::new(
                "request.invalid",
                "outputSchema must be a JSON Schema object",
            ));
        }
        let lineage = match &request.after {
            Some(after) => self.store.modelCallLineage(principal, after).await?,
            None => Vec::new(),
        };
        let route = self.grantedRoute(caller, model).await?;
        if !route.enabled {
            return Err(unavailable(model));
        }
        let snapshot = match lineage.last() {
            Some(last) if last.target.route.id != route.id => {
                return Err(Fault::new(
                    "call.continuationModel",
                    "A continuation calls the model of the call it follows",
                ));
            }
            Some(last) => self.frozenRoute(&last.target.route).await?,
            None => self.freezeRoute(route).await?,
        };
        let seen = contract(
            &snapshot,
            self.callInputs(&snapshot)?,
            self.routeControls(&snapshot),
        )?;
        if request.outputSchema.is_some() && !seen.inputs.contains(&ModelCallInput::OutputSchema) {
            return Err(Fault::new(
                "call.inputUnsupported",
                "The model does not accept an output schema",
            )
            .param("input", "outputSchema"));
        }
        let remaining = admittedOutput(&request, &seen)?;
        let callId = format!("call_{}", ArmillaryCore::id());
        let first = models(&snapshot).next().ok_or_else(|| unavailable(model))?;
        if let Some(controls) = &request.controls {
            ModelControls::validateOffered(&seen.controls, controls)?;
        }
        let base = callContext(
            principal,
            &callId,
            &first.model,
            &request,
            &lineage,
            Arc::new(Control::default()),
        );
        let messages = history(&lineage, &callId, &request);
        let tools: Vec<_> = request.tools.iter().flatten().map(tool).collect();
        let mut pool = admitModelRoute(
            self.driver.clone(),
            &snapshot,
            ModelInput {
                owner: ArmillaryCore::InferenceOwner::Call(&base),
                messages: &messages,
                tools: &tools,
                remaining,
            },
        )?;
        let timestamp = now();
        self.inference
            .screenCandidates(&snapshot, &mut pool.admissions, timestamp)
            .await?;
        let chosen = match lineage.last() {
            Some(last) => {
                let pinned = &last.target.candidate;
                if pool
                    .admissions
                    .iter()
                    .any(|candidate| &candidate.id == pinned && candidate.rejection.is_none())
                {
                    models(&snapshot).find(|target| &target.id == pinned)
                } else {
                    None
                }
                .ok_or_else(|| {
                    Fault::new(
                        "call.continuationUnavailable",
                        "The candidate of the continued call is unavailable",
                    )
                    .param("candidate", pinned.clone())
                })?
            }
            None => {
                let decision = selectTarget(
                    &snapshot,
                    &pool.admissions,
                    DecisionContext {
                        callId: &callId,
                        attemptId: &callId,
                        consumer: "client.select",
                        ordinal: self.store.nextRouteOrdinal(&snapshot).await?,
                        nowUnixMs: timestamp,
                    },
                )
                .map_err(|_| unavailable(model))?;
                models(&snapshot)
                    .find(|target| {
                        targetIdentity(&GatewayFrozenTarget::Model((*target).clone()))
                            == decision.target
                    })
                    .ok_or_else(|| unavailable(model))?
            }
        };
        let target = ModelCallTarget {
            route: VersionRef {
                id: snapshot.route.id.clone(),
                revision: snapshot.route.revision,
            },
            candidate: chosen.id.clone(),
            recipe: VersionRef {
                id: chosen.model.binding.id.clone(),
                revision: chosen.model.binding.revision,
            },
            instance: chosen.model.binding.instance.clone(),
            providerModel: chosen.model.binding.providerModel.clone(),
        };
        let (call, accepted) = self
            .store
            .acceptModelCall(&callId, caller, key, model, &request, &target)
            .await?;
        if accepted {
            self.spawnModelCall(call.id.clone()).await;
        }
        Ok(call)
    }

    /// Compiles a call's request for every candidate of the model without
    /// inference, reservation or state change. A caller that may read
    /// configuration sees each native request; others see field paths and
    /// sources.
    pub async fn previewModelCall(
        &self,
        caller: &Caller,
        model: &str,
        request: ModelCallRequest,
    ) -> Result<ModelCallPreview> {
        let reveal = caller.hasScope(&Scope::ConfigurationRead);
        let principal = caller.owner();
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let route = self.grantedRoute(caller, model).await?;
        let snapshot = self.freezeRoute(route).await?;
        let seen = contract(
            &snapshot,
            self.callInputs(&snapshot)?,
            self.routeControls(&snapshot),
        )?;
        let remaining = admittedOutput(&request, &seen)?;
        let tools: Vec<_> = request.tools.iter().flatten().map(tool).collect();
        let unsupported: Vec<_> = request
            .outputSchema
            .iter()
            .map(|_| ModelCallInput::OutputSchema)
            .filter(|input| !seen.inputs.contains(input))
            .collect();
        let mut candidates = Vec::new();
        for target in models(&snapshot) {
            let call = callContext(
                principal,
                "preview",
                &target.model,
                &request,
                &[],
                Arc::new(Control::default()),
            );
            let (fields, conflicts, compiled) =
                match self
                    .driver
                    .previewRequest(&call.inference(), &tools, remaining)
                {
                    Ok(compiled) => (
                        compiled
                            .sources
                            .iter()
                            .take(1024)
                            .map(|(path, source)| ModelCallPreviewField {
                                path: path.clone(),
                                source: (*source).into(),
                            })
                            .collect(),
                        Vec::new(),
                        reveal.then_some(compiled.body),
                    ),
                    Err(fault) => (Vec::new(), vec![fault.code], None),
                };
            candidates.push(ModelCallPreviewCandidate {
                candidate: target.id.clone(),
                recipe: VersionRef {
                    id: target.model.binding.id.clone(),
                    revision: target.model.binding.revision,
                },
                instance: target.model.binding.instance.clone(),
                providerModel: target.model.binding.providerModel.clone(),
                request: compiled,
                fields,
                conflicts,
                unsupportedInputs: unsupported.clone(),
            });
        }
        Ok(ModelCallPreview { candidates })
    }

    /// The inputs every model candidate of a Route accepts.
    fn callInputs(&self, snapshot: &GatewayRouteSnapshot) -> Result<Vec<ModelCallInput>> {
        let mut inputs = vec![ModelCallInput::Tools];
        let mut schema = true;
        for target in models(snapshot) {
            schema &= self
                .driver
                .acceptsOutputSchema(&target.model.instance.driver)?;
        }
        if schema {
            inputs.push(ModelCallInput::OutputSchema);
        }
        Ok(inputs)
    }

    /// A Route revision frozen as a call recorded it.
    async fn frozenRoute(&self, route: &VersionRef) -> Result<GatewayRouteSnapshot> {
        let route = resolveRoute(
            &self.store,
            Some(RouteSelector::Revision(route)),
            "client",
            None,
        )
        .await?
        .route;
        self.freezeRoute(route).await
    }

    pub async fn modelCall(&self, caller: &Caller, id: &str) -> Result<ModelCall> {
        self.store.modelCall(caller.owner(), id).await
    }
    pub async fn modelCalls(
        &self,
        caller: &Caller,
        after: Option<&str>,
        limit: u64,
    ) -> Result<ModelCallPage> {
        self.store.modelCalls(caller.owner(), after, limit).await
    }
    pub async fn modelCallEvents(
        &self,
        caller: &Caller,
        id: &str,
        after: u64,
    ) -> Result<Vec<ModelCallEvent>> {
        self.store.modelCallEvents(caller.owner(), id, after).await
    }
    /// Live output deltas of a running call of the caller, or nothing when it
    /// is not running in this Host.
    pub async fn modelCallDeltas(
        &self,
        caller: &Caller,
        id: &str,
    ) -> Result<Option<tokio::sync::broadcast::Receiver<ModelCallEvent>>> {
        self.store.modelCall(caller.owner(), id).await?;
        Ok(self
            .callControls
            .lock()
            .await
            .get(id)
            .map(|running| running.deltas.subscribe()))
    }
    /// A subscription to one call's record; read its events, then wait.
    pub async fn subscribeModelCall(&self, id: &str) -> Result<ArmillaryStore::Subscription> {
        self.store
            .subscribe(ArmillaryStore::Topic::ModelCall(id.into()))
            .await
    }

    /// Stops a call: a queued call ends cancelled; a running call's worker is
    /// interrupted and records the outcome its provider confirms.
    pub async fn cancelModelCall(&self, caller: &Caller, id: &str) -> Result<ModelCall> {
        let principal = caller.owner();
        let call = self.store.modelCall(principal, id).await?;
        match call.status {
            ModelCallStatus::Queued => {
                self.store
                    .settleModelCall(
                        id,
                        &ModelCallSettlement {
                            status: ModelCallStatus::Cancelled,
                            output: None,
                            stopReason: None,
                            usage: None,
                            cost: None,
                            error: None,
                            reply: None,
                        },
                    )
                    .await
            }
            ModelCallStatus::Running => {
                if let Some(running) = self.callControls.lock().await.get(id) {
                    running.control.cancel.cancel();
                }
                self.store.modelCall(principal, id).await
            }
            _ => Ok(call),
        }
    }

    /// Calls a stopped Host left: a queued call runs now; a running call may
    /// already have reached its provider, so it ends unknown and is never resent.
    pub(crate) fn resumeModelCalls(self: &Arc<Self>) {
        let host = self.clone();
        let work = async move {
            for (id, status) in host.store.unfinishedModelCalls().await? {
                match status {
                    ModelCallStatus::Queued => host.spawnModelCall(id).await,
                    _ => {
                        host.store
                            .settleModelCall(
                                &id,
                                &ModelCallSettlement {
                                    status: ModelCallStatus::Unknown,
                                    output: None,
                                    stopReason: None,
                                    usage: None,
                                    cost: None,
                                    error: Some(
                                        Fault::new(
                                            "call.interrupted",
                                            "The Host stopped while the call was running",
                                        )
                                        .errorInfo(&id),
                                    ),
                                    reply: None,
                                },
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        };
        crate::Supervision::supervise(&self.tasks, work, |exit| async move {
            match exit {
                Ok(Ok(())) => {}
                Ok(Err(error)) | Err(error) => {
                    eprintln!("Unfinished model calls were not resumed: {}", error.code)
                }
            }
        });
    }

    pub(crate) async fn spawnModelCall(self: &Arc<Self>, id: String) {
        let control = Arc::new(Control::default());
        let (deltas, _) = tokio::sync::broadcast::channel(LIVE_DELTAS);
        self.callControls.lock().await.insert(
            id.clone(),
            RunningCall {
                control: control.clone(),
                deltas: deltas.clone(),
            },
        );
        let host = self.clone();
        let work = async move {
            let settlement = host.runModelCall(&id, control, deltas).await;
            host.callControls.lock().await.remove(&id);
            host.store
                .settleModelCall(&id, &settlement)
                .await
                .map(|_| ())
        };
        crate::Supervision::supervise(&self.tasks, work, |exit| async move {
            match exit {
                Ok(Ok(())) => {}
                Ok(Err(error)) | Err(error) => {
                    eprintln!("Model call ended without its record: {}", error.code)
                }
            }
        });
    }

    /// Runs an accepted call once and returns its terminal outcome.
    async fn runModelCall(
        &self,
        id: &str,
        control: Arc<Control>,
        deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    ) -> ModelCallSettlement {
        let failed = |error: Fault| {
            let status = if error.code == "task.cancelled" || control.cancel.is_cancelled() {
                ModelCallStatus::Cancelled
            } else if error.code == "gateway.replayRequired" {
                ModelCallStatus::Unknown
            } else {
                ModelCallStatus::Failed
            };
            ModelCallSettlement {
                status,
                output: None,
                stopReason: None,
                usage: None,
                cost: None,
                error: Some(error.errorInfo(id)),
                reply: None,
            }
        };
        match self.executeModelCall(id, &control, deltas).await {
            Ok(settlement) => settlement,
            Err(error) => failed(error),
        }
    }

    async fn executeModelCall(
        &self,
        id: &str,
        control: &Arc<Control>,
        deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    ) -> Result<ModelCallSettlement> {
        let accepted = self.store.acceptedModelCall(id).await?;
        if !self.store.startModelCall(id).await? {
            return Err(Fault::new(
                "call.invalidTransition",
                "Call is no longer queued",
            ));
        }
        // Live deltas carry the sequence of the latest durable event, where a
        // reconnecting reader resumes.
        let sequence = self
            .store
            .modelCallEvents(&accepted.principalId, id, 0)
            .await?
            .last()
            .map(|event| event.sequence.clone())
            .ok_or_else(|| Fault::new("call.invalidTransition", "A running call has events"))?;
        let events = CallEvents {
            deltas,
            sequence,
            block: std::sync::Mutex::new(None),
        };
        let request = &accepted.request;
        let lineage = match &request.after {
            Some(after) => {
                self.store
                    .modelCallLineage(&accepted.principalId, after)
                    .await?
            }
            None => Vec::new(),
        };
        let snapshot = self.frozenRoute(&accepted.target.route).await?;
        let target = models(&snapshot)
            .find(|target| target.id == accepted.target.candidate)
            .ok_or_else(|| unavailable(&accepted.target.route.id))?;
        let call = callContext(
            &accepted.principalId,
            id,
            &target.model,
            request,
            &lineage,
            control.clone(),
        );
        let messages = history(&lineage, id, request);
        let tools: Vec<_> = request.tools.iter().flatten().map(tool).collect();
        let remaining = match request.maxOutputTokens {
            Some(limit) => limit,
            None => target.model.binding.maxOutputTokens,
        };
        let outcome = self
            .inference
            .generateCall(
                &call,
                target,
                &snapshot.policy,
                &snapshot.route.requirements,
                ModelInput {
                    owner: ArmillaryCore::InferenceOwner::Call(&call),
                    messages: &messages,
                    tools: &tools,
                    remaining,
                },
                &events,
            )
            .await?;
        let reply = outcome.output.message;
        let blocks: Vec<_> = reply
            .blocks
            .iter()
            .filter(|block| block.kind != "artifact")
            .cloned()
            .collect();
        Ok(ModelCallSettlement {
            status: ModelCallStatus::Completed,
            output: (!blocks.is_empty()).then(|| ModelCallMessage {
                role: "assistant".into(),
                blocks,
            }),
            stopReason: None,
            usage: outcome.attempt.usage,
            cost: outcome.attempt.costs.into_iter().flatten().next(),
            error: None,
            reply: Some(reply),
        })
    }
}

/// The output limit a request admits within the model's contract.
fn admittedOutput(request: &ModelCallRequest, seen: &ModelContract) -> Result<u64> {
    match request.maxOutputTokens {
        Some(limit) if limit > seen.maxOutputTokens => Err(Fault::new(
            "request.invalid",
            "maxOutputTokens exceeds the model's output limit",
        )
        .param("maximum", seen.maxOutputTokens)),
        Some(limit) => Ok(limit),
        None => Ok(seen.maxOutputTokens),
    }
}

fn callContext(
    principal: &str,
    callId: &str,
    model: &ResolvedModel,
    request: &ModelCallRequest,
    lineage: &[ArmillaryStore::CallTurn],
    control: Arc<Control>,
) -> CallContext {
    CallContext {
        principalId: principal.into(),
        callId: callId.into(),
        binding: model.binding.clone(),
        instance: model.instance.clone(),
        controls: request.controls.clone(),
        system: request.system.clone(),
        control,
        outputSchema: request.outputSchema.clone(),
        lineage: lineage.iter().map(|turn| turn.id.clone()).collect(),
    }
}

/// The conversation of a call: each continued call's messages and reply,
/// oldest first, then this call's messages.
fn history(
    lineage: &[ArmillaryStore::CallTurn],
    callId: &str,
    request: &ModelCallRequest,
) -> Vec<Message> {
    let mut messages = Vec::new();
    for turn in lineage {
        messages.extend(
            turn.request
                .messages
                .iter()
                .enumerate()
                .map(|(index, value)| message(&turn.id, index, value)),
        );
        messages.push(turn.reply.clone());
    }
    messages.extend(
        request
            .messages
            .iter()
            .enumerate()
            .map(|(index, value)| message(callId, index, value)),
    );
    messages
}

/// How many live deltas a slow subscriber may lag before it misses some;
/// the terminal event carries the complete output either way.
const LIVE_DELTAS: usize = 1024;

/// A model call running in this Host: its control and its live deltas.
pub(crate) struct RunningCall {
    control: Arc<Control>,
    deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
}

/// Live output of a call. Status events are durable in the Store; output
/// deltas go only to current subscribers.
struct CallEvents {
    deltas: tokio::sync::broadcast::Sender<ModelCallEvent>,
    sequence: String,
    /// The kind of the block the latest delta extended, and its index.
    block: std::sync::Mutex<Option<(String, u64)>>,
}
#[async_trait::async_trait]
impl ArmillaryCore::EventSink for CallEvents {
    async fn emit(&self, kind: &str, payload: Value) -> Result<()> {
        let kind = match kind {
            "model.text" => "text",
            "model.reasoning" => "reasoning",
            _ => return Ok(()),
        };
        let Some(text) = payload["text"].as_str() else {
            return Ok(());
        };
        let block = {
            let mut current = self
                .block
                .lock()
                .map_err(|_| Fault::new("call.events", "Live output state is unavailable"))?;
            let index = match current.as_ref() {
                Some((previous, index)) if previous == kind => *index,
                Some((_, index)) => index + 1,
                None => 0,
            };
            *current = Some((kind.into(), index));
            index
        };
        let event = ModelCallEvent {
            sequence: self.sequence.clone(),
            kind: "output.delta".into(),
            call: None,
            delta: Some(ModelCallDelta {
                block,
                kind: kind.into(),
                text: Some(text.into()),
                toolCallId: None,
                toolName: None,
                arguments: None,
            }),
        };
        // A delta without a subscriber reaches nobody; the call's output is
        // complete in its terminal event.
        if self.deltas.send(event).is_err() {
            return Ok(());
        }
        Ok(())
    }
}

#[cfg(test)]
mod LiveTests {
    use super::*;
    use ArmillaryCore::EventSink;

    #[tokio::test]
    async fn textAndReasoningBecomeNumberedBlocksOfLiveDeltas() {
        let (deltas, mut receiver) = tokio::sync::broadcast::channel(16);
        let events = CallEvents {
            deltas,
            sequence: "2".into(),
            block: std::sync::Mutex::new(None),
        };
        for (kind, text) in [
            ("model.reasoning", "think"),
            ("model.reasoning", "ing"),
            ("extension.model.request", "ignored"),
            ("model.text", "Hello"),
            ("model.text", " there"),
        ] {
            events.emit(kind, json!({"text": text})).await.unwrap();
        }
        let mut seen = Vec::new();
        while let Ok(event) = receiver.try_recv() {
            assert_eq!(event.sequence, "2");
            assert_eq!(event.kind, "output.delta");
            let delta = event.delta.unwrap();
            seen.push((delta.block, delta.kind, delta.text.unwrap()));
        }
        assert_eq!(
            seen,
            [
                (0, "reasoning".to_string(), "think".to_string()),
                (0, "reasoning".into(), "ing".into()),
                (1, "text".into(), "Hello".into()),
                (1, "text".into(), " there".into()),
            ]
        );
    }
}
