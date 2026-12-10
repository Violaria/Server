//! Session-pinned capability routing, validation, artifacts and tool adaptation.
use crate::*;
use ArmillaryCore::{
    ArtifactPublisher, CapabilityDriver, EventSink, ResourceScheduler, ToolSpec, digest,
    taggedInputSchema,
};
use async_trait::async_trait;
mod Gateway;
mod Governed;
pub(crate) use Governed::CapabilityInvocation;

/// Register native capability drivers and keep the typed renderer for the Job executor.
pub(crate) fn assemble(
    driver: &ModelDrivers,
    store: &Store,
    additional: Vec<Arc<dyn CapabilityDriver>>,
) -> Result<(Arc<Capabilities>, Arc<ArmillaryDrivers::ComfyUi::ComfyUi>)> {
    let mut drivers = ArmillaryDrivers::Capabilities::builtIn(&driver.transport);
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::MiniCpmOcr {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::VllmVision {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::QwenAsr {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GptSoVits {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::RvcVoice {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiImages {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::SeedImages {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiImages {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiSpeech {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::SeedVideo {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiVideo {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::ComfyUiVideo {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiTranscribe {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiTranscribe {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiSpeech {
        transport: driver.transport.clone(),
        artifacts: Arc::new(store.clone()),
    }));
    let comfy = Arc::new(ArmillaryDrivers::ComfyUi::ComfyUi(driver.transport.clone()));
    drivers.push(comfy.clone());
    drivers.extend(additional);
    let capabilities = Capabilities::new(
        drivers,
        Arc::new(store.clone()),
        driver.transport.scheduler.clone(),
        store.clone(),
    )?;
    if capabilities
        .manifests()
        .iter()
        .any(|manifest| driver.contains(&manifest.id))
    {
        return Err(Fault::new(
            "driver.duplicate",
            "Model and capability drivers must have distinct IDs",
        ));
    }
    Ok((capabilities, comfy))
}

/// The capability a knowledge base serves. The model reaches it through
/// KnowledgeSearch, not through CallCapability.
pub(crate) use ArmillaryCore::SourceContext::RETRIEVAL;

#[derive(Clone)]
pub struct Capabilities {
    pub(crate) store: Store,
    drivers: BTreeMap<String, Arc<dyn CapabilityDriver>>,
    artifacts: Arc<dyn ArtifactPublisher>,
    pub scheduler: Arc<ResourceScheduler>,
    /// The Host's compiled schemas; every Host validation point reads this one.
    pub(crate) schemas: Arc<ArmillaryCore::Schemas::SchemaCache>,
}
impl Capabilities {
    pub fn new(
        drivers: Vec<Arc<dyn CapabilityDriver>>,
        artifacts: Arc<dyn ArtifactPublisher>,
        scheduler: Arc<ResourceScheduler>,
        store: Store,
    ) -> Result<Arc<Self>> {
        let mut registry = BTreeMap::new();
        for driver in drivers {
            let manifest = driver.manifest();
            ArmillaryProtocol::ValidateDocument("DriverManifest", &json!(manifest))
                .map_err(|error| Fault::new("driver.manifest", error))?;
            if manifest.id.is_empty() || registry.insert(manifest.id, driver).is_some() {
                return Err(Fault::new(
                    "driver.duplicate",
                    "Driver IDs must be nonempty and unique",
                ));
            }
        }
        Ok(Arc::new(Self {
            store,
            drivers: registry,
            artifacts,
            scheduler,
            schemas: Arc::default(),
        }))
    }
    pub fn manifests(&self) -> Vec<DriverManifest> {
        self.drivers
            .values()
            .map(|driver| driver.manifest())
            .collect()
    }
    pub(crate) fn driver(&self, id: &str) -> Result<&Arc<dyn CapabilityDriver>> {
        self.drivers.get(id).ok_or_else(|| {
            Fault::new("driver.missing", "Capability driver is not registered").param("driver", id)
        })
    }
    pub fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.modelDefaults.is_some() {
            return Err(Fault::new(
                "model.recipeUnsupported",
                "Capability instances do not accept model request defaults",
            ));
        }
        self.driver(&instance.driver)?.validateInstance(instance)
    }
    pub fn validateBinding(
        &self,
        binding: CapabilityBinding,
        capability: CapabilityDefinition,
        instance: BackendInstance,
    ) -> Result<()> {
        let driverDigest = self.driver(&instance.driver)?.implementationDigest();
        self.validateResolved(&ResolvedCapability {
            binding,
            capability,
            instance,
            driverDigest,
        })
    }
    pub(crate) fn probeQuotaBounds(
        &self,
        instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryCore::Gateway::Ledger::QuotaBound>> {
        self.driver(&instance.driver)?.probeQuotaBounds(instance)
    }
    pub(crate) fn probeUsage(&self, instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(self.driver(&instance.driver)?.probeUsage(instance))
    }
    pub async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.driver(&instance.driver)?.probe(instance).await
    }
    pub fn pinService(
        &self,
        binding: CapabilityBinding,
        capability: CapabilityDefinition,
        instance: BackendInstance,
    ) -> Result<ResolvedCapability> {
        let driverDigest = self.driver(&instance.driver)?.implementationDigest();
        let resolved = ResolvedCapability {
            binding,
            capability,
            instance,
            driverDigest,
        };
        self.validateResolved(&resolved)?;
        Ok(resolved)
    }
    /// Space-owned embedding/reranking. The coordinator persists request identity
    /// and output before acknowledging work; no Session artifact is fabricated.
    pub async fn callService(
        &self,
        resolved: &ResolvedCapability,
        workId: &str,
        input: &Value,
        cancel: &CancellationToken,
    ) -> Result<ArmillaryCore::CapabilityOutput> {
        let authority = ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Host(GatewayHostOwner {
                kind: "host".into(),
                operationId: workId.into(),
            }),
            fence: None,
        };
        self.callGoverned(
            CapabilityInvocation {
                context: None,
                authority: &authority,
                consumer: "host.capability",
                operation: workId,
                fingerprint: None,
            },
            resolved,
            input,
            cancel,
        )
        .await
    }

    pub async fn pin(&self, snapshot: &mut SessionSnapshot) -> Result<()> {
        if ArmillaryCore::StableJson::toVec(&snapshot.capabilityBindings)
            .expect("JSON")
            .len()
            > crate::Limits::CAPABILITY_BINDINGS_BYTES
        {
            return Err(Fault::new(
                "binding.limit",
                format!(
                    "Session capability composition exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::CAPABILITY_BINDINGS_BYTES)
                ),
            ));
        }
        self.scheduler
            .group(
                &snapshot.instance.resourceGroup,
                snapshot.instance.maxConcurrency,
            )
            .await?;
        for resolved in snapshot
            .capabilityBindings
            .as_mut()
            .into_iter()
            .flat_map(|entries| entries.values_mut())
        {
            resolved.driverDigest = self
                .driver(&resolved.instance.driver)?
                .implementationDigest();
            self.validateResolved(resolved)?;
            self.scheduler
                .group(
                    &resolved.instance.resourceGroup,
                    resolved.instance.maxConcurrency,
                )
                .await?;
        }
        Ok(())
    }
    pub fn validateResolved(&self, value: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&value.instance)?;
        ArmillaryProtocol::ValidateDocument("ResolvedCapability", &json!(value))
            .map_err(|error| Fault::new("binding.invalid", error))?;
        if value.binding.capability.id != value.capability.id
            || value.binding.capability.revision != value.capability.revision
            || value.binding.instance.id != value.instance.id
            || value.binding.instance.revision != value.instance.revision
        {
            return Err(Fault::new(
                "binding.identity",
                "Binding references differ from resolved revisions",
            ));
        }
        let driver = self.driver(&value.instance.driver)?;
        let requiredEffect = if driver.jobOnly() {
            SideEffect::Reconcile
        } else {
            SideEffect::None
        };
        if value.capability.streaming || value.capability.sideEffect != requiredEffect {
            return Err(Fault::new(
                "capability.unsupported",
                "Capability streaming or effect differs from its execution mode",
            ));
        }
        if driver.implementationDigest() != value.driverDigest
            || !driver
                .manifest()
                .capabilities
                .contains(&value.capability.id)
        {
            return Err(Fault::new(
                "binding.driverChanged",
                "Pinned capability driver is unavailable or changed",
            ));
        }
        for schema in [
            &value.capability.inputSchema,
            &value.capability.outputSchema,
            &value.capability.parametersSchema,
        ] {
            self.validator(schema)?;
        }
        // References inside a standalone schema would change meaning when nested
        // in a generated tool schema. Reject them before publishing that tool.
        fn inline(value: &Value) -> bool {
            match value {
                Value::Object(object) => object.iter().all(|(key, value)| {
                    !["$ref", "$dynamicRef", "$recursiveRef"].contains(&key.as_str())
                        && inline(value)
                }),
                Value::Array(array) => array.iter().all(inline),
                _ => true,
            }
        }
        if !inline(&value.capability.inputSchema) {
            return Err(Fault::new(
                "capability.schema",
                "Generated capability tools require inline input schemas",
            ));
        }
        self.validator(&value.capability.parametersSchema)?
            .validate(&value.binding.parameters)
            .map_err(|error| Fault::new("binding.parameters", error.to_string()))?;
        driver.validate(value)
    }
    pub fn resolve<'a>(
        &self,
        context: &'a SessionContext,
        request: &CapabilityCall,
    ) -> Result<&'a ResolvedCapability> {
        ArmillaryProtocol::ValidateDocument("CapabilityCall", &json!(request))
            .map_err(|error| Fault::new("capability.input", error))?;
        let resolved = context
            .snapshot
            .capabilityBindings
            .as_ref()
            .and_then(|bindings| bindings.get(&request.binding))
            .ok_or_else(|| {
                Fault::new(
                    "capability.notBound",
                    "Capability alias is not bound in this Session",
                )
                .param("binding", request.binding.clone())
            })?;
        self.validateResolved(resolved)?;
        if ArmillaryCore::StableJson::toVec(&request.input)
            .expect("JSON")
            .len()
            > crate::Limits::CAPABILITY_INPUT_BYTES
        {
            return Err(Fault::new(
                "capability.inputLimit",
                format!(
                    "Capability input exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::CAPABILITY_INPUT_BYTES)
                ),
            ));
        }
        self.validator(&resolved.capability.inputSchema)?
            .validate(&request.input)
            .map_err(|error| Fault::new("capability.input", error.to_string()))?;
        Ok(resolved)
    }
    pub async fn call(
        &self,
        context: &SessionContext,
        callId: &str,
        request: &CapabilityCall,
    ) -> Result<CapabilityResult> {
        let authority = ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Run(GatewayRunOwner {
                kind: "run".into(),
                sessionId: context.sessionId.clone(),
                runId: context.runId.clone(),
                agentExecutionId: None,
            }),
            fence: None,
        };
        self.callOwned(context, callId, request, &authority).await
    }
    pub(crate) async fn callOwned(
        &self,
        context: &SessionContext,
        callId: &str,
        request: &CapabilityCall,
        authority: &ArmillaryCore::Gateway::Ledger::DispatchAuthority,
    ) -> Result<CapabilityResult> {
        let resolved = self.resolve(context, request)?;
        if resolved.capability.sideEffect != SideEffect::None {
            return Err(Fault::new(
                "capability.jobRequired",
                "This capability needs an approved Job",
            ));
        }
        let consumer = consumer(&authority.owner)?;
        let execution = async {
            let output = self
                .callGoverned(
                    CapabilityInvocation {
                        context: Some(context),
                        authority,
                        consumer,
                        operation: callId,
                        fingerprint: None,
                    },
                    resolved,
                    &request.input,
                    &context.control.cancel,
                )
                .await?;
            let bytes = ArmillaryCore::StableJson::toVec(&output.data).expect("validated output");
            let inputSha256 =
                digest(&ArmillaryCore::StableJson::toVec(&request.input).expect("JSON"));
            let provenance = json!({"kind":"capabilityResult","runId":context.runId,"callId":callId,"alias":request.binding,"binding":resolved.binding,"capability":resolved.capability,"instance":resolved.instance,"driverDigest":resolved.driverDigest,"inputSha256":inputSha256});
            // Provenance contains references to secrets, never credential contents.
            let artifact = self
                .artifacts
                .publish(
                    &ArmillaryCore::sessionArtifacts(&context.sessionId),
                    &bytes,
                    "application/json",
                    provenance,
                )
                .await?;
            Ok(CapabilityResult {
                binding: VersionRef {
                    id: resolved.binding.id.clone(),
                    revision: resolved.binding.revision,
                },
                capability: VersionRef {
                    id: resolved.capability.id.clone(),
                    revision: resolved.capability.revision,
                },
                instance: VersionRef {
                    id: resolved.instance.id.clone(),
                    revision: resolved.instance.revision,
                },
                model: resolved.binding.model.clone(),
                inputSha256,
                output: artifact,
                artifacts: (!output.artifacts.is_empty()).then_some(output.artifacts),
                summary: output.summary,
                usage: output.usage,
            })
        };
        tokio::select! {
            biased;
            _=context.control.cancel.cancelled()=>Err(Fault::cancelled()),
            result=tokio::time::timeout(Duration::from_secs(resolved.binding.timeoutSeconds),execution)=>result.map_err(|_|Fault::new("capability.timeout","Capability queue or execution exceeded its deadline"))?,
        }
    }
}

impl Capabilities {
    /// The validator of a bounded, self-contained schema, compiled once per content.
    pub(crate) fn validator(&self, schema: &Value) -> Result<Arc<jsonschema::Validator>> {
        fn local(value: &Value, depth: usize) -> bool {
            if depth > 32 {
                return false;
            }
            match value {
                Value::Object(object) => object.iter().all(|(key, value)| {
                    if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&key.as_str()) {
                        return value.as_str().is_some_and(|text| text.starts_with('#'));
                    }
                    if key == "$id" {
                        return false;
                    }
                    local(value, depth + 1)
                }),
                Value::Array(array) => array.iter().all(|value| local(value, depth + 1)),
                _ => true,
            }
        }
        if ArmillaryCore::StableJson::toVec(schema)
            .expect("JSON")
            .len()
            > crate::Limits::CAPABILITY_SCHEMA_BYTES
            || !local(schema, 0)
        {
            return Err(Fault::new(
                "capability.schema",
                "Schema must be bounded and contain only local references",
            ));
        }
        self.schemas
            .compiled(schema)
            .map_err(|error| Fault::new("capability.schema", error))
    }
}
/// The consumer a capability call of an execution is accounted to.
pub(crate) fn consumer(owner: &GatewayCallOwner) -> Result<&'static str> {
    match owner {
        GatewayCallOwner::Run(_) => Ok("deferent.capability"),
        GatewayCallOwner::Agent(_) => Ok("epicycle.capability"),
        GatewayCallOwner::Workflow(_) => Ok("escapement.capability"),
        GatewayCallOwner::Job(_) => Ok("job.capability"),
        _ => Err(Fault::new(
            "gateway.owner",
            "Session capability requires an execution owner",
        )),
    }
}
/// Capabilities bound to a Session; a Recipe that binds none leaves its
/// snapshot without a map, which is the empty set.
pub(crate) fn sessionBindings(snapshot: SessionSnapshot) -> BTreeMap<String, ResolvedCapability> {
    snapshot.capabilityBindings.unwrap_or_default()
}
pub(crate) fn inputSchema(snapshot: &SessionSnapshot) -> Value {
    let entries = snapshot
        .capabilityBindings
        .as_ref()
        .into_iter()
        .flat_map(|binding| binding.iter())
        .filter(|(_, binding)| {
            binding.capability.sideEffect == SideEffect::None && binding.capability.id != RETRIEVAL
        })
        .map(|(alias, binding)| (alias.clone(), binding.capability.inputSchema.clone()))
        .collect();
    taggedInputSchema("binding", "input", &entries)
}
pub(crate) fn genericInput() -> Value {
    json!({"type":"object","properties":{"binding":{"type":"string","minLength":1,"maxLength":64},"input":{}},"required":["binding","input"],"additionalProperties":false})
}

pub(crate) struct CapabilityTools {
    pub inner: Arc<crate::ResearchTools::ResearchTools>,
    pub capabilities: Arc<Capabilities>,
    pub description: Option<String>,
}
impl std::ops::Deref for CapabilityTools {
    type Target = crate::ResearchTools::ResearchTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl CapabilityTools {
    fn specification(&self, snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let description = self.description.as_ref()?;
        if snapshot.is_some_and(|snapshot| {
            snapshot.capabilityBindings.as_ref().is_none_or(|bindings| {
                bindings.values().all(|binding| {
                    binding.capability.sideEffect != SideEffect::None
                        || binding.capability.id == RETRIEVAL
                })
            })
        }) {
            return None;
        }
        let bindings = snapshot.and_then(|snapshot| snapshot.capabilityBindings.as_ref());
        // Without a Session the tool is described with its generic input schema.
        Some(ToolSpec { name:"CallCapability".into(),description:description.clone(),inputSchema:snapshot.map(inputSchema).unwrap_or_else(genericInput),outputSchema:json!({"type":"object"}),sideEffect:SideEffect::None,implementationDigest:digest(&ArmillaryCore::StableJson::toVec(&json!({"version":"capabilityTools","description":description,"bindings":bindings})).expect("JSON")),attributes:ArmillaryCore::ToolAttributePolicy::declared("capability.call",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both) })
    }
}
/// Whether a Recipe lets a workflow node call capabilities on its own: the
/// capability tool is allowed and no call waits for an approval.
pub(crate) fn callsUnattended(permissions: &PermissionPolicy) -> bool {
    let named = |names: &[String]| names.iter().any(|name| name == "CallCapability");
    named(&permissions.allowedTools) && !named(&permissions.requireApproval)
}
#[async_trait]
impl ToolHost for CapabilityTools {
    fn describe(&self) -> Vec<ToolSpec> {
        let mut tools = self.inner.describe();
        tools.extend(self.specification(None));
        tools
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut tools = self.inner.describeFor(snapshot);
        tools.extend(self.specification(Some(snapshot)));
        tools
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if call.name == "CallCapability"
            && let Some(spec) = self.specification(None)
        {
            self.capabilities
                .validator(&spec.inputSchema)?
                .validate(&call.arguments)
                .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
            return Ok(spec);
        }
        self.inner.validate(call)
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if call.name == "CallCapability" {
            let spec = self.specification(Some(&context.snapshot)).ok_or_else(|| {
                Fault::new(
                    "capability.notBound",
                    "No capabilities are enabled for this Session",
                )
            })?;
            self.capabilities
                .validator(&spec.inputSchema)?
                .validate(&call.arguments)
                .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
            let request = serde_json::from_value(call.arguments.clone())
                .map_err(|error| Fault::new("capability.input", error.to_string()))?;
            self.capabilities.resolve(context, &request)?;
            return Ok(spec);
        }
        self.inner.validateFor(context, call)
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if call.name == "CallCapability" {
            self.validateFor(context, call)?;
            return Ok(None);
        }
        self.inner.prepare(context, call).await
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if call.name == "CallCapability" {
            if preview.is_some() {
                return Err(Fault::new(
                    "tool.invalidPreview",
                    "Synchronous capability call does not accept a Job preview",
                ));
            }
            return self.invoke(context, call, events).await;
        }
        self.inner
            .invokePrepared(context, call, preview, events)
            .await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if call.name == "CallCapability" {
            self.validateFor(context, call)?;
            let request = serde_json::from_value(call.arguments.clone())
                .map_err(|error| Fault::new("capability.input", error.to_string()))?;
            let result = match events.executionAuthority() {
                Some(authority) => {
                    self.capabilities
                        .callOwned(context, &call.id, &request, &authority)
                        .await?
                }
                None => self.capabilities.call(context, &call.id, &request).await?,
            };
            return Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                artifacts: std::iter::once(result.output.clone())
                    .chain(result.artifacts.iter().flatten().cloned())
                    .collect(),
                content: json!(result),
                isError: false,
                receipt: None,
            });
        }
        self.inner.invoke(context, call, events).await
    }
}
