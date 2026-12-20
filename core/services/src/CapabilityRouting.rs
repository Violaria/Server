//! Session-pinned capability routing, validation, artifacts and tool adaptation.
use crate::*;
use ArmillaryServerPorts::{
    ArtifactPublisher, CapabilityDriver, Digest, EventSink, ResourceScheduler, TaggedInputSchema,
    ToolSpec,
};
use async_trait::async_trait;
mod Gateway;
mod Governed;
pub(crate) mod PhoneVision;
pub(crate) use Governed::CapabilityInvocation;

/// Register native capability drivers and keep the typed renderer for the Job executor.
pub(crate) fn Assemble(
    Driver: &ModelDrivers,
    Store: &Store,
    Additional: Vec<Arc<dyn CapabilityDriver>>,
) -> Result<(Arc<Capabilities>, Arc<ArmillaryDrivers::ComfyUi::ComfyUi>)> {
    let mut Drivers = ArmillaryDrivers::Capabilities::BuiltIn(&Driver.Transport);
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::TritonDriver {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::MiniCpmOcr {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::VllmVision {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::QwenAsr {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GptSoVits {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::RvcVoice {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiImages {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::SeedImages {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiImages {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiSpeech {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiMusic {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    let Links: ArmillaryServerPorts::Realtime::SharedLinks = Arc::default();
    for Provider in [
        ArmillaryDrivers::Capabilities::RealtimeProvider::OpenAi,
        ArmillaryDrivers::Capabilities::RealtimeProvider::Gemini,
    ] {
        Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::RealtimeVoice {
            Provider,
            Transport: Driver.Transport.clone(),
            Links: Links.clone(),
        }));
    }
    for Profile in [
        ArmillaryDrivers::Capabilities::VllmDecisions,
        ArmillaryDrivers::Capabilities::DeepSeekDecisions,
    ] {
        Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::Decisions {
            Transport: Driver.Transport.clone(),
            Artifacts: Arc::new(Store.clone()),
            Profile,
        }));
    }
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::SeedVideo {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiVideo {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::ComfyUiVideo {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::GeminiTranscribe {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiTranscribe {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    Drivers.push(Arc::new(ArmillaryDrivers::Capabilities::OpenAiSpeech {
        Transport: Driver.Transport.clone(),
        Artifacts: Arc::new(Store.clone()),
    }));
    let Comfy = Arc::new(ArmillaryDrivers::ComfyUi::ComfyUi(Driver.Transport.clone()));
    Drivers.push(Comfy.clone());
    Drivers.extend(Additional);
    let mut Capabilities = Capabilities::New(
        Drivers,
        Arc::new(Store.clone()),
        Driver.Transport.Scheduler.clone(),
        Store.clone(),
    )?;
    // A scoped media reader must use the same transport and credential resolver
    // as the registered vision driver. Custom registries do not opt in.
    Arc::make_mut(&mut Capabilities).VisionTransport = Some(Driver.Transport.clone());
    // Voice connections hand their audio to the realtime drivers through these links.
    Arc::make_mut(&mut Capabilities).Links = Links;
    if Capabilities
        .Manifests()
        .iter()
        .any(|Manifest| Driver.Contains(&Manifest.Id))
    {
        return Err(Fault::New(
            "Driver.Duplicate",
            "Model and capability drivers must have distinct IDs",
        ));
    }
    Ok((Capabilities, Comfy))
}

/// The capability a knowledge base serves. The model reaches it through
/// KnowledgeSearch, not through CallCapability.
pub(crate) use ArmillaryServerPorts::SourceContext::Retrieval;

#[derive(Clone)]
pub struct Capabilities {
    pub(crate) Store: Store,
    Drivers: BTreeMap<String, Arc<dyn CapabilityDriver>>,
    VisionTransport: Option<Arc<HttpTransport>>,
    Artifacts: Arc<dyn ArtifactPublisher>,
    pub Scheduler: Arc<ResourceScheduler>,
    /// The Host's compiled schemas; every Host validation point reads this one.
    pub(crate) Schemas: Arc<ArmillaryServerPorts::Schemas::SchemaCache>,
    /// Open voice connections waiting for their realtime capability call.
    pub(crate) Links: ArmillaryServerPorts::Realtime::SharedLinks,
}
impl Capabilities {
    pub fn New(
        Drivers: Vec<Arc<dyn CapabilityDriver>>,
        Artifacts: Arc<dyn ArtifactPublisher>,
        Scheduler: Arc<ResourceScheduler>,
        Store: Store,
    ) -> Result<Arc<Self>> {
        let mut Registry = BTreeMap::new();
        for Driver in Drivers {
            let Manifest = Driver.Manifest();
            ArmillaryProtocol::ValidateDocument("DriverManifest", &json!(Manifest))
                .map_err(|Error| Fault::New("Driver.Manifest", Error))?;
            if Manifest.Id.is_empty() || Registry.insert(Manifest.Id, Driver).is_some() {
                return Err(Fault::New(
                    "Driver.Duplicate",
                    "Driver IDs must be nonempty and unique",
                ));
            }
        }
        Ok(Arc::new(Self {
            Store,
            Drivers: Registry,
            VisionTransport: None,
            Artifacts,
            Scheduler,
            Schemas: Arc::default(),
            Links: Arc::default(),
        }))
    }
    pub fn Manifests(&self) -> Vec<DriverManifest> {
        self.Drivers
            .values()
            .map(|Driver| Driver.Manifest())
            .collect()
    }
    pub(crate) fn Driver(&self, Id: &str) -> Result<&Arc<dyn CapabilityDriver>> {
        self.Drivers.get(Id).ok_or_else(|| {
            Fault::New("Driver.Missing", "Capability driver is not registered").Param("Driver", Id)
        })
    }
    pub fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.ModelDefaults.is_some() {
            return Err(Fault::New(
                "Model.RecipeUnsupported",
                "Capability instances do not accept model request defaults",
            ));
        }
        self.Driver(&Instance.Driver)?.ValidateInstance(Instance)
    }
    pub fn ValidateBinding(
        &self,
        Binding: CapabilityBinding,
        Capability: CapabilityDefinition,
        Instance: BackendInstance,
    ) -> Result<()> {
        let DriverDigest = self.Driver(&Instance.Driver)?.ImplementationDigest();
        self.ValidateResolved(&ResolvedCapability {
            Binding,
            Capability,
            Instance,
            DriverDigest,
        })
    }
    pub(crate) fn ProbeQuotaBounds(
        &self,
        Instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryServerPorts::Gateway::Ledger::QuotaBound>> {
        self.Driver(&Instance.Driver)?.ProbeQuotaBounds(Instance)
    }
    pub(crate) fn ProbeUsage(&self, Instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(self.Driver(&Instance.Driver)?.ProbeUsage(Instance))
    }
    pub async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Driver(&Instance.Driver)?.Probe(Instance).await
    }
    pub fn PinService(
        &self,
        Binding: CapabilityBinding,
        Capability: CapabilityDefinition,
        Instance: BackendInstance,
    ) -> Result<ResolvedCapability> {
        let DriverDigest = self.Driver(&Instance.Driver)?.ImplementationDigest();
        let Resolved = ResolvedCapability {
            Binding,
            Capability,
            Instance,
            DriverDigest,
        };
        self.ValidateResolved(&Resolved)?;
        Ok(Resolved)
    }
    /// Space-owned embedding/reranking. The coordinator persists request identity
    /// and output before acknowledging work; no Session artifact is fabricated.
    pub async fn CallService(
        &self,
        Resolved: &ResolvedCapability,
        WorkId: &str,
        Input: &Value,
        Cancel: &CancellationToken,
    ) -> Result<ArmillaryServerPorts::CapabilityOutput> {
        let Authority = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                SessionId: None,
                Kind: "Host".into(),
                OperationId: WorkId.into(),
            }),
            Fence: None,
        };
        self.CallGoverned(
            CapabilityInvocation {
                Context: None,
                Authority: &Authority,
                Consumer: "Host.Capability",
                Operation: WorkId,
                Fingerprint: None,
            },
            Resolved,
            Input,
            Cancel,
        )
        .await
    }

    pub async fn Pin(&self, Snapshot: &mut SessionSnapshot) -> Result<()> {
        if ArmillaryServerPorts::StableJson::ToVec(&Snapshot.CapabilityBindings)
            .expect("JSON")
            .len()
            > crate::Limits::CapabilityBindingsBytes
        {
            return Err(Fault::New(
                "Binding.Limit",
                format!(
                    "Session capability composition exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::CapabilityBindingsBytes)
                ),
            ));
        }
        self.Scheduler
            .Group(
                &Snapshot.Instance.ResourceGroup,
                Snapshot.Instance.MaxConcurrency,
            )
            .await?;
        for Resolved in Snapshot
            .CapabilityBindings
            .as_mut()
            .into_iter()
            .flat_map(|Entries| Entries.values_mut())
        {
            Resolved.DriverDigest = self
                .Driver(&Resolved.Instance.Driver)?
                .ImplementationDigest();
            self.ValidateResolved(Resolved)?;
            self.Scheduler
                .Group(
                    &Resolved.Instance.ResourceGroup,
                    Resolved.Instance.MaxConcurrency,
                )
                .await?;
        }
        Ok(())
    }
    pub fn ValidateResolved(&self, Value: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Value.Instance)?;
        ArmillaryProtocol::ValidateDocument("ResolvedCapability", &json!(Value))
            .map_err(|Error| Fault::New("Binding.Invalid", Error))?;
        if Value.Binding.Capability.Id != Value.Capability.Id
            || Value.Binding.Instance.Id != Value.Instance.Id
        {
            return Err(Fault::New(
                "Binding.Identity",
                "Binding references differ from the resolved configurations",
            ));
        }
        let Driver = self.Driver(&Value.Instance.Driver)?;
        let RequiredEffect = if Driver.JobOnly() {
            SideEffect::Reconcile
        } else {
            SideEffect::None
        };
        if Value.Capability.Streaming || Value.Capability.SideEffect != RequiredEffect {
            return Err(Fault::New(
                "Capability.Unsupported",
                "Capability streaming or effect differs from its execution mode",
            ));
        }
        if Driver.ImplementationDigest() != Value.DriverDigest
            || !Driver
                .Manifest()
                .Capabilities
                .contains(&Value.Capability.Id)
        {
            return Err(Fault::New(
                "Binding.DriverChanged",
                "Pinned capability driver is unavailable or changed",
            ));
        }
        for Schema in [
            &Value.Capability.InputSchema,
            &Value.Capability.OutputSchema,
            &Value.Capability.ParametersSchema,
        ] {
            self.Validator(Schema)?;
        }
        // References inside a standalone schema would change meaning when nested
        // in a generated tool schema. Reject them before publishing that tool.
        fn Inline(Value: &Value) -> bool {
            match Value {
                Value::Object(Object) => Object.iter().all(|(Key, Value)| {
                    !["$ref", "$dynamicRef", "$recursiveRef"].contains(&Key.as_str())
                        && Inline(Value)
                }),
                Value::Array(Array) => Array.iter().all(Inline),
                _ => true,
            }
        }
        if !Inline(&Value.Capability.InputSchema) {
            return Err(Fault::New(
                "Capability.Schema",
                "Generated capability tools require inline input schemas",
            ));
        }
        self.Validator(&Value.Capability.ParametersSchema)?
            .validate(&Value.Binding.Parameters)
            .map_err(|Error| Fault::New("Binding.Parameters", Error.to_string()))?;
        Driver.Validate(Value)
    }
    pub fn Resolve<'a>(
        &self,
        Context: &'a SessionContext,
        Request: &CapabilityCall,
    ) -> Result<&'a ResolvedCapability> {
        ArmillaryProtocol::ValidateDocument("CapabilityCall", &json!(Request))
            .map_err(|Error| Fault::New("Capability.Input", Error))?;
        let Resolved = Context
            .Snapshot
            .CapabilityBindings
            .as_ref()
            .and_then(|Bindings| Bindings.get(&Request.Binding))
            .ok_or_else(|| {
                Fault::New(
                    "Capability.NotBound",
                    "Capability alias is not bound in this Session",
                )
                .Param("Binding", Request.Binding.clone())
            })?;
        // A mailbox sends only through MailSend, which asks for approval.
        if Resolved.Capability.Id == crate::RetrievalTools::MailCapability {
            return Err(Fault::New(
                "Capability.Mailbox",
                "A mailbox is used through the mail tools",
            )
            .Param("Binding", Request.Binding.clone()));
        }
        self.ValidateResolved(Resolved)?;
        if ArmillaryServerPorts::StableJson::ToVec(&Request.Input)
            .expect("JSON")
            .len()
            > crate::Limits::CapabilityInputBytes
        {
            return Err(Fault::New(
                "Capability.InputLimit",
                format!(
                    "Capability input exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::CapabilityInputBytes)
                ),
            ));
        }
        self.Validator(&Resolved.Capability.InputSchema)?
            .validate(&Request.Input)
            .map_err(|Error| Fault::New("Capability.Input", Error.to_string()))?;
        Ok(Resolved)
    }
    pub async fn Call(
        &self,
        Context: &SessionContext,
        CallId: &str,
        Request: &CapabilityCall,
    ) -> Result<CapabilityResult> {
        let Authority = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Run(GatewayRunOwner {
                Kind: "Run".into(),
                SessionId: Context.SessionId.clone(),
                RunId: Context.RunId.clone(),
                AgentExecutionId: None,
            }),
            Fence: None,
        };
        self.CallOwned(Context, CallId, Request, &Authority).await
    }
    pub(crate) async fn CallOwned(
        &self,
        Context: &SessionContext,
        CallId: &str,
        Request: &CapabilityCall,
        Authority: &ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority,
    ) -> Result<CapabilityResult> {
        let Resolved = self.Resolve(Context, Request)?;
        if Resolved.Capability.SideEffect != SideEffect::None {
            return Err(Fault::New(
                "Capability.JobRequired",
                "This capability needs an approved Job",
            ));
        }
        let Consumer = Consumer(&Authority.Owner)?;
        let Execution = async {
            let Output = self
                .CallGoverned(
                    CapabilityInvocation {
                        Context: Some(Context),
                        Authority,
                        Consumer,
                        Operation: CallId,
                        Fingerprint: None,
                    },
                    Resolved,
                    &Request.Input,
                    &Context.Control.Cancel,
                )
                .await?;
            let Bytes =
                ArmillaryServerPorts::StableJson::ToVec(&Output.Data).expect("validated output");
            let InputSha256 =
                Digest(&ArmillaryServerPorts::StableJson::ToVec(&Request.Input).expect("JSON"));
            let Provenance = json!({"Kind":"CapabilityResult","RunId":Context.RunId,"CallId":CallId,"Alias":Request.Binding,"Binding":Resolved.Binding,"Capability":Resolved.Capability,"Instance":Resolved.Instance,"DriverDigest":Resolved.DriverDigest,"InputSha256":InputSha256});
            // Provenance contains references to secrets, never credential contents.
            let Artifact = self
                .Artifacts
                .Publish(
                    &ArmillaryServerPorts::SessionArtifacts(&Context.SessionId),
                    &Bytes,
                    "application/json",
                    Provenance,
                )
                .await?;
            Ok(CapabilityResult {
                Binding: VersionRef {
                    Id: Resolved.Binding.Id.clone(),
                    Revision: Resolved.Binding.Revision,
                },
                Capability: VersionRef {
                    Id: Resolved.Capability.Id.clone(),
                    Revision: Resolved.Capability.Revision,
                },
                Instance: VersionRef {
                    Id: Resolved.Instance.Id.clone(),
                    Revision: Resolved.Instance.Revision,
                },
                Model: Resolved.Binding.Model.clone(),
                InputSha256,
                Output: Artifact,
                Artifacts: (!Output.Artifacts.is_empty()).then_some(Output.Artifacts),
                Summary: Output.Summary,
                Usage: Output.Usage,
            })
        };
        tokio::select! {
            biased;
            _=Context.Control.Cancel.cancelled()=>Err(Fault::Cancelled()),
            Result=tokio::time::timeout(Duration::from_secs(Resolved.Binding.TimeoutSeconds),Execution)=>Result.map_err(|_|Fault::New("Capability.Timeout","Capability queue or execution exceeded its deadline"))?,
        }
    }
}

impl Capabilities {
    /// The validator of a bounded, self-contained schema, compiled once per content.
    pub(crate) fn Validator(&self, Schema: &Value) -> Result<Arc<jsonschema::Validator>> {
        fn Local(Value: &Value, Depth: usize) -> bool {
            if Depth > 32 {
                return false;
            }
            match Value {
                Value::Object(Object) => Object.iter().all(|(Key, Value)| {
                    if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&Key.as_str()) {
                        return Value.as_str().is_some_and(|Text| Text.starts_with('#'));
                    }
                    if Key == "$id" {
                        return false;
                    }
                    Local(Value, Depth + 1)
                }),
                Value::Array(Array) => Array.iter().all(|Value| Local(Value, Depth + 1)),
                _ => true,
            }
        }
        if ArmillaryServerPorts::StableJson::ToVec(Schema)
            .expect("JSON")
            .len()
            > crate::Limits::CapabilitySchemaBytes
            || !Local(Schema, 0)
        {
            return Err(Fault::New(
                "Capability.Schema",
                "Schema must be bounded and contain only local references",
            ));
        }
        self.Schemas
            .Compiled(Schema)
            .map_err(|Error| Fault::New("Capability.Schema", Error))
    }
}
/// The consumer a capability call of an execution is accounted to.
pub(crate) fn Consumer(Owner: &GatewayCallOwner) -> Result<&'static str> {
    match Owner {
        GatewayCallOwner::Run(_) => Ok("Deferent.Capability"),
        GatewayCallOwner::Agent(_) => Ok("Epicycle.Capability"),
        GatewayCallOwner::Workflow(_) => Ok("Escapement.Capability"),
        GatewayCallOwner::Job(_) => Ok("Job.Capability"),
        _ => Err(Fault::New(
            "Gateway.Owner",
            "Session capability requires an execution owner",
        )),
    }
}
/// Capabilities bound to a Session; a Recipe that binds none leaves its
/// snapshot without a map, which is the empty set.
pub(crate) fn SessionBindings(Snapshot: SessionSnapshot) -> BTreeMap<String, ResolvedCapability> {
    match Snapshot.CapabilityBindings {
        Some(Explicit) => Explicit,
        // Missing bindings expose no capabilities.
        None => Default::default(),
    }
}
/// Whether `CallCapability` calls a binding: knowledge bases and mailboxes
/// have tools of their own.
fn Callable(Binding: &ResolvedCapability) -> bool {
    Binding.Capability.SideEffect == SideEffect::None
        && Binding.Capability.Id != Retrieval
        && Binding.Capability.Id != crate::RetrievalTools::MailCapability
}
/// The input schemas of the bindings `CallCapability` calls, by alias.
fn CallableInputs(Snapshot: &SessionSnapshot) -> BTreeMap<String, Value> {
    Snapshot
        .CapabilityBindings
        .as_ref()
        .into_iter()
        .flat_map(|Binding| Binding.iter())
        .filter(|(_, Binding)| Callable(Binding))
        .map(|(Alias, Binding)| (Alias.clone(), Binding.Capability.InputSchema.clone()))
        .collect()
}
pub(crate) fn InputSchema(Snapshot: &SessionSnapshot) -> Value {
    TaggedInputSchema("Binding", "Input", &CallableInputs(Snapshot))
}
/// The input of a capability Job. A Session that grants `CallCapability`
/// reads each binding's input schema there, so the Job names the bindings
/// alone; otherwise the Job carries the schemas itself.
pub(crate) fn JobInputSchema(Snapshot: &SessionSnapshot) -> Value {
    let Entries = CallableInputs(Snapshot);
    if !Snapshot
        .Recipe
        .Permissions
        .AllowedTools
        .iter()
        .any(|Name| Name == "CallCapability")
    {
        return TaggedInputSchema("Binding", "Input", &Entries);
    }
    let Input = if Entries.values().all(|Schema| Schema["type"] == "object") {
        json!({"type":"object","description":"The binding's input, as CallCapability describes it."})
    } else {
        json!({"description":"The binding's input, as CallCapability describes it."})
    };
    json!({"type":"object","properties":{"Binding":{"type":"string","enum":Entries.keys().collect::<Vec<_>>()},"Input":Input},"required":["Binding","Input"],"additionalProperties":false})
}
pub(crate) fn GenericInput() -> Value {
    json!({"type":"object","properties":{"Binding":{"type":"string","minLength":1,"maxLength":64},"Input":{}},"required":["Binding","Input"],"additionalProperties":false})
}

pub(crate) struct CapabilityTools {
    pub Inner: Arc<crate::ResearchTools::ResearchTools>,
    pub Capabilities: Arc<Capabilities>,
    pub Description: Option<String>,
}
impl std::ops::Deref for CapabilityTools {
    type Target = crate::ResearchTools::ResearchTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl CapabilityTools {
    fn Specification(&self, Snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let Description = self.Description.as_ref()?;
        if Snapshot.is_some_and(|Snapshot| {
            Snapshot
                .CapabilityBindings
                .as_ref()
                .is_none_or(|Bindings| Bindings.values().all(|Binding| !Callable(Binding)))
        }) {
            return None;
        }
        let Bindings = Snapshot.and_then(|Snapshot| Snapshot.CapabilityBindings.as_ref());
        // Without a Session the tool is described with its generic input schema.
        Some(ToolSpec { Name:"CallCapability".into(),Description:Description.clone(),InputSchema:Snapshot.map_or_else(GenericInput, InputSchema),OutputSchema:json!({"type":"object"}),SideEffect:SideEffect::None,ImplementationDigest:Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!({"Version":"capabilityTools","Description":Description,"Bindings":Bindings})).expect("JSON")),Attributes:ArmillaryServerPorts::ToolAttributePolicy::Declared("Capability.Call",ArmillaryProtocol::ToolApprovalKind::Effect,ArmillaryProtocol::ToolScope::Both),Freeform:None })
    }
}
/// Whether a Recipe lets a workflow node call capabilities on its own: the
/// capability tool is allowed and no call waits for an approval.
pub(crate) fn CallsUnattended(Permissions: &PermissionPolicy) -> bool {
    let Named = |Names: &[String]| Names.iter().any(|Name| Name == "CallCapability");
    Named(&Permissions.AllowedTools) && !Named(&Permissions.RequireApproval)
}
#[async_trait]
impl ToolHost for CapabilityTools {
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.Describe();
        Tools.extend(self.Specification(None));
        Tools
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.DescribeFor(Snapshot);
        Tools.extend(self.Specification(Some(Snapshot)));
        Tools
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if Call.Name == "CallCapability"
            && let Some(Spec) = self.Specification(None)
        {
            self.Capabilities
                .Validator(&Spec.InputSchema)?
                .validate(&Call.Arguments)
                .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
            return Ok(Spec);
        }
        self.Inner.Validate(Call)
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if Call.Name == "CallCapability" {
            let Spec = self.Specification(Some(&Context.Snapshot)).ok_or_else(|| {
                Fault::New(
                    "Capability.NotBound",
                    "No capabilities are enabled for this Session",
                )
            })?;
            self.Capabilities
                .Validator(&Spec.InputSchema)?
                .validate(&Call.Arguments)
                .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
            let Request = serde_json::from_value(Call.Arguments.clone())
                .map_err(|Error| Fault::New("Capability.Input", Error.to_string()))?;
            self.Capabilities.Resolve(Context, &Request)?;
            return Ok(Spec);
        }
        self.Inner.ValidateFor(Context, Call)
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if Call.Name == "CallCapability" {
            self.ValidateFor(Context, Call)?;
            return Ok(None);
        }
        self.Inner.Prepare(Context, Call).await
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if Call.Name == "CallCapability" {
            if Preview.is_some() {
                return Err(Fault::New(
                    "Tool.InvalidPreview",
                    "Synchronous capability call does not accept a Job preview",
                ));
            }
            return self.Invoke(Context, Call, Events).await;
        }
        self.Inner
            .InvokePrepared(Context, Call, Preview, Events)
            .await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if Call.Name == "CallCapability" {
            self.ValidateFor(Context, Call)?;
            let Request = serde_json::from_value(Call.Arguments.clone())
                .map_err(|Error| Fault::New("Capability.Input", Error.to_string()))?;
            let Result = match Events.ExecutionAuthority() {
                Some(Authority) => {
                    self.Capabilities
                        .CallOwned(Context, &Call.Id, &Request, &Authority)
                        .await?
                }
                None => self.Capabilities.Call(Context, &Call.Id, &Request).await?,
            };
            return Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Artifacts: std::iter::once(Result.Output.clone())
                    .chain(Result.Artifacts.iter().flatten().cloned())
                    .collect(),
                Content: json!(Result),
                IsError: false,
                Receipt: None,
            });
        }
        self.Inner.Invoke(Context, Call, Events).await
    }
}
