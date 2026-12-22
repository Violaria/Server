//! Versioned model and tool nodes use existing ports with a private durable transcript.
use crate::*;
use ArmillaryServerPorts::{
    Digest, EventSink, LanguageModel,
    Workflow::{NodeContext, NodeExecutor, NodeSpec},
};
use async_trait::async_trait;
type SourceHost = Arc<ServiceLink<Host>>;

pub(crate) fn Nodes(
    Store: Store,
    Model: Arc<ModelDrivers>,
    Inference: Arc<dyn LanguageModel>,
    Tools: Arc<dyn ToolHost>,
    Hooks: Arc<crate::Hooks::Hooks>,
    Host: SourceHost,
    SandboxWorkers: Vec<ToolDefinition>,
) -> Vec<Arc<dyn NodeExecutor>> {
    let mut Nodes: Vec<Arc<dyn NodeExecutor>> = Vec::new();
    for Effects in [false, true] {
        Nodes.push(Arc::new(AgentNode {
            Store: Store.clone(),
            Model: Model.clone(),
            Inference: Inference.clone(),
            Tools: Tools.clone(),
            Hooks: Hooks.clone(),
            Host: Host.clone(),
            Effects,
            Memory: false,
        }));
        Nodes.push(Arc::new(AgentNode {
            Store: Store.clone(),
            Model: Model.clone(),
            Inference: Inference.clone(),
            Tools: Tools.clone(),
            Hooks: Hooks.clone(),
            Host: Host.clone(),
            Effects,
            Memory: true,
        }));
        Nodes.push(Arc::new(ToolNode {
            Store: Store.clone(),
            Inference: Inference.clone(),
            Tools: Tools.clone(),
            Hooks: Hooks.clone(),
            Host: Host.clone(),
            Effects,
        }));
    }
    let Advisor = Arc::new(AdvisorNode(AgentNode {
        Store: Store.clone(),
        Model,
        Inference: Inference.clone(),
        Tools: Tools.clone(),
        Hooks: Hooks.clone(),
        Host: Host.clone(),
        Effects: true,
        Memory: false,
    }));
    Nodes.push(Advisor.clone());
    Nodes.push(Arc::new(MemoryDraftNode {
        Store: Store.clone(),
        Advisor,
    }));
    Nodes.push(Arc::new(SandboxCodeNode {
        Runner: ToolNode {
            Store,
            Inference,
            Tools,
            Hooks,
            Host,
            Effects: true,
        },
        Workers: SandboxWorkers,
    }));
    Nodes
}
fn SelectedTools(
    Tools: &dyn ToolHost,
    Snapshot: &SessionSnapshot,
    Names: &[String],
    Effects: bool,
) -> Result<Vec<ToolDefinition>> {
    let Current = Tools.DescribeFor(Snapshot);
    let mut Selected = Vec::new();
    for Name in Names {
        if Selected
            .iter()
            .any(|Selected: &ToolDefinition| &Selected.Name == Name)
        {
            return Err(Fault::New(
                "Workflow.Permission",
                "Node tool names must be unique",
            ));
        }
        let Spec = Current
            .iter()
            .find(|Spec| &Spec.Name == Name)
            .ok_or_else(|| Fault::New("Workflow.Tool", "Node tool is not registered"))?;
        if !Snapshot.Recipe.Permissions.AllowedTools.contains(Name)
            || (!Effects
                && (Snapshot.Recipe.Permissions.RequireApproval.contains(Name)
                    || Spec.SideEffect != SideEffect::None))
            || (Effects
                && Spec.Attributes.GatesNodeEffect(&Spec.SideEffect)
                && !Snapshot.Recipe.Permissions.RequireApproval.contains(Name))
        {
            return Err(Fault::New(
                "Workflow.Permission",
                "Node tool authorization or approval requirements are not satisfied",
            )
            .Param("Tool", Name.clone()));
        }
        if Snapshot
            .ToolDefinitions
            .iter()
            .find(|Definition| &Definition.Name == Name)
            != Some(Spec)
        {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Node tool differs from the Session snapshot",
            ));
        }
        Selected.push(Spec.clone());
    }
    Ok(Selected)
}
/// Retry authority a node configured with these tools declares. Each tool must
/// declare it in its own attributes; a tool the host does not describe, or one
/// that only lacks side effects, does not qualify.
fn DeclaredRetrySafety(Tools: &dyn ToolHost, Names: &[String]) -> WorkflowRetrySafety {
    let Described = Tools.Describe();
    let Declared = Names.iter().all(|Name| {
        Described.iter().any(|Spec| {
            &Spec.Name == Name
                && Spec.SideEffect == SideEffect::None
                && Spec.Attributes.RetrySafety == Some(WorkflowRetrySafety::ReadOnly)
        })
    });
    if Declared {
        WorkflowRetrySafety::ReadOnly
    } else {
        WorkflowRetrySafety::Never
    }
}
struct ScopedTools {
    Base: Arc<dyn ToolHost>,
    Host: SourceHost,
    Definitions: Vec<ToolDefinition>,
    Scope: String,
    Effects: bool,
}
#[async_trait]
impl ToolHost for ScopedTools {
    async fn LoadSourceMemory(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        let Host = self
            .Host
            .Resolve()
            .ok_or_else(|| Fault::New("Host.Closed", "Host is no longer available"))?;
        Host.Memory.LoadSourceContext(Context, Messages).await
    }
    async fn SourceMemoryEvidence(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        let Host = self
            .Host
            .Resolve()
            .ok_or_else(|| Fault::New("Host.Closed", "Host is no longer available"))?;
        Host.Memory.SourceContextEvidence(Context).await
    }
    fn Describe(&self) -> Vec<ToolDefinition> {
        self.Definitions.clone()
    }
    fn Validate(&self, _Call: &ToolCall) -> Result<ToolDefinition> {
        Err(Fault::New(
            "Workflow.Context",
            "Node tools require a Session context",
        ))
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolDefinition> {
        let Pinned = self
            .Definitions
            .iter()
            .find(|Spec| Spec.Name == Call.Name)
            .ok_or_else(|| Fault::New("Permission.Denied", "Tool is outside the node allowlist"))?;
        let Current = self.Base.ValidateFor(Context, Call)?;
        if &Current != Pinned || (!self.Effects && Current.SideEffect != SideEffect::None) {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Node tool definition changed",
            ));
        }
        Ok(Current)
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        let Spec = self.ValidateFor(Context, Call)?;
        let Preview = self
            .Base
            .Prepare(Context, &self.Scoped(Call, &Spec))
            .await?;
        if (!self.Effects && Preview.is_some())
            || (Spec.SideEffect != SideEffect::None && Preview.is_none())
        {
            return Err(Fault::New(
                "Workflow.Preview",
                "Effect calls require a preview and version-two nodes",
            ));
        }
        Ok(Preview)
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        self.InvokePrepared(Context, Call, None, Events).await
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let Spec = self.ValidateFor(Context, Call)?;
        let Scoped = self.Scoped(Call, &Spec);
        let mut Result = self
            .Base
            .InvokePrepared(Context, &Scoped, Preview, Events)
            .await?;
        if Result.CallId != Scoped.Id || Result.Name != Call.Name {
            return Err(Fault::New(
                "Tool.ResultMismatch",
                "Node tool returned another identity",
            ));
        }
        Result.CallId = Call.Id.clone();
        Ok(Result)
    }
}
impl ScopedTools {
    fn Scoped(&self, Call: &ToolCall, Spec: &ToolDefinition) -> ToolCall {
        // A tool that records its own calls already keys them by the workflow
        // owner and step identity.
        if Spec.Attributes.SelfRecorded {
            return Call.clone();
        }
        let mut Call = Call.clone();
        Call.Id = format!(
            "wf_{}",
            Digest(format!("{}:{}", self.Scope, Call.Id).as_bytes())
        );
        Call
    }
}
fn Runtime(
    Model: Arc<dyn LanguageModel>,
    Tools: Arc<dyn ToolHost>,
    Context: &NodeContext,
    Selected: Vec<ToolDefinition>,
    Effects: bool,
    Host: SourceHost,
    Hooks: Arc<crate::Hooks::Hooks>,
) -> Runtime {
    Runtime {
        Model,
        Tools: Arc::new(ScopedTools {
            Base: Tools,
            Host,
            Effects,
            Definitions: Selected,
            Scope: format!("{}:{}", Context.WorkflowId, Context.StepPath),
        }),
        Hooks: crate::Hooks::ScopedHooks::Workflow(Hooks, &Context.WorkflowId),
    }
}
fn Restrict(Snapshot: &mut SessionSnapshot, Selected: Vec<ToolDefinition>) {
    Snapshot.Recipe.SourceMemory = None;
    Snapshot.MemoryArchives = None;
    Snapshot.SourceMemoryContext = None;
    Snapshot.SourceMemoryExecution = None;
    Snapshot.SourceMemoryContributions = None;
    Snapshot.Prompts.remove("Memory");
    Snapshot.Prompts.remove("SourceMemory");
    Snapshot.Recipe.Prompts.remove("SourceMemory");
    Snapshot.Recipe.Permissions.NativeTools = None;
    Snapshot.Recipe.Permissions.AllowedTools = Selected
        .iter()
        .map(|Selected| Selected.Name.clone())
        .collect();
    Snapshot
        .Recipe
        .Permissions
        .RequireApproval
        .retain(|Name| Snapshot.Recipe.Permissions.AllowedTools.contains(Name));
    Snapshot.ToolDefinitions = Selected;
}

/// The configuration of an Agent node as its schema admits it. Decoded once
/// at every entry; a value the schema would refuse is a fault, never a default.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentNodeConfig {
    Model: Option<String>,
    Prompt: Option<String>,
    /// An omitted list grants no tools.
    #[serde(default)]
    Tools: Vec<String>,
    MaxTurns: u64,
    MaxOutputTokens: u64,
    MaxTokensPerTurn: u64,
    NativeTools: Option<Vec<NativeToolPermission>>,
    SourceMemoryRole: Option<String>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolNodeConfig {
    Tool: String,
}
pub(crate) fn NodeConfig<T: serde::de::DeserializeOwned>(Config: &Value) -> Result<T> {
    serde_json::from_value(Config.clone())
        .map_err(|Error| Fault::New("Workflow.Config", Error.to_string()))
}

struct AgentNode {
    Effects: bool,
    Memory: bool,
    Store: Store,
    Model: Arc<ModelDrivers>,
    Inference: Arc<dyn LanguageModel>,
    Tools: Arc<dyn ToolHost>,
    Hooks: Arc<crate::Hooks::Hooks>,
    Host: SourceHost,
}
impl AgentNode {
    fn Snapshot(&self, Parent: &SessionSnapshot, Config: &Value) -> Result<SessionSnapshot> {
        let Config: AgentNodeConfig = NodeConfig(Config)?;
        let mut Snapshot = Parent.clone();
        if let Some(Alias) = Config.Model.as_deref() {
            let Model = Parent
                .ModelBindings
                .as_ref()
                .and_then(|ModelBindings| ModelBindings.get(Alias))
                .ok_or_else(|| {
                    Fault::New(
                        "Workflow.Model",
                        "Agent model alias is not bound in the Session",
                    )
                })?;
            Snapshot.Binding = Model.Binding.clone();
            Snapshot.Instance = Model.Instance.clone();
        }
        self.Model
            .ValidateBinding(&Snapshot.Instance, &Snapshot.Binding)?;
        if let Some(Alias) = Config.Prompt.as_deref() {
            let Prompt = Parent.Recipe.Prompts.get(Alias).ok_or_else(|| {
                Fault::New(
                    "Workflow.Prompt",
                    "Agent prompt alias is not bound in the Session",
                )
            })?;
            Snapshot.Prompts.clear();
            if Prompt.Mode == PromptMode::Reference {
                Snapshot.Prompts.insert(
                    "System".into(),
                    Parent
                        .Prompts
                        .get(Alias)
                        .ok_or_else(|| Fault::New("Workflow.Prompt", "Pinned prompt is missing"))?
                        .clone(),
                );
            }
        }
        let Turns = Config.MaxTurns;
        let Tokens = Config.MaxOutputTokens;
        let PerTurn = Config.MaxTokensPerTurn;
        if Turns == 0
            || Turns > 16
            || Turns > Parent.Recipe.Budget.MaxTurns
            || Tokens == 0
            || Tokens > crate::Limits::NodeOutputTokens
            || Tokens > Parent.Recipe.Budget.MaxOutputTokens
            || PerTurn == 0
            || PerTurn > crate::Limits::NodeTurnTokens
            || PerTurn > Tokens
            || PerTurn > Snapshot.Binding.MaxOutputTokens
        {
            return Err(Fault::New(
                "Workflow.Budget",
                "Agent budget exceeds Session or selected model limits",
            ));
        }
        let Selected = SelectedTools(self.Tools.as_ref(), Parent, &Config.Tools, self.Effects)?;
        Restrict(&mut Snapshot, Selected);
        let NativeTools = Config.NativeTools;
        ArmillaryServerPorts::NativeTools::RequireSubset(
            NativeTools.as_deref(),
            Parent.Recipe.Permissions.NativeTools.as_deref(),
        )?;
        Snapshot.Recipe.Permissions.NativeTools = NativeTools;
        if self.Memory {
            let Role = Config
                .SourceMemoryRole
                .as_deref()
                .and_then(|Alias| Parent.AgentDefinitions.as_ref()?.get(Alias))
                .ok_or_else(|| {
                    Fault::New(
                        "Memory.RoleBinding",
                        "Workflow memory role is not bound in this Session",
                    )
                })?;
            if Role.Definition.SourceMemory.is_none() {
                return Err(Fault::New(
                    "Memory.RoleBinding",
                    "Workflow role has no source memory policy",
                ));
            }
            ArmillaryServerPorts::MemoryAccessRules::Install(&mut Snapshot, Role)?;
        }
        Snapshot.Recipe.Budget.MaxTurns = Turns;
        Snapshot.Recipe.Budget.MaxOutputTokens = Tokens;
        Ok(Snapshot)
    }
}
#[async_trait]
impl NodeExecutor for AgentNode {
    /// Model replies are confirmed before reuse and unknown samples never
    /// retry, so the Agent's own loop qualifies; every tool it may call and the
    /// absence of provider-hosted tools decide the rest.
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let Spec = self.Specification();
        let Parsed: AgentNodeConfig = NodeConfig(Config)?;
        let RetrySafety = if self.Effects
            || Parsed
                .NativeTools
                .as_ref()
                .is_some_and(|Tools| !Tools.is_empty())
        {
            WorkflowRetrySafety::Never
        } else {
            DeclaredRetrySafety(self.Tools.as_ref(), &Parsed.Tools)
        };
        Ok(WorkflowResolvedNode {
            Kind: Spec.Kind,
            ImplementationDigest: Spec.ImplementationDigest,
            InputSchema: Spec.InputSchema,
            OutputSchema: Spec.OutputSchema,
            RetrySafety,
        })
    }
    async fn FailureCertainty(
        &self,
        Context: &NodeContext,
        _Failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        if self.Effects {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        self.Store.WorkflowRetryCertainty(Context).await
    }

    fn JournalsEffects(&self) -> bool {
        self.Effects
    }
    fn Specification(&self) -> NodeSpec {
        let Kind = match (self.Memory, self.Effects) {
            (false, false) => "Agent",
            (false, true) => "AgentWithEffects",
            (true, false) => "AgentMemory",
            (true, true) => "AgentMemoryWithEffects",
        };
        let mut Spec = NodeSpec {
            Kind: Kind.into(),
            ImplementationDigest: Digest(format!("armillary-workflow-{Kind}").as_bytes()),
            SideEffect: if self.Effects {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            ConfigSchema: json!({"type":"object","properties":{"Model":{"type":"string","minLength":1,"maxLength":64},"Prompt":{"type":"string","minLength":1,"maxLength":64},"Tools":{"type":"array","maxItems":16,"uniqueItems":true,"items":{"type":"string","minLength":1,"maxLength":128}},"MaxTurns":{"type":"integer","minimum":1,"maximum":16},"MaxOutputTokens":{"type":"integer","minimum":1,"maximum":32768},"MaxTokensPerTurn":{"type":"integer","minimum":1,"maximum":16384}},"required":["MaxTurns","MaxOutputTokens","MaxTokensPerTurn"],"additionalProperties":false}),
            InputSchema: json!({"type":"string","minLength":1,"maxLength":65536}),
            OutputSchema: json!({"type":"object","properties":{"Text":{"type":"string"},"Turns":{"type":"integer"},"ChargedTokens":{"type":"integer"},"Artifacts":{"type":"array"}},"required":["Text","Turns","ChargedTokens","Artifacts"],"additionalProperties":false}),
        };
        Spec.ConfigSchema["properties"]["NativeTools"] = json!({"type":"array","maxItems":32,"uniqueItems":true,"items":{"type":"object","properties":{"Driver":{"type":"string","minLength":1,"maxLength":128},"Tool":{"type":"string","minLength":1,"maxLength":128}},"required":["Driver","Tool"],"additionalProperties":false}});
        if self.Memory {
            Spec.ConfigSchema["properties"]["SourceMemoryRole"] =
                json!({"type":"string","minLength":1,"maxLength":64});
            Spec.ConfigSchema["required"]
                .as_array_mut()
                .expect("schema required")
                .push(json!("SourceMemoryRole"));
        }
        Spec
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        self.Snapshot(Snapshot, Config).map(|_| ())
    }
    fn Dependencies(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<Option<Value>> {
        let Resolved = self.Snapshot(Snapshot, Config)?;
        let mut Dependencies = json!({"Binding":Resolved.Binding,"Instance":Resolved.Instance,"Prompts":Resolved.Prompts,"Tools":Resolved.ToolDefinitions,"Budget":Resolved.Recipe.Budget,"Driver":self.Model.ImplementationDigest(&Resolved.Instance.Driver)?});
        if let Some(Grants) = &Resolved.Recipe.Permissions.NativeTools {
            Dependencies["NativeTools"] = json!(Grants);
        }
        if self.Effects {
            Dependencies["Permissions"] = json!(Resolved.Recipe.Permissions);
        }
        if self.Memory {
            Dependencies["SourceMemory"] = json!({"Policy":Resolved.Recipe.SourceMemory,"Archives":Resolved.MemoryArchives,"Role":NodeConfig::<AgentNodeConfig>(Config)?.SourceMemoryRole.and_then(|Alias|Snapshot.AgentDefinitions.as_ref()?.get(&Alias))});
        }
        Ok(Some(Dependencies))
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        let mut Context = Context.clone();
        Context.Session.Snapshot = self.Snapshot(&Context.Session.Snapshot, Config)?;
        if self.Memory {
            Context.Session.Snapshot.SourceMemoryExecution =
                Some(MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                    Kind: "Workflow".into(),
                    JobId: Context.WorkflowId.clone(),
                    StepPath: Context.StepPath.clone(),
                }));
        }
        Context.Session.ModelControls = None;
        let Snapshot = &Context.Session.Snapshot;
        let Request = json!({"Model":Snapshot.Binding.ProviderModel,"Binding":{"Id":Snapshot.Binding.Id,"Revision":Snapshot.Binding.Revision},"Instance":{"Id":Snapshot.Instance.Id,"Revision":Snapshot.Instance.Revision},"Prompt":Snapshot.Prompts.get("System").map(|Prompts|&Prompts.Reference)});
        let Journal = self
            .Store
            .WorkflowJournal(
                Context.clone(),
                Some(
                    Input
                        .as_str()
                        .ok_or_else(|| Fault::New("Workflow.Input", "Agent input must be text"))?,
                ),
                Request,
            )
            .await?;
        let Runtime = Runtime(
            self.Inference.clone(),
            self.Tools.clone(),
            &Context,
            Snapshot.ToolDefinitions.clone(),
            self.Effects,
            self.Host.clone(),
            self.Hooks.clone(),
        );
        let Executor = self
            .Host
            .Resolve()
            .ok_or_else(|| Fault::New("Host.Closed", "Host is no longer available"))?
            .Executors
            .Agents
            .clone();
        let mut Output = Executor
            .Execute(
                &Runtime,
                &Context.Session,
                Journal.as_ref(),
                NodeConfig::<AgentNodeConfig>(Config)?.MaxTokensPerTurn,
            )
            .await?;
        let Messages = self
            .Store
            .WorkflowTranscript(
                &Context.Session.SessionId,
                &Context.WorkflowId,
                &Context.StepPath,
            )
            .await?;
        let Artifact=self.Store.PublishArtifact(&Context.Session.SessionId,&ArmillaryServerPorts::StableJson::ToVec(&Messages).expect("JSON"),"application/json",json!({"Kind":"WorkflowAgentTranscript","JobId":Context.WorkflowId,"StepPath":Context.StepPath})).await?;
        let mut Artifacts = vec![Artifact];
        for Media in Messages
            .iter()
            .flat_map(|Message| &Message.Blocks)
            .filter_map(|Block| Block.Artifact.as_ref())
        {
            if !Artifacts.iter().any(|Artifact| Artifact.Id == Media.Id) {
                Artifacts.push(Media.clone());
            }
        }
        Output["Artifacts"] = json!(Artifacts);
        Ok(Output)
    }
}
struct ToolNode {
    Effects: bool,
    Store: Store,
    Inference: Arc<dyn LanguageModel>,
    Tools: Arc<dyn ToolHost>,
    Hooks: Arc<crate::Hooks::Hooks>,
    Host: SourceHost,
}

struct AdvisorNode(AgentNode);

impl AdvisorNode {
    fn AgentConfig(Config: &Value) -> Value {
        json!({
            "Model":Config["Model"],"Prompt":Config["Prompt"],"MaxTurns":1,
            "MaxOutputTokens":Config["MaxOutputTokens"],"MaxTokensPerTurn":Config["MaxOutputTokens"]
        })
    }

    fn ValidateTarget(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        let Selected = self.0.Snapshot(Snapshot, &Self::AgentConfig(Config))?;
        let Route =
            ArmillaryServerPorts::Gateway::Selection::RouteFor(&Selected).ok_or_else(|| {
                Fault::New(
                    "Gateway.ModelRoute",
                    "Advisor requires a configured model route",
                )
            })?;
        if !Route.Targets.iter().all(|Target| matches!(Target, GatewayFrozenTarget::Model(Model) if Model.Model.Binding.Recipe.as_ref().is_some_and(|Recipe| ArmillaryServerPorts::SingleMessageProfile(&Recipe.Profile) && Recipe.CandidateSelection.is_none()))) {
            return Err(Fault::New("Workflow.Model", "Every advisor route candidate must produce a single result without a selector"));
        }
        Ok(())
    }
}

#[async_trait]
impl NodeExecutor for AdvisorNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Advisor".into(),
            ImplementationDigest: Digest(b"armillaryWorkflowAdvisor"),
            ConfigSchema: json!({
                "type":"object","properties":{
                    "Model":{"type":"string","minLength":1,"maxLength":64},
                    "Prompt":{"type":"string","minLength":1,"maxLength":64},
                    "MaxOutputTokens":{"type":"integer","minimum":1,"maximum":crate::Limits::NodeTurnTokens}
                },"required":["Model","Prompt","MaxOutputTokens"],"additionalProperties":false
            }),
            InputSchema: json!({
                "type":"object","properties":{
                    "Question":{"type":"string","minLength":1,"maxLength":8192},
                    "Context":{"type":"string","maxLength":32768}
                },"required":["Question","Context"],"additionalProperties":false
            }),
            OutputSchema: self.0.Specification().OutputSchema,
            SideEffect: SideEffect::Reconcile,
        }
    }
    fn JournalsEffects(&self) -> bool {
        true
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        self.ValidateTarget(Snapshot, Config)
    }
    fn Dependencies(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<Option<Value>> {
        self.ValidateTarget(Snapshot, Config)?;
        self.0.Dependencies(Snapshot, &Self::AgentConfig(Config))
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        let Input = ArmillaryServerPorts::StableJson::ToString(Input)
            .map_err(|Error| Fault::New("Workflow.Input", Error.to_string()))?;
        self.0
            .Execute(Context, &Self::AgentConfig(Config), &Value::String(Input))
            .await
    }
}

struct SandboxCodeNode {
    Runner: ToolNode,
    Workers: Vec<ToolDefinition>,
}

/// Source selection belongs to the frozen archive binding, not the model.
struct MemoryDraftNode {
    Store: Store,
    Advisor: Arc<AdvisorNode>,
}

impl MemoryDraftNode {
    fn Archive<'a>(
        &self,
        Snapshot: &'a SessionSnapshot,
        Config: &Value,
    ) -> Result<&'a MemoryArchiveDefinition> {
        let Alias = Config["Archive"].as_str().ok_or_else(|| {
            Fault::New(
                "Workflow.Config",
                "Memory draft requires an archive binding",
            )
        })?;
        Snapshot
            .MemoryArchives
            .as_ref()
            .and_then(|Archives| Archives.get(Alias))
            .ok_or_else(|| {
                Fault::New(
                    "Workflow.Permission",
                    "Archive is not bound in this Session",
                )
            })
    }
}

#[async_trait]
impl NodeExecutor for MemoryDraftNode {
    fn Specification(&self) -> NodeSpec {
        let mut Spec = self.Advisor.Specification();
        Spec.Kind = "MemoryDraft".into();
        Spec.ImplementationDigest = Digest(b"armillaryWorkflowMemoryDraft");
        Spec.ConfigSchema["properties"]["Archive"] =
            json!({"type":"string","minLength":1,"maxLength":64});
        Spec.ConfigSchema["required"]
            .as_array_mut()
            .expect("schema")
            .push(json!("Archive"));
        let Source = ArmillaryServerPorts::Workflow::ProtocolSchema("MemorySourceRef");
        Spec.InputSchema = json!({
            "$defs":Source["$defs"],"type":"object","properties":{
                "Question":{"type":"string","minLength":1,"maxLength":8192},
                "Sources":{"type":"array","items":{"$ref":"#/$defs/MemorySourceRef"},"minItems":1,"maxItems":8,"uniqueItems":true}
            },"required":["Question","Sources"],"additionalProperties":false
        });
        Spec.OutputSchema["$defs"] = Source["$defs"].clone();
        Spec.OutputSchema["properties"]["Sources"] =
            json!({"type":"array","items":{"$ref":"#/$defs/MemorySourceRef"}});
        Spec.OutputSchema["required"]
            .as_array_mut()
            .expect("schema")
            .push(json!("Sources"));
        Spec
    }
    fn JournalsEffects(&self) -> bool {
        true
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        self.Archive(Snapshot, Config)?;
        self.Advisor.ValidateSession(Snapshot, Config)
    }
    fn Dependencies(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<Option<Value>> {
        Ok(Some(json!({
            "Archive":self.Archive(Snapshot,Config)?,
            "Model":self.Advisor.Dependencies(Snapshot,Config)?
        })))
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        const MaxSourceBytes: usize = 16 * 1024;
        let Sources: Vec<MemorySourceRef> = serde_json::from_value(Input["Sources"].clone())
            .map_err(|Error| Fault::New("Workflow.Input", Error.to_string()))?;
        let Documents = self
            .Store
            .ReadCurrentMemorySources(
                self.Archive(&Context.Session.Snapshot, Config)?,
                &Context.Session.WorkspaceId,
                &Sources,
                MaxSourceBytes,
            )
            .await?;
        let Selected = Documents
            .into_iter()
            .map(|Document| json!({"Source":Document.Version.Source,"Content":Document.Content}))
            .collect::<Vec<_>>();
        let Evidence = ArmillaryServerPorts::StableJson::ToString(&Selected)
            .map_err(|Error| Fault::New("Workflow.Input", Error.to_string()))?;
        if Evidence.len() > 32768 {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                "Serialized source evidence exceeds the draft limit",
            ));
        }
        let mut Result = self
            .Advisor
            .Execute(
                Context,
                Config,
                &json!({"Question":Input["Question"],"Context":Evidence}),
            )
            .await?;
        Result["Sources"] = json!(Sources);
        Ok(Result)
    }
}

impl SandboxCodeNode {
    fn Worker(&self, Config: &Value) -> Result<&ToolDefinition> {
        let Name = NodeConfig::<ToolNodeConfig>(Config)?.Tool;
        self.Workers
            .iter()
            .find(|Worker| Worker.Name == Name)
            .ok_or_else(|| {
                Fault::New(
                    "Workflow.Tool",
                    "Sandbox code requires a configured sandbox Worker",
                )
            })
    }
}

#[async_trait]
impl NodeExecutor for SandboxCodeNode {
    fn Specification(&self) -> NodeSpec {
        let mut Spec = self.Runner.Specification();
        Spec.Kind = "SandboxCode".into();
        Spec.ImplementationDigest = Digest(b"armillaryWorkflowSandboxCode");
        Spec
    }
    fn JournalsEffects(&self) -> bool {
        true
    }
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let Spec = self.Specification();
        let Worker = self.Worker(Config)?;
        Ok(WorkflowResolvedNode {
            Kind: Spec.Kind,
            ImplementationDigest: Spec.ImplementationDigest,
            InputSchema: Worker.InputSchema.clone(),
            OutputSchema: Worker.OutputSchema.clone(),
            RetrySafety: WorkflowRetrySafety::Never,
        })
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        let Worker = self.Worker(Config)?;
        self.Runner.ValidateSession(Snapshot, Config)?;
        if !Snapshot.ToolDefinitions.contains(Worker) {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Code Worker differs from the Session snapshot",
            ));
        }
        Ok(())
    }
    fn Dependencies(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<Option<Value>> {
        self.ValidateSession(Snapshot, Config)?;
        self.Runner.Dependencies(Snapshot, Config)
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        self.ValidateSession(&Context.Session.Snapshot, Config)?;
        let Result = self.Runner.Execute(Context, Config, Input).await?;
        Result
            .get("Content")
            .cloned()
            .ok_or_else(|| Fault::New("Workflow.NodeOutput", "Code Worker returned no content"))
    }
}

#[async_trait]
impl NodeExecutor for ToolNode {
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let Spec = self.Specification();
        let RetrySafety = if self.Effects {
            WorkflowRetrySafety::Never
        } else {
            DeclaredRetrySafety(
                self.Tools.as_ref(),
                &[NodeConfig::<ToolNodeConfig>(Config)?.Tool],
            )
        };
        Ok(WorkflowResolvedNode {
            Kind: Spec.Kind,
            ImplementationDigest: Spec.ImplementationDigest,
            InputSchema: Spec.InputSchema,
            OutputSchema: Spec.OutputSchema,
            RetrySafety,
        })
    }
    async fn FailureCertainty(
        &self,
        Context: &NodeContext,
        _Failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        if self.Effects {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        self.Store.WorkflowRetryCertainty(Context).await
    }

    fn JournalsEffects(&self) -> bool {
        self.Effects
    }
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: if self.Effects {
                "ToolWithEffects"
            } else {
                "Tool"
            }
            .into(),
            ImplementationDigest: Digest(if self.Effects {
                b"armillaryWorkflowToolWithEffects"
            } else {
                b"armillaryWorkflowTool"
            }),
            SideEffect: if self.Effects {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            ConfigSchema: json!({"type":"object","properties":{"Tool":{"type":"string","minLength":1,"maxLength":128}},"required":["Tool"],"additionalProperties":false}),
            InputSchema: json!({"type":"object"}),
            OutputSchema: json!({"type":"object"}),
        }
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        SelectedTools(
            self.Tools.as_ref(),
            Snapshot,
            &[NodeConfig::<ToolNodeConfig>(Config)?.Tool],
            self.Effects,
        )
        .map(|_| ())
    }
    fn Dependencies(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<Option<Value>> {
        let mut Dependencies = json!({"Tools":SelectedTools(self.Tools.as_ref(),Snapshot,&[NodeConfig::<ToolNodeConfig>(Config)?.Tool],self.Effects)?});
        if self.Effects {
            Dependencies["Permissions"] = json!(Snapshot.Recipe.Permissions);
        }
        Ok(Some(Dependencies))
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        let Selected = SelectedTools(
            self.Tools.as_ref(),
            &Context.Session.Snapshot,
            &[NodeConfig::<ToolNodeConfig>(Config)?.Tool],
            self.Effects,
        )?;
        let ReadOnly = Selected
            .iter()
            .all(|Tool| Tool.SideEffect == SideEffect::None);
        let mut Context = Context.clone();
        Restrict(&mut Context.Session.Snapshot, Selected.clone());
        let Journal = self
            .Store
            .WorkflowJournal(Context.clone(), None, json!({}))
            .await?;
        let Runtime = Runtime(
            self.Inference.clone(),
            self.Tools.clone(),
            &Context,
            Selected,
            self.Effects,
            self.Host.clone(),
            self.Hooks.clone(),
        );
        // An effect keeps one identity across attempts, so its recorded outcome is
        // never dispatched twice. A read-only call has nothing to protect: each
        // attempt asks again instead of replaying an earlier attempt's failure.
        let Call = ToolCall {
            Id: if ReadOnly {
                format!("node:{}", Context.Attempt)
            } else {
                "node".into()
            },
            Name: NodeConfig::<ToolNodeConfig>(Config)?.Tool,
            Arguments: Input.clone(),
        };
        let (Result, Failure) = Runtime
            .RunNodeToolAttempt(&Context.Session, Journal.as_ref(), &Call)
            .await?;
        if let Some(Failure) = Failure {
            return Err(Failure);
        }
        if Result.IsError {
            return Err(
                Fault::New("Workflow.ToolFailed", "Node tool returned an error")
                    .Param("Result", Result.Content),
            );
        }
        Ok(json!(Result))
    }
}

#[cfg(test)]
mod MemoryScopeTests {
    use super::*;

    #[test]
    fn WorkflowProjectionDoesNotInheritParentRecallOrItsPrompt() {
        let mut Snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let Content = "PRIVATE PARENT SOURCE MEMORY INSTRUCTIONS";
        Snapshot.Prompts.insert(
            "SourceMemory".into(),
            PromptSnapshot {
                Reference: Some(ArmillaryProtocol::PromptVersionRef {
                    Language: None,
                    Id: "private".into(),
                    Revision: 1,
                }),
                Parts: None,
                Content: Content.into(),
                Sha256: ArmillaryServerPorts::Digest(Content.as_bytes()),
                Variables: BTreeMap::new(),
            },
        );
        Snapshot.SourceMemoryContext = Some(SourceMemoryContext {
            Knowledge: None,
            Contributions: None,
            Execution: None,
            SessionId: "Parent".into(),
            RunId: "parent-run".into(),
            QueryMessageId: "User".into(),
            QueryDigest: "0".repeat(64),
            QueryTruncated: false,
            Recalls: vec![],
        });
        Restrict(&mut Snapshot, vec![]);
        assert!(Snapshot.SourceMemoryContext.is_none());
        assert!(!Snapshot.Prompts.contains_key("SourceMemory"));
        assert!(
            !ArmillaryServerPorts::StableJson::ToString(&Snapshot)
                .unwrap()
                .contains(Content)
        );
    }
}

#[cfg(test)]
mod ApprovalTests {
    use super::*;

    const Controls: [&str; 4] = ["AgentStart", "AgentContinue", "AgentSend", "AgentStop"];
    const ResearchTools: [&str; 2] = ["WebSearch", "WebFetch"];

    /// A Session snapshot that allows and pins the Agent controls and the
    /// research tools as the Host declares them, and the Host's tools.
    async fn DeclaredTools() -> (tempfile::TempDir, Arc<Host>, SessionSnapshot) {
        let Root = tempfile::tempdir().unwrap();
        let Config: HostConfig = serde_json::from_value(json!({"DataDir":Root.path().join("data"),"Workspaces":{"work":Root.path()},"ReadDescription":"Read text","Jobs":{
            "MaxConcurrent":4,"MaxActivePerSession":4,
            "DeviceDescription":"Use a registered program.","ListPhonesDescription":"List phones.",
            "Descriptions":{"StartJob":"Start","GetJob":"Get","CancelJob":"Cancel"}
        },"ResearchEgress":{"lan":{"Mode":"Direct"}},"ToolDescriptions":{"AgentStart":"Delegate a task.","AgentContinue":"Continue a child.","AgentSend":"Deliver input.","AgentResult":"Read a child result.","AgentStop":"Stop a child.","WebSearch":"Search configured sources","WebFetch":"Read authorized web pages"}})).unwrap();
        let Host = Host::Open(
            Config,
            crate::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        Host.Stop().await;
        let mut Snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let Scope = json!({"Id":"local","Revision":1,"PublicWeb":false,"AllowedOrigins":["http://127.0.0.1:9888"],"AllowedPorts":[9888],"EgressRef":"lan","MaxRedirects":2,"TimeoutMs":400,"MaxWireBytes":4096,"MaxDecodedBytes":8192,"MaxTextBytes":4096});
        Snapshot.Recipe.Research = Some(serde_json::from_value(json!({"Search":{"Web":{"Id":"Search","Revision":1}},"FetchScope":{"Id":"local","Revision":1},"Budget":{"MaxRequests":4,"MaxTotalBytes":32768}})).unwrap());
        Snapshot.Research = Some(serde_json::from_value(json!({"Search":{"Web":{"Scope":Scope,"Instance":{"Id":"local","Revision":1,"Provider":"Searxng","Endpoint":"http://127.0.0.1:9888/search","Scope":{"Id":"local","Revision":1},"MaxConcurrency":2},"Recipe":{"Id":"Search","Revision":1,"Instance":{"Id":"local","Revision":1},"NativeParameters":{"Query":{"Language":"en"}},"AllowedOverrides":["/query/pageno"],"AllowedDomains":[],"BlockedDomains":[],"MaxResults":10}}},"FetchScope":Scope,"EgressDigests":{}})).unwrap());
        Snapshot.Recipe.Permissions.AllowedTools = Controls
            .iter()
            .chain(&ResearchTools)
            .map(|Name| Name.to_string())
            .collect();
        Snapshot.ToolDefinitions = Host.Tooling.Engine().DescribeFor(&Snapshot);
        (Root, Host, Snapshot)
    }

    #[tokio::test]
    async fn PhoneListingCannotBeDelegatedOrGiveAWorkflowNewGrants() {
        use crate::DeviceGrants::DeviceGrants;
        use ArmillaryServerPorts::ToolAttributeRules;
        let (_Root, Host, mut Snapshot) = DeclaredTools().await;
        let Tools = Host.Tooling.Engine();
        let Name = "ListPhones".to_owned();
        let Names = [Name.clone()];
        assert_eq!(
            SelectedTools(Tools.as_ref(), &Snapshot, &Names, false)
                .unwrap_err()
                .Code,
            "Workflow.Permission"
        );
        Snapshot.Recipe.Devices = None;
        Snapshot.Recipe.Permissions.AllowedTools.push(Name.clone());
        let Selected = SelectedTools(Tools.as_ref(), &Snapshot, &Names, false).unwrap();
        assert_eq!(
            Selected[0]
                .Attributes
                .RequireDelegable(&Name)
                .unwrap_err()
                .Code,
            "Agent.Permission"
        );
        Restrict(&mut Snapshot, Selected);
        assert!(!DeviceGrants::Of(&Snapshot.Recipe).HasPhones());
        Snapshot.Recipe.Devices = Some(
            serde_json::from_value(json!([{
                "Device":"node","Abilities":[],"Phones":[{
                    "PhoneId":"a".repeat(64),
                    "Applications":[{"Package":"org.example.test","Actions":["Observe"]}]
                }]
            }]))
            .unwrap(),
        );
        let Before = Snapshot.Recipe.Devices.clone();
        let Selected = SelectedTools(Tools.as_ref(), &Snapshot, &Names, true).unwrap();
        Restrict(&mut Snapshot, Selected);
        assert_eq!(Snapshot.Recipe.Devices, Before);
    }

    #[tokio::test]
    async fn AnEffectsNodeSelectsAnAgentControlOnlyWhenTheRecipeListsItForApproval() {
        let (_Root, Host, mut Snapshot) = DeclaredTools().await;
        let Listed: Vec<String> = Controls.iter().map(|Name| Name.to_string()).collect();
        for Control in Controls {
            let Node = [Control.to_string()];
            Snapshot.Recipe.Permissions.RequireApproval = Listed.clone();
            let Selected =
                SelectedTools(Host.Tooling.Engine().as_ref(), &Snapshot, &Node, true).unwrap();
            assert_eq!(Selected[0].Name, Control);
            assert_ne!(Selected[0].SideEffect, SideEffect::None, "{Control}");
            Snapshot
                .Recipe
                .Permissions
                .RequireApproval
                .retain(|Name| Name != Control);
            let Refused =
                SelectedTools(Host.Tooling.Engine().as_ref(), &Snapshot, &Node, true).unwrap_err();
            assert_eq!(Refused.Code, "Workflow.Permission", "{Control}");
            assert_eq!(Refused.Params["Tool"], Control);
        }
    }

    #[tokio::test]
    async fn AnEffectsNodeSelectsResearchToolsWithoutApproval() {
        let (_Root, Host, mut Snapshot) = DeclaredTools().await;
        Snapshot.Recipe.Permissions.RequireApproval.clear();
        for Research in ResearchTools {
            let Node = [Research.to_string()];
            let Selected =
                SelectedTools(Host.Tooling.Engine().as_ref(), &Snapshot, &Node, true).unwrap();
            assert_eq!(Selected[0].Name, Research);
            assert_ne!(Selected[0].SideEffect, SideEffect::None, "{Research}");
        }
    }

    #[tokio::test]
    async fn OnlyResearchToolsWithEffectsAreExemptFromNodeApproval() {
        let (_Root, Host, Snapshot) = DeclaredTools().await;
        let Exempt: Vec<String> = Host
            .Tooling
            .Engine()
            .DescribeFor(&Snapshot)
            .into_iter()
            .filter(|Spec| {
                Spec.SideEffect != SideEffect::None
                    && !Spec.Attributes.GatesNodeEffect(&Spec.SideEffect)
            })
            .map(|Spec| Spec.Name)
            .collect();
        assert_eq!(Exempt, ResearchTools);
    }
}
