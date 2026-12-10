//! Versioned model and tool nodes use existing ports with a private durable transcript.
use crate::*;
use ArmillaryCore::{
    EventSink, LanguageModel, digest,
    Workflow::{NodeContext, NodeExecutor, NodeSpec},
};
use async_trait::async_trait;
pub(crate) type SourceHost = Arc<std::sync::OnceLock<std::sync::Weak<Host>>>;

pub(crate) fn nodes(
    store: Store,
    model: Arc<ModelDrivers>,
    inference: Arc<dyn LanguageModel>,
    tools: Arc<dyn ToolHost>,
    hooks: Arc<crate::Hooks::Hooks>,
    host: SourceHost,
    sandboxWorkers: Vec<ToolDefinition>,
) -> Vec<Arc<dyn NodeExecutor>> {
    let mut nodes: Vec<Arc<dyn NodeExecutor>> = Vec::new();
    for effects in [false, true] {
        nodes.push(Arc::new(AgentNode {
            store: store.clone(),
            model: model.clone(),
            inference: inference.clone(),
            tools: tools.clone(),
            hooks: hooks.clone(),
            host: host.clone(),
            effects,
            memory: false,
        }));
        nodes.push(Arc::new(AgentNode {
            store: store.clone(),
            model: model.clone(),
            inference: inference.clone(),
            tools: tools.clone(),
            hooks: hooks.clone(),
            host: host.clone(),
            effects,
            memory: true,
        }));
        nodes.push(Arc::new(ToolNode {
            store: store.clone(),
            inference: inference.clone(),
            tools: tools.clone(),
            hooks: hooks.clone(),
            host: host.clone(),
            effects,
        }));
    }
    let advisor = Arc::new(AdvisorNode(AgentNode {
        store: store.clone(),
        model,
        inference: inference.clone(),
        tools: tools.clone(),
        hooks: hooks.clone(),
        host: host.clone(),
        effects: true,
        memory: false,
    }));
    nodes.push(advisor.clone());
    nodes.push(Arc::new(MemoryDraftNode {
        store: store.clone(),
        advisor,
    }));
    nodes.push(Arc::new(SandboxCodeNode {
        runner: ToolNode {
            store,
            inference,
            tools,
            hooks,
            host,
            effects: true,
        },
        workers: sandboxWorkers,
    }));
    nodes
}
fn selectedTools(
    tools: &dyn ToolHost,
    snapshot: &SessionSnapshot,
    names: &[String],
    effects: bool,
) -> Result<Vec<ToolDefinition>> {
    let current = tools.describeFor(snapshot);
    let mut selected = Vec::new();
    for name in names {
        if selected
            .iter()
            .any(|selected: &ToolDefinition| &selected.name == name)
        {
            return Err(Fault::new(
                "workflow.permission",
                "Node tool names must be unique",
            ));
        }
        let spec = current
            .iter()
            .find(|spec| &spec.name == name)
            .ok_or_else(|| Fault::new("workflow.tool", "Node tool is not registered"))?;
        if !snapshot.recipe.permissions.allowedTools.contains(name)
            || (!effects
                && (snapshot.recipe.permissions.requireApproval.contains(name)
                    || spec.sideEffect != SideEffect::None))
            || (effects
                && spec.attributes.gatesNodeEffect(&spec.sideEffect)
                && !snapshot.recipe.permissions.requireApproval.contains(name))
        {
            return Err(Fault::new(
                "workflow.permission",
                "Node tool authorization or approval requirements are not satisfied",
            )
            .param("tool", name.clone()));
        }
        if snapshot
            .toolDefinitions
            .iter()
            .find(|definition| &definition.name == name)
            != Some(spec)
        {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Node tool differs from the Session snapshot",
            ));
        }
        selected.push(spec.clone());
    }
    Ok(selected)
}
/// Retry authority a node configured with these tools declares. Each tool must
/// declare it in its own attributes; a tool the host does not describe, or one
/// that only lacks side effects, does not qualify.
fn declaredRetrySafety(tools: &dyn ToolHost, names: &[String]) -> WorkflowRetrySafety {
    let described = tools.describe();
    let declared = names.iter().all(|name| {
        described.iter().any(|spec| {
            &spec.name == name
                && spec.sideEffect == SideEffect::None
                && spec.attributes.retrySafety == Some(WorkflowRetrySafety::ReadOnly)
        })
    });
    if declared {
        WorkflowRetrySafety::ReadOnly
    } else {
        WorkflowRetrySafety::Never
    }
}
struct ScopedTools {
    base: Arc<dyn ToolHost>,
    host: SourceHost,
    definitions: Vec<ToolDefinition>,
    scope: String,
    effects: bool,
}
#[async_trait]
impl ToolHost for ScopedTools {
    async fn loadSourceMemory(
        &self,
        context: &SessionContext,
        messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        let host = self
            .host
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Fault::new("host.closed", "Host is no longer available"))?;
        host.loadSourceContext(context, messages).await
    }
    async fn sourceMemoryEvidence(
        &self,
        context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        let host = self
            .host
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Fault::new("host.closed", "Host is no longer available"))?;
        host.sourceContextEvidence(context).await
    }
    fn describe(&self) -> Vec<ToolDefinition> {
        self.definitions.clone()
    }
    fn validate(&self, _call: &ToolCall) -> Result<ToolDefinition> {
        Err(Fault::new(
            "workflow.context",
            "Node tools require a Session context",
        ))
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolDefinition> {
        let pinned = self
            .definitions
            .iter()
            .find(|spec| spec.name == call.name)
            .ok_or_else(|| Fault::new("permission.denied", "Tool is outside the node allowlist"))?;
        let current = self.base.validateFor(context, call)?;
        if &current != pinned || (!self.effects && current.sideEffect != SideEffect::None) {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Node tool definition changed",
            ));
        }
        Ok(current)
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        let spec = self.validateFor(context, call)?;
        let preview = self
            .base
            .prepare(context, &self.scoped(call, &spec))
            .await?;
        if (!self.effects && preview.is_some())
            || (spec.sideEffect != SideEffect::None && preview.is_none())
        {
            return Err(Fault::new(
                "workflow.preview",
                "Effect calls require a preview and version-two nodes",
            ));
        }
        Ok(preview)
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        self.invokePrepared(context, call, None, events).await
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let spec = self.validateFor(context, call)?;
        let scoped = self.scoped(call, &spec);
        let mut result = self
            .base
            .invokePrepared(context, &scoped, preview, events)
            .await?;
        if result.callId != scoped.id || result.name != call.name {
            return Err(Fault::new(
                "tool.resultMismatch",
                "Node tool returned another identity",
            ));
        }
        result.callId = call.id.clone();
        Ok(result)
    }
}
impl ScopedTools {
    fn scoped(&self, call: &ToolCall, spec: &ToolDefinition) -> ToolCall {
        // A tool that records its own calls already keys them by the workflow
        // owner and step identity.
        if spec.attributes.selfRecorded {
            return call.clone();
        }
        let mut call = call.clone();
        call.id = format!(
            "wf_{}",
            digest(format!("{}:{}", self.scope, call.id).as_bytes())
        );
        call
    }
}
fn runtime(
    model: Arc<dyn LanguageModel>,
    tools: Arc<dyn ToolHost>,
    context: &NodeContext,
    selected: Vec<ToolDefinition>,
    effects: bool,
    host: SourceHost,
    hooks: Arc<crate::Hooks::Hooks>,
) -> Runtime {
    Runtime {
        model,
        tools: Arc::new(ScopedTools {
            base: tools,
            host,
            effects,
            definitions: selected,
            scope: format!("{}:{}", context.workflowId, context.stepPath),
        }),
        hooks: crate::Hooks::ScopedHooks::workflow(hooks, &context.workflowId),
    }
}
fn restrict(snapshot: &mut SessionSnapshot, selected: Vec<ToolDefinition>) {
    snapshot.recipe.memory = None;
    snapshot.recipe.sourceMemory = None;
    snapshot.memoryArchives = None;
    snapshot.memorySpaces = None;
    snapshot.memoryContext = None;
    snapshot.sourceMemoryContext = None;
    snapshot.sourceMemoryExecution = None;
    snapshot.sourceMemoryContributions = None;
    snapshot.prompts.remove("memory");
    snapshot.prompts.remove("sourceMemory");
    snapshot.recipe.prompts.remove("sourceMemory");
    snapshot.recipe.permissions.nativeTools = None;
    snapshot.recipe.permissions.allowedTools = selected
        .iter()
        .map(|selected| selected.name.clone())
        .collect();
    snapshot
        .recipe
        .permissions
        .requireApproval
        .retain(|name| snapshot.recipe.permissions.allowedTools.contains(name));
    snapshot.toolDefinitions = selected;
}

/// The configuration of an Agent node as its schema admits it. Decoded once
/// at every entry; a value the schema would refuse is a fault, never a default.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AgentNodeConfig {
    model: Option<String>,
    prompt: Option<String>,
    /// An omitted list grants no tools.
    #[serde(default)]
    tools: Vec<String>,
    maxTurns: u64,
    maxOutputTokens: u64,
    maxTokensPerTurn: u64,
    nativeTools: Option<Vec<NativeToolPermission>>,
    sourceMemoryRole: Option<String>,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ToolNodeConfig {
    tool: String,
}
pub(crate) fn nodeConfig<T: serde::de::DeserializeOwned>(config: &Value) -> Result<T> {
    serde_json::from_value(config.clone())
        .map_err(|error| Fault::new("workflow.config", error.to_string()))
}

struct AgentNode {
    effects: bool,
    memory: bool,
    store: Store,
    model: Arc<ModelDrivers>,
    inference: Arc<dyn LanguageModel>,
    tools: Arc<dyn ToolHost>,
    hooks: Arc<crate::Hooks::Hooks>,
    host: SourceHost,
}
impl AgentNode {
    fn snapshot(&self, parent: &SessionSnapshot, config: &Value) -> Result<SessionSnapshot> {
        let config: AgentNodeConfig = nodeConfig(config)?;
        let mut snapshot = parent.clone();
        if let Some(alias) = config.model.as_deref() {
            let model = parent
                .modelBindings
                .as_ref()
                .and_then(|modelBindings| modelBindings.get(alias))
                .ok_or_else(|| {
                    Fault::new(
                        "workflow.model",
                        "Agent model alias is not bound in the Session",
                    )
                })?;
            snapshot.binding = model.binding.clone();
            snapshot.instance = model.instance.clone();
        }
        self.model
            .validateBinding(&snapshot.instance, &snapshot.binding)?;
        if let Some(alias) = config.prompt.as_deref() {
            let prompt = parent.recipe.prompts.get(alias).ok_or_else(|| {
                Fault::new(
                    "workflow.prompt",
                    "Agent prompt alias is not bound in the Session",
                )
            })?;
            snapshot.prompts.clear();
            if prompt.mode == PromptMode::Reference {
                snapshot.prompts.insert(
                    "system".into(),
                    parent
                        .prompts
                        .get(alias)
                        .ok_or_else(|| Fault::new("workflow.prompt", "Pinned prompt is missing"))?
                        .clone(),
                );
            }
        }
        let turns = config.maxTurns;
        let tokens = config.maxOutputTokens;
        let perTurn = config.maxTokensPerTurn;
        if turns == 0
            || turns > 16
            || turns > parent.recipe.budget.maxTurns
            || tokens == 0
            || tokens > crate::Limits::NODE_OUTPUT_TOKENS
            || tokens > parent.recipe.budget.maxOutputTokens
            || perTurn == 0
            || perTurn > crate::Limits::NODE_TURN_TOKENS
            || perTurn > tokens
            || perTurn > snapshot.binding.maxOutputTokens
        {
            return Err(Fault::new(
                "workflow.budget",
                "Agent budget exceeds Session or selected model limits",
            ));
        }
        let selected = selectedTools(self.tools.as_ref(), parent, &config.tools, self.effects)?;
        restrict(&mut snapshot, selected);
        let nativeTools = config.nativeTools;
        ArmillaryCore::NativeTools::requireSubset(
            nativeTools.as_deref(),
            parent.recipe.permissions.nativeTools.as_deref(),
        )?;
        snapshot.recipe.permissions.nativeTools = nativeTools;
        if self.memory {
            let role = config
                .sourceMemoryRole
                .as_deref()
                .and_then(|alias| parent.agentDefinitions.as_ref()?.get(alias))
                .ok_or_else(|| {
                    Fault::new(
                        "memory.roleBinding",
                        "Workflow memory role is not bound in this Session",
                    )
                })?;
            if role.definition.sourceMemory.is_none() {
                return Err(Fault::new(
                    "memory.roleBinding",
                    "Workflow role has no source memory policy",
                ));
            }
            ArmillaryCore::MemoryAccessRules::install(&mut snapshot, role)?;
        }
        snapshot.recipe.budget.maxTurns = turns;
        snapshot.recipe.budget.maxOutputTokens = tokens;
        Ok(snapshot)
    }
}
#[async_trait]
impl NodeExecutor for AgentNode {
    /// Model replies are confirmed before reuse and unknown samples never
    /// retry, so the Agent's own loop qualifies; every tool it may call and the
    /// absence of provider-hosted tools decide the rest.
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let spec = self.specification();
        let parsed: AgentNodeConfig = nodeConfig(config)?;
        let retrySafety = if self.effects
            || parsed
                .nativeTools
                .as_ref()
                .is_some_and(|tools| !tools.is_empty())
        {
            WorkflowRetrySafety::Never
        } else {
            declaredRetrySafety(self.tools.as_ref(), &parsed.tools)
        };
        Ok(WorkflowResolvedNode {
            kind: spec.kind,
            implementationDigest: spec.implementationDigest,
            inputSchema: spec.inputSchema,
            outputSchema: spec.outputSchema,
            retrySafety,
        })
    }
    async fn failureCertainty(
        &self,
        context: &NodeContext,
        _failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        if self.effects {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        self.store.workflowRetryCertainty(context).await
    }

    fn journalsEffects(&self) -> bool {
        self.effects
    }
    fn specification(&self) -> NodeSpec {
        let kind = match (self.memory, self.effects) {
            (false, false) => "agent",
            (false, true) => "agentWithEffects",
            (true, false) => "agentMemory",
            (true, true) => "agentMemoryWithEffects",
        };
        let mut spec = NodeSpec {
            kind: kind.into(),
            implementationDigest: digest(format!("armillary-workflow-{kind}").as_bytes()),
            sideEffect: if self.effects {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            configSchema: json!({"type":"object","properties":{"model":{"type":"string","minLength":1,"maxLength":64},"prompt":{"type":"string","minLength":1,"maxLength":64},"tools":{"type":"array","maxItems":16,"uniqueItems":true,"items":{"type":"string","minLength":1,"maxLength":128}},"maxTurns":{"type":"integer","minimum":1,"maximum":16},"maxOutputTokens":{"type":"integer","minimum":1,"maximum":32768},"maxTokensPerTurn":{"type":"integer","minimum":1,"maximum":16384}},"required":["maxTurns","maxOutputTokens","maxTokensPerTurn"],"additionalProperties":false}),
            inputSchema: json!({"type":"string","minLength":1,"maxLength":65536}),
            outputSchema: json!({"type":"object","properties":{"text":{"type":"string"},"turns":{"type":"integer"},"chargedTokens":{"type":"integer"},"artifacts":{"type":"array"}},"required":["text","turns","chargedTokens","artifacts"],"additionalProperties":false}),
        };
        spec.configSchema["properties"]["nativeTools"] = json!({"type":"array","maxItems":32,"uniqueItems":true,"items":{"type":"object","properties":{"driver":{"type":"string","minLength":1,"maxLength":128},"tool":{"type":"string","minLength":1,"maxLength":128}},"required":["driver","tool"],"additionalProperties":false}});
        if self.memory {
            spec.configSchema["properties"]["sourceMemoryRole"] =
                json!({"type":"string","minLength":1,"maxLength":64});
            spec.configSchema["required"]
                .as_array_mut()
                .expect("schema required")
                .push(json!("sourceMemoryRole"));
        }
        spec
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        self.snapshot(snapshot, config).map(|_| ())
    }
    fn dependencies(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<Option<Value>> {
        let resolved = self.snapshot(snapshot, config)?;
        let mut dependencies = json!({"binding":resolved.binding,"instance":resolved.instance,"prompts":resolved.prompts,"tools":resolved.toolDefinitions,"budget":resolved.recipe.budget,"driver":self.model.implementationDigest(&resolved.instance.driver)?});
        if let Some(grants) = &resolved.recipe.permissions.nativeTools {
            dependencies["nativeTools"] = json!(grants);
        }
        if self.effects {
            dependencies["permissions"] = json!(resolved.recipe.permissions);
        }
        if self.memory {
            dependencies["sourceMemory"] = json!({"policy":resolved.recipe.sourceMemory,"archives":resolved.memoryArchives,"role":nodeConfig::<AgentNodeConfig>(config)?.sourceMemoryRole.and_then(|alias|snapshot.agentDefinitions.as_ref()?.get(&alias))});
        }
        Ok(Some(dependencies))
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        let mut context = context.clone();
        context.session.snapshot = self.snapshot(&context.session.snapshot, config)?;
        if self.memory {
            context.session.snapshot.sourceMemoryExecution =
                Some(MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                    kind: "workflow".into(),
                    jobId: context.workflowId.clone(),
                    stepPath: context.stepPath.clone(),
                }));
        }
        context.session.modelControls = None;
        let snapshot = &context.session.snapshot;
        let request = json!({"model":snapshot.binding.providerModel,"binding":{"id":snapshot.binding.id,"revision":snapshot.binding.revision},"instance":{"id":snapshot.instance.id,"revision":snapshot.instance.revision},"prompt":snapshot.prompts.get("system").map(|prompts|&prompts.reference)});
        let journal = self
            .store
            .workflowJournal(
                context.clone(),
                Some(
                    input
                        .as_str()
                        .ok_or_else(|| Fault::new("workflow.input", "Agent input must be text"))?,
                ),
                request,
            )
            .await?;
        let runtime = runtime(
            self.inference.clone(),
            self.tools.clone(),
            &context,
            snapshot.toolDefinitions.clone(),
            self.effects,
            self.host.clone(),
            self.hooks.clone(),
        );
        let mut output = runtime
            .runAgent(
                &context.session,
                journal.as_ref(),
                nodeConfig::<AgentNodeConfig>(config)?.maxTokensPerTurn,
            )
            .await?;
        let messages = self
            .store
            .workflowTranscript(
                &context.session.sessionId,
                &context.workflowId,
                &context.stepPath,
            )
            .await?;
        let artifact=self.store.publishArtifact(&context.session.sessionId,&ArmillaryCore::StableJson::toVec(&messages).expect("JSON"),"application/json",json!({"kind":"workflowAgentTranscript","jobId":context.workflowId,"stepPath":context.stepPath})).await?;
        let mut artifacts = vec![artifact];
        for media in messages
            .iter()
            .flat_map(|message| &message.blocks)
            .filter_map(|block| block.artifact.as_ref())
        {
            if !artifacts.iter().any(|artifact| artifact.id == media.id) {
                artifacts.push(media.clone());
            }
        }
        output["artifacts"] = json!(artifacts);
        Ok(output)
    }
}
struct ToolNode {
    effects: bool,
    store: Store,
    inference: Arc<dyn LanguageModel>,
    tools: Arc<dyn ToolHost>,
    hooks: Arc<crate::Hooks::Hooks>,
    host: SourceHost,
}

struct AdvisorNode(AgentNode);

impl AdvisorNode {
    fn agentConfig(config: &Value) -> Value {
        json!({
            "model":config["model"],"prompt":config["prompt"],"maxTurns":1,
            "maxOutputTokens":config["maxOutputTokens"],"maxTokensPerTurn":config["maxOutputTokens"]
        })
    }

    fn validateTarget(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        let selected = self.0.snapshot(snapshot, &Self::agentConfig(config))?;
        let route = ArmillaryCore::Gateway::Selection::routeFor(&selected).ok_or_else(|| {
            Fault::new(
                "gateway.modelRoute",
                "Advisor requires a configured model route",
            )
        })?;
        if !route.targets.iter().all(|target| matches!(target, GatewayFrozenTarget::Model(model) if model.model.binding.recipe.as_ref().is_some_and(|recipe| ArmillaryCore::singleMessageProfile(&recipe.profile) && recipe.candidateSelection.is_none()))) {
            return Err(Fault::new("workflow.model", "Every advisor route candidate must produce a single result without a selector"));
        }
        Ok(())
    }
}

#[async_trait]
impl NodeExecutor for AdvisorNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "advisor".into(),
            implementationDigest: digest(b"armillaryWorkflowAdvisor"),
            configSchema: json!({
                "type":"object","properties":{
                    "model":{"type":"string","minLength":1,"maxLength":64},
                    "prompt":{"type":"string","minLength":1,"maxLength":64},
                    "maxOutputTokens":{"type":"integer","minimum":1,"maximum":crate::Limits::NODE_TURN_TOKENS}
                },"required":["model","prompt","maxOutputTokens"],"additionalProperties":false
            }),
            inputSchema: json!({
                "type":"object","properties":{
                    "question":{"type":"string","minLength":1,"maxLength":8192},
                    "context":{"type":"string","maxLength":32768}
                },"required":["question","context"],"additionalProperties":false
            }),
            outputSchema: self.0.specification().outputSchema,
            sideEffect: SideEffect::Reconcile,
        }
    }
    fn journalsEffects(&self) -> bool {
        true
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        self.validateTarget(snapshot, config)
    }
    fn dependencies(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<Option<Value>> {
        self.validateTarget(snapshot, config)?;
        self.0.dependencies(snapshot, &Self::agentConfig(config))
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        let input = ArmillaryCore::StableJson::toString(input)
            .map_err(|error| Fault::new("workflow.input", error.to_string()))?;
        self.0
            .execute(context, &Self::agentConfig(config), &Value::String(input))
            .await
    }
}

struct SandboxCodeNode {
    runner: ToolNode,
    workers: Vec<ToolDefinition>,
}

/// Source selection belongs to the frozen archive binding, not the model.
struct MemoryDraftNode {
    store: Store,
    advisor: Arc<AdvisorNode>,
}

impl MemoryDraftNode {
    fn archive<'a>(
        &self,
        snapshot: &'a SessionSnapshot,
        config: &Value,
    ) -> Result<&'a MemoryArchiveDefinition> {
        let alias = config["archive"].as_str().ok_or_else(|| {
            Fault::new(
                "workflow.config",
                "Memory draft requires an archive binding",
            )
        })?;
        snapshot
            .memoryArchives
            .as_ref()
            .and_then(|archives| archives.get(alias))
            .ok_or_else(|| {
                Fault::new(
                    "workflow.permission",
                    "Archive is not bound in this Session",
                )
            })
    }
}

#[async_trait]
impl NodeExecutor for MemoryDraftNode {
    fn specification(&self) -> NodeSpec {
        let mut spec = self.advisor.specification();
        spec.kind = "memoryDraft".into();
        spec.implementationDigest = digest(b"armillaryWorkflowMemoryDraft");
        spec.configSchema["properties"]["archive"] =
            json!({"type":"string","minLength":1,"maxLength":64});
        spec.configSchema["required"]
            .as_array_mut()
            .expect("schema")
            .push(json!("archive"));
        let source = ArmillaryCore::Workflow::protocolSchema("MemorySourceRef");
        spec.inputSchema = json!({
            "$defs":source["$defs"],"type":"object","properties":{
                "question":{"type":"string","minLength":1,"maxLength":8192},
                "sources":{"type":"array","items":{"$ref":"#/$defs/MemorySourceRef"},"minItems":1,"maxItems":8,"uniqueItems":true}
            },"required":["question","sources"],"additionalProperties":false
        });
        spec.outputSchema["$defs"] = source["$defs"].clone();
        spec.outputSchema["properties"]["sources"] =
            json!({"type":"array","items":{"$ref":"#/$defs/MemorySourceRef"}});
        spec.outputSchema["required"]
            .as_array_mut()
            .expect("schema")
            .push(json!("sources"));
        spec
    }
    fn journalsEffects(&self) -> bool {
        true
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        self.archive(snapshot, config)?;
        self.advisor.validateSession(snapshot, config)
    }
    fn dependencies(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<Option<Value>> {
        Ok(Some(json!({
            "archive":self.archive(snapshot,config)?,
            "model":self.advisor.dependencies(snapshot,config)?
        })))
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        const MAX_SOURCE_BYTES: usize = 16 * 1024;
        let sources: Vec<MemorySourceRef> = serde_json::from_value(input["sources"].clone())
            .map_err(|error| Fault::new("workflow.input", error.to_string()))?;
        let documents = self
            .store
            .readCurrentMemorySources(
                self.archive(&context.session.snapshot, config)?,
                &context.session.workspaceId,
                &sources,
                MAX_SOURCE_BYTES,
            )
            .await?;
        let selected = documents
            .into_iter()
            .map(|document| json!({"source":document.version.source,"content":document.content}))
            .collect::<Vec<_>>();
        let evidence = ArmillaryCore::StableJson::toString(&selected)
            .map_err(|error| Fault::new("workflow.input", error.to_string()))?;
        if evidence.len() > 32768 {
            return Err(Fault::new(
                "workflow.valueLimit",
                "Serialized source evidence exceeds the draft limit",
            ));
        }
        let mut result = self
            .advisor
            .execute(
                context,
                config,
                &json!({"question":input["question"],"context":evidence}),
            )
            .await?;
        result["sources"] = json!(sources);
        Ok(result)
    }
}

impl SandboxCodeNode {
    fn worker(&self, config: &Value) -> Result<&ToolDefinition> {
        let name = nodeConfig::<ToolNodeConfig>(config)?.tool;
        self.workers
            .iter()
            .find(|worker| worker.name == name)
            .ok_or_else(|| {
                Fault::new(
                    "workflow.tool",
                    "Sandbox code requires a configured sandbox Worker",
                )
            })
    }
}

#[async_trait]
impl NodeExecutor for SandboxCodeNode {
    fn specification(&self) -> NodeSpec {
        let mut spec = self.runner.specification();
        spec.kind = "sandboxCode".into();
        spec.implementationDigest = digest(b"armillaryWorkflowSandboxCode");
        spec
    }
    fn journalsEffects(&self) -> bool {
        true
    }
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let spec = self.specification();
        let worker = self.worker(config)?;
        Ok(WorkflowResolvedNode {
            kind: spec.kind,
            implementationDigest: spec.implementationDigest,
            inputSchema: worker.inputSchema.clone(),
            outputSchema: worker.outputSchema.clone(),
            retrySafety: WorkflowRetrySafety::Never,
        })
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        let worker = self.worker(config)?;
        self.runner.validateSession(snapshot, config)?;
        if !snapshot.toolDefinitions.contains(worker) {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Code Worker differs from the Session snapshot",
            ));
        }
        Ok(())
    }
    fn dependencies(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<Option<Value>> {
        self.validateSession(snapshot, config)?;
        self.runner.dependencies(snapshot, config)
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        self.validateSession(&context.session.snapshot, config)?;
        let result = self.runner.execute(context, config, input).await?;
        result
            .get("content")
            .cloned()
            .ok_or_else(|| Fault::new("workflow.nodeOutput", "Code Worker returned no content"))
    }
}

#[async_trait]
impl NodeExecutor for ToolNode {
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let spec = self.specification();
        let retrySafety = if self.effects {
            WorkflowRetrySafety::Never
        } else {
            declaredRetrySafety(
                self.tools.as_ref(),
                &[nodeConfig::<ToolNodeConfig>(config)?.tool],
            )
        };
        Ok(WorkflowResolvedNode {
            kind: spec.kind,
            implementationDigest: spec.implementationDigest,
            inputSchema: spec.inputSchema,
            outputSchema: spec.outputSchema,
            retrySafety,
        })
    }
    async fn failureCertainty(
        &self,
        context: &NodeContext,
        _failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        if self.effects {
            return Ok(WorkflowExecutionCertainty::Unknown);
        }
        self.store.workflowRetryCertainty(context).await
    }

    fn journalsEffects(&self) -> bool {
        self.effects
    }
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: if self.effects {
                "toolWithEffects"
            } else {
                "tool"
            }
            .into(),
            implementationDigest: digest(if self.effects {
                b"armillaryWorkflowToolWithEffects"
            } else {
                b"armillaryWorkflowTool"
            }),
            sideEffect: if self.effects {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            configSchema: json!({"type":"object","properties":{"tool":{"type":"string","minLength":1,"maxLength":128}},"required":["tool"],"additionalProperties":false}),
            inputSchema: json!({"type":"object"}),
            outputSchema: json!({"type":"object"}),
        }
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        selectedTools(
            self.tools.as_ref(),
            snapshot,
            &[nodeConfig::<ToolNodeConfig>(config)?.tool],
            self.effects,
        )
        .map(|_| ())
    }
    fn dependencies(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<Option<Value>> {
        let mut dependencies = json!({"tools":selectedTools(self.tools.as_ref(),snapshot,&[nodeConfig::<ToolNodeConfig>(config)?.tool],self.effects)?});
        if self.effects {
            dependencies["permissions"] = json!(snapshot.recipe.permissions);
        }
        Ok(Some(dependencies))
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        let selected = selectedTools(
            self.tools.as_ref(),
            &context.session.snapshot,
            &[nodeConfig::<ToolNodeConfig>(config)?.tool],
            self.effects,
        )?;
        let readOnly = selected
            .iter()
            .all(|tool| tool.sideEffect == SideEffect::None);
        let mut context = context.clone();
        restrict(&mut context.session.snapshot, selected.clone());
        let journal = self
            .store
            .workflowJournal(context.clone(), None, json!({}))
            .await?;
        let runtime = runtime(
            self.inference.clone(),
            self.tools.clone(),
            &context,
            selected,
            self.effects,
            self.host.clone(),
            self.hooks.clone(),
        );
        // An effect keeps one identity across attempts, so its recorded outcome is
        // never dispatched twice. A read-only call has nothing to protect: each
        // attempt asks again instead of replaying an earlier attempt's failure.
        let call = ToolCall {
            id: if readOnly {
                format!("node:{}", context.attempt)
            } else {
                "node".into()
            },
            name: nodeConfig::<ToolNodeConfig>(config)?.tool,
            arguments: input.clone(),
        };
        let (result, failure) = runtime
            .runNodeToolAttempt(&context.session, journal.as_ref(), &call)
            .await?;
        if let Some(failure) = failure {
            return Err(failure);
        }
        if result.isError {
            return Err(
                Fault::new("workflow.toolFailed", "Node tool returned an error")
                    .param("result", result.content),
            );
        }
        Ok(json!(result))
    }
}

#[cfg(test)]
mod MemoryScopeTests {
    use super::*;

    #[test]
    fn workflowProjectionDoesNotInheritParentRecallOrItsPrompt() {
        let mut snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let content = "PRIVATE PARENT SOURCE MEMORY INSTRUCTIONS";
        snapshot.prompts.insert(
            "sourceMemory".into(),
            PromptSnapshot {
                reference: ArmillaryProtocol::PromptRef {
                    language: None,
                    id: "private".into(),
                    revision: 1,
                },
                content: content.into(),
                sha256: ArmillaryCore::digest(content.as_bytes()),
                variables: BTreeMap::new(),
            },
        );
        snapshot.sourceMemoryContext = Some(SourceMemoryContext {
            knowledge: None,
            contributions: None,
            execution: None,
            sessionId: "parent".into(),
            runId: "parent-run".into(),
            queryMessageId: "user".into(),
            queryDigest: "0".repeat(64),
            queryTruncated: false,
            recalls: vec![],
        });
        restrict(&mut snapshot, vec![]);
        assert!(snapshot.sourceMemoryContext.is_none());
        assert!(!snapshot.prompts.contains_key("sourceMemory"));
        assert!(
            !ArmillaryCore::StableJson::toString(&snapshot)
                .unwrap()
                .contains(content)
        );
    }
}

#[cfg(test)]
mod ApprovalTests {
    use super::*;

    const CONTROLS: [&str; 4] = ["AgentStart", "AgentContinue", "AgentSend", "AgentStop"];
    const RESEARCH: [&str; 2] = ["WebSearch", "WebFetch"];

    /// A Session snapshot that allows and pins the Agent controls and the
    /// research tools as the Host declares them, and the Host's tools.
    async fn declaredTools() -> (tempfile::TempDir, Arc<Host>, SessionSnapshot) {
        let root = tempfile::tempdir().unwrap();
        let config: HostConfig = serde_json::from_value(json!({"dataDir":root.path().join("data"),"workspaces":{"work":root.path()},"readDescription":"Read text","researchEgress":{"lan":{"mode":"direct"}},"toolDescriptions":{"AgentStart":"Delegate a task.","AgentContinue":"Continue a child.","AgentSend":"Deliver input.","AgentResult":"Read a child result.","AgentStop":"Stop a child.","WebSearch":"Search configured sources","WebFetch":"Read authorized web pages"}})).unwrap();
        let host = Host::open(config, crate::HostExtensions::default())
            .await
            .unwrap();
        host.stop().await;
        let mut snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let scope = json!({"id":"local","revision":1,"publicWeb":false,"allowedOrigins":["http://127.0.0.1:9888"],"allowedPorts":[9888],"egressRef":"lan","maxRedirects":2,"timeoutMs":400,"maxWireBytes":4096,"maxDecodedBytes":8192,"maxTextBytes":4096});
        snapshot.recipe.research = Some(serde_json::from_value(json!({"search":{"web":{"id":"search","revision":1}},"fetchScope":{"id":"local","revision":1},"budget":{"maxRequests":4,"maxTotalBytes":32768}})).unwrap());
        snapshot.research = Some(serde_json::from_value(json!({"search":{"web":{"scope":scope,"instance":{"id":"local","revision":1,"provider":"searxng","endpoint":"http://127.0.0.1:9888/search","scope":{"id":"local","revision":1},"maxConcurrency":2},"recipe":{"id":"search","revision":1,"instance":{"id":"local","revision":1},"nativeParameters":{"query":{"language":"en"}},"allowedOverrides":["/query/pageno"],"allowedDomains":[],"blockedDomains":[],"maxResults":10}}},"fetchScope":scope,"egressDigests":{}})).unwrap());
        snapshot.recipe.permissions.allowedTools = CONTROLS
            .iter()
            .chain(&RESEARCH)
            .map(|name| name.to_string())
            .collect();
        snapshot.toolDefinitions = host.tools.describeFor(&snapshot);
        (root, host, snapshot)
    }

    #[tokio::test]
    async fn anEffectsNodeSelectsAnAgentControlOnlyWhenTheRecipeListsItForApproval() {
        let (_root, host, mut snapshot) = declaredTools().await;
        let listed: Vec<String> = CONTROLS.iter().map(|name| name.to_string()).collect();
        for control in CONTROLS {
            let node = [control.to_string()];
            snapshot.recipe.permissions.requireApproval = listed.clone();
            let selected = selectedTools(host.tools.as_ref(), &snapshot, &node, true).unwrap();
            assert_eq!(selected[0].name, control);
            assert_ne!(selected[0].sideEffect, SideEffect::None, "{control}");
            snapshot
                .recipe
                .permissions
                .requireApproval
                .retain(|name| name != control);
            let refused = selectedTools(host.tools.as_ref(), &snapshot, &node, true).unwrap_err();
            assert_eq!(refused.code, "workflow.permission", "{control}");
            assert_eq!(refused.params["tool"], control);
        }
    }

    #[tokio::test]
    async fn anEffectsNodeSelectsResearchToolsWithoutApproval() {
        let (_root, host, mut snapshot) = declaredTools().await;
        snapshot.recipe.permissions.requireApproval.clear();
        for research in RESEARCH {
            let node = [research.to_string()];
            let selected = selectedTools(host.tools.as_ref(), &snapshot, &node, true).unwrap();
            assert_eq!(selected[0].name, research);
            assert_ne!(selected[0].sideEffect, SideEffect::None, "{research}");
        }
    }

    #[tokio::test]
    async fn onlyResearchToolsWithEffectsAreExemptFromNodeApproval() {
        let (_root, host, snapshot) = declaredTools().await;
        let exempt: Vec<String> = host
            .tools
            .describeFor(&snapshot)
            .into_iter()
            .filter(|spec| {
                spec.sideEffect != SideEffect::None
                    && !spec.attributes.gatesNodeEffect(&spec.sideEffect)
            })
            .map(|spec| spec.name)
            .collect();
        assert_eq!(exempt, RESEARCH);
    }
}
