//! Escapement: bounded dataflow independent of transport, storage and model names.
use crate::*;
use std::collections::{BTreeMap, BTreeSet};
mod Builder;
mod WorkflowComposition;
mod Contracts;
mod DataNodes;
mod Expressions;
mod LoopNode;
mod Mapping;
mod Runner;
mod StrictJson;
pub use Builder::WorkflowBuilder;
pub use WorkflowComposition::{Composition, CompositionPlan};
pub use DataNodes::protocolSchema;
pub use Mapping::{dependencies, evaluate};

pub const VALUE_LIMIT: usize = crate::Limits::WORKFLOW_VALUE_BYTES;
pub fn bounded(value: &Value) -> Result<()> {
    if crate::StableJson::toVec(value).expect("JSON").len() > VALUE_LIMIT {
        return Err(Fault::new(
            "workflow.valueLimit",
            format!(
                "Workflow value exceeds {}",
                crate::Limits::byteSize(VALUE_LIMIT)
            ),
        ));
    }
    Ok(())
}
/// Workflow schemas are bounded and self-contained: no reference leaves the document.
fn admitSchema(value: &Value) -> Result<()> {
    fn local(value: &Value, depth: usize) -> bool {
        if depth > LimitWorkflowSchemaDepth as usize {
            return false;
        }
        match value {
            Value::Object(object) => object.iter().all(|(key, value)| {
                if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&key.as_str()) {
                    value
                        .as_str()
                        .is_some_and(|reference| reference.starts_with('#'))
                } else if key == "$id" {
                    false
                } else {
                    local(value, depth + 1)
                }
            }),
            Value::Array(items) => items.iter().all(|item| local(item, depth + 1)),
            _ => true,
        }
    }
    bounded(value)?;
    if !local(value, 0) {
        return Err(Fault::new(
            "workflow.schema",
            "Only bounded local schemas are supported",
        ));
    }
    Ok(())
}
pub fn schema(value: &Value) -> Result<jsonschema::Validator> {
    admitSchema(value)?;
    jsonschema::validator_for(value).map_err(|error| diagnostic("workflow.schema", error))
}
fn diagnostic(code: &str, message: impl std::fmt::Display) -> Fault {
    // The original input stays in the owned step; diagnostics cannot grow with it.
    Fault::new(
        code,
        message.to_string().chars().take(1024).collect::<String>(),
    )
}

#[derive(Clone)]
pub struct Graph {
    pub dependencies: BTreeMap<String, BTreeSet<String>>,
}
pub fn graph(definition: &WorkflowDefinition) -> Result<Graph> {
    shape(definition)?;
    schema(&definition.inputSchema)?;
    schema(&definition.outputSchema)?;
    edges(definition)
}
fn shape(definition: &WorkflowDefinition) -> Result<()> {
    let value = json!(definition);
    bounded(&value)?;
    ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &value)
        .map_err(|error| Fault::new("workflow.definition", error))
}
fn nodeDependencies(node: &WorkflowNode, index: usize) -> Result<BTreeSet<String>> {
    let mapped = |field, value: &Value| {
        dependencies(value).map_err(|error| {
            let error = Mapping::at(error, field);
            let error = Mapping::at(error, &index.to_string());
            Mapping::at(error, "nodes").param("node", node.id.clone())
        })
    };
    let mut dependencies = mapped("input", &node.input)?;
    if let Some(condition) = &node.when {
        dependencies.extend(mapped("when", condition)?);
    }
    dependencies.extend(node.dependsOn.iter().cloned());
    Ok(dependencies)
}

/// The dependency graph of a definition whose shape and schemas were admitted.
fn edges(definition: &WorkflowDefinition) -> Result<Graph> {
    let mut edges = BTreeMap::new();
    for (index, node) in definition.nodes.iter().enumerate() {
        let deps = nodeDependencies(node, index)?;
        if edges.insert(node.id.clone(), deps).is_some() {
            return Err(Fault::new("workflow.duplicate", "Duplicate node ID"));
        }
    }
    let mut references =
        dependencies(&definition.output).map_err(|error| Mapping::at(error, "output"))?;
    references.extend(edges.values().flat_map(|targets| targets.iter().cloned()));
    if references.iter().any(|id| !edges.contains_key(id)) {
        return Err(Fault::new("workflow.reference", "Unknown node dependency"));
    }
    let mut complete = BTreeSet::new();
    loop {
        let next: Vec<_> = edges
            .iter()
            .filter(|(id, deps)| !complete.contains(*id) && deps.is_subset(&complete))
            .map(|(id, _)| id.clone())
            .collect();
        if next.is_empty() {
            break;
        }
        complete.extend(next);
    }
    if complete.len() != edges.len() {
        return Err(Fault::new(
            "workflow.cycle",
            "Workflow dependencies contain a cycle",
        ));
    }
    Ok(Graph {
        dependencies: edges,
    })
}

#[derive(Clone)]
pub struct NodeSpec {
    pub kind: String,
    pub implementationDigest: String,
    pub configSchema: Value,
    pub inputSchema: Value,
    pub outputSchema: Value,
    pub sideEffect: SideEffect,
}
#[derive(Clone)]
pub struct NodeContext {
    pub session: SessionContext,
    pub workflowId: String,
    pub nodeId: String,
    pub attempt: u64,
    pub stepPath: String,
    /// Remaining original step/ancestor deadline at dispatch.
    pub deadline: tokio::time::Instant,
}
#[async_trait]
pub trait NodeExecutor: Send + Sync {
    fn specification(&self) -> NodeSpec;
    /// Configured ports and retry authority enter the immutable prepared plan.
    fn resolve(&self, _config: &Value) -> Result<WorkflowResolvedNode> {
        Ok(defaultContract(&self.specification()))
    }
    /// Trusted executor evidence, never parsed from model or tool response content.
    async fn failureCertainty(
        &self,
        _context: &NodeContext,
        _failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        Ok(WorkflowExecutionCertainty::Unknown)
    }
    /// Effect executors must persist intent and confirmed results in the owned
    /// node journal, and settle cancellation before returning. Extensions opt in
    /// only after implementing the same recovery contract as built-in nodes.
    fn journalsEffects(&self) -> bool {
        false
    }
    fn validateSession(&self, _snapshot: &SessionSnapshot, _config: &Value) -> Result<()> {
        Ok(())
    }
    /// Additional Session-pinned dependencies included in whole-workflow approval.
    fn dependencies(&self, _snapshot: &SessionSnapshot, _config: &Value) -> Result<Option<Value>> {
        Ok(None)
    }
    /// Structural invocation: evaluated from validated configuration, before approval.
    fn composition(&self, _config: &Value) -> Result<Option<Composition>> {
        Ok(None)
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value>;
}
fn defaultContract(spec: &NodeSpec) -> WorkflowResolvedNode {
    WorkflowResolvedNode {
        kind: spec.kind.clone(),
        implementationDigest: spec.implementationDigest.clone(),
        inputSchema: spec.inputSchema.clone(),
        outputSchema: spec.outputSchema.clone(),
        retrySafety: WorkflowRetrySafety::Never,
    }
}
/// Completes when the answer of `WorkflowJournal::ready` may have changed since
/// the watch was opened or last completed. It never completes on its own.
#[async_trait]
pub trait ReadinessWatch: Send {
    async fn changed(&mut self);
}
#[async_trait]
pub trait WorkflowJournal: Send + Sync {
    /// Durable wakeups also release parked branches while other branches still run.
    async fn waits(&self) -> Result<Vec<WorkflowWait>> {
        Ok(Vec::new())
    }
    /// Atomically commits the failed attempt and its durable retry wakeup.
    async fn retry(
        &self,
        _context: &NodeContext,
        _failure: &Fault,
        _observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        Err(Fault::new(
            "workflow.retryJournal",
            "Journal does not support durable retries",
        ))
    }
    /// Persists one iteration's immutable input or returns its committed output.
    async fn iteration(
        &self,
        _context: &NodeContext,
        _iteration: u64,
        _input: &Value,
    ) -> Result<Option<Value>> {
        Err(Fault::new(
            "workflow.iterationJournal",
            "Journal does not support durable iterations",
        ))
    }
    async fn commitIteration(
        &self,
        _context: &NodeContext,
        _iteration: u64,
        _input: &Value,
        _output: &Value,
    ) -> Result<()> {
        Err(Fault::new(
            "workflow.iterationJournal",
            "Journal does not support durable iterations",
        ))
    }
    async fn remaining(&self, _path: &str, seconds: u64) -> Result<std::time::Duration> {
        Ok(std::time::Duration::from_secs(seconds))
    }
    async fn scopeRemaining(&self, _path: &str, seconds: u64) -> Result<std::time::Duration> {
        Ok(std::time::Duration::from_secs(seconds))
    }
    /// Latest committed attempt for each node, including interrupted reservations.
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>>;
    /// False means paused. Closure/cancellation and lost ownership return an error.
    async fn ready(&self) -> Result<bool>;
    /// Watches whatever `ready` reads. Opened before `ready` is asked, so a
    /// change between that answer and the wait still completes the wait.
    async fn watch(&self) -> Result<Box<dyn ReadinessWatch>>;
    /// Rechecks durable ownership and pause before reserving this attempt.
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        skipped: bool,
    ) -> Result<WorkflowStepRun>;
    async fn finish(&self, node: &str, attempt: u64, result: &Result<Value>) -> Result<()>;
    /// Record every step still reserved as running as interrupted. Only called
    /// while no node task of this workflow executes; afterwards no reservation
    /// blocks a resume. Unknown dispatched effects keep their own records.
    async fn interruptRunning(&self) -> Result<()>;
}
struct Registered {
    executor: Arc<dyn NodeExecutor>,
    spec: NodeSpec,
    config: Arc<jsonschema::Validator>,
}
#[derive(Clone)]
pub struct Registry {
    entries: BTreeMap<String, Arc<Registered>>,
    /// Every clone of one registry validates against the same compilations.
    schemas: Arc<crate::Schemas::SchemaCache>,
}
impl Registry {
    /// The validator of an admitted workflow schema, compiled once per content.
    pub fn schema(&self, value: &Value) -> Result<Arc<jsonschema::Validator>> {
        admitSchema(value)?;
        self.schemas
            .compiled(value)
            .map_err(|error| Fault::new("workflow.schema", error))
    }
    pub fn sideEffect(&self, plan: &CompositionPlan) -> Result<SideEffect> {
        for node in plan.paths.values() {
            if self.entry(&node.kind)?.spec.sideEffect != SideEffect::None {
                return Ok(SideEffect::Reconcile);
            }
        }
        Ok(SideEffect::None)
    }
    pub fn new(mut executors: Vec<Arc<dyn NodeExecutor>>) -> Result<Self> {
        executors.extend(WorkflowComposition::builtins());
        executors.extend(DataNodes::builtins());
        if executors.len() > crate::Limits::WORKFLOW_NODE_KINDS {
            return Err(Fault::new(
                "workflow.executorLimit",
                format!(
                    "At most {} workflow node kinds may be registered",
                    crate::Limits::WORKFLOW_NODE_KINDS
                ),
            ));
        }
        let mut registry = Self {
            entries: BTreeMap::new(),
            schemas: Arc::default(),
        };
        for executor in executors {
            let spec = executor.specification();
            if spec.sideEffect != SideEffect::None && !executor.journalsEffects() {
                return Err(Fault::new(
                    "workflow.effectJournal",
                    "Effect nodes require the durable activity journal contract",
                ));
            }
            if spec.kind.is_empty()
                || spec.kind.len() > 128
                || spec.implementationDigest.is_empty()
                || spec.implementationDigest.len() > 256
            {
                return Err(Fault::new(
                    "workflow.executor",
                    "Escapement requires a bounded node identity",
                ));
            }
            let item = Registered {
                config: registry.schema(&spec.configSchema)?,
                spec: spec.clone(),
                executor,
            };
            if registry.entries.insert(spec.kind, Arc::new(item)).is_some() {
                return Err(Fault::new(
                    "workflow.executorDuplicate",
                    "Duplicate node kind",
                ));
            }
        }
        Ok(registry)
    }
    pub fn validate(
        &self,
        definition: &WorkflowDefinition,
        snapshot: Option<&SessionSnapshot>,
    ) -> Result<Graph> {
        shape(definition)?;
        self.schema(&definition.inputSchema)?;
        self.schema(&definition.outputSchema)?;
        let graph = edges(definition)?;
        for (index, node) in definition.nodes.iter().enumerate() {
            let locate = |error: Fault, field: &str| {
                error
                    .param("node", node.id.clone())
                    .param("path", format!("/nodes/{index}/{field}"))
            };
            let entry = self
                .entry(&node.kind)
                .map_err(|error| locate(error, "kind"))?;
            entry.config.validate(&node.config).map_err(|error| {
                let field = format!("config{}", error.instance_path);
                locate(diagnostic("workflow.config", error), &field)
            })?;
            self.resolve(node).map_err(|error| {
                let field = if error.code == "workflow.retryPolicy" {
                    "failurePolicy"
                } else {
                    "config"
                };
                locate(error, field)
            })?;
            if let Some(snapshot) = snapshot {
                entry
                    .executor
                    .validateSession(snapshot, &node.config)
                    .map_err(|error| locate(error, "config"))?;
            }
        }
        Contracts::validate(self, definition)?;
        Ok(graph)
    }
    fn entry(&self, kind: &str) -> Result<&Arc<Registered>> {
        self.entries.get(kind).ok_or_else(|| {
            Fault::new("workflow.nodeKind", "Workflow node kind is not registered")
                .param("kind", kind)
        })
    }
    pub fn resolve(&self, node: &WorkflowNode) -> Result<WorkflowResolvedNode> {
        let entry = self.entry(&node.kind)?;
        let resolved = entry.executor.resolve(&node.config)?;
        if resolved.kind != entry.spec.kind
            || resolved.implementationDigest != entry.spec.implementationDigest
        {
            return Err(Fault::new(
                "workflow.executor",
                "Resolved node identity differs from registration",
            ));
        }
        self.schema(&resolved.inputSchema)?;
        self.schema(&resolved.outputSchema)?;
        if let Some(policy) = &node.failurePolicy {
            if policy.mode == "retry"
                && (resolved.retrySafety != WorkflowRetrySafety::ReadOnly
                    || entry.spec.sideEffect != SideEffect::None
                    || entry.executor.composition(&node.config)?.is_some())
            {
                return Err(Fault::new(
                    "workflow.retryPolicy",
                    "Node does not declare read-only retry authority",
                ));
            }
            if policy.initialDelayMilliseconds > policy.maxDelayMilliseconds {
                return Err(Fault::new(
                    "workflow.retryPolicy",
                    "Initial delay exceeds maximum delay",
                ));
            }
        }
        Ok(resolved)
    }
    pub fn identities(&self, definition: &WorkflowDefinition) -> Result<Value> {
        definition.nodes.iter().map(|node| {
            let spec = &self.entry(&node.kind)?.spec;
            let resolved = self.resolve(node)?;
            Ok((node.id.clone(), json!({"kind":spec.kind,"digest":spec.implementationDigest,"config":spec.configSchema,"input":resolved.inputSchema,"output":resolved.outputSchema,"retrySafety":resolved.retrySafety})))
        }).collect::<Result<serde_json::Map<_,_>>>().map(Value::Object)
    }
    pub fn dependencies(
        &self,
        plan: &CompositionPlan,
        snapshot: &SessionSnapshot,
    ) -> Result<Value> {
        let mut selected = serde_json::Map::new();
        for (path, node) in &plan.paths {
            if let Some(value) = self
                .entry(&node.kind)?
                .executor
                .dependencies(snapshot, &node.config)?
            {
                selected.insert(path.clone(), value);
            }
        }
        Ok(Value::Object(selected))
    }
    pub fn manifests(&self) -> WorkflowNodeList {
        WorkflowNodeList {
            items: self
                .entries
                .values()
                .map(|entry| WorkflowNodeManifest {
                    kind: entry.spec.kind.clone(),
                    implementationDigest: entry.spec.implementationDigest.clone(),
                    configSchema: entry.spec.configSchema.clone(),
                    inputSchema: entry.spec.inputSchema.clone(),
                    outputSchema: entry.spec.outputSchema.clone(),
                    sideEffect: entry.spec.sideEffect.clone(),
                    retrySafety: None,
                })
                .collect(),
        }
    }
    pub fn plan(
        &self,
        definition: &WorkflowDefinition,
        snapshot: &SessionSnapshot,
    ) -> Result<CompositionPlan> {
        CompositionPlan::new(self, definition, snapshot)
    }
    pub async fn execute(
        &self,
        context: &SessionContext,
        workflowId: &str,
        definition: &WorkflowDefinition,
        input: &Value,
        journal: Arc<dyn WorkflowJournal>,
    ) -> Result<Value> {
        let plan = self.plan(definition, &context.snapshot)?;
        plan.validateCheckpoints(self, &journal.steps().await?)?;
        let result = Runner::execute(
            self.clone(),
            plan,
            context.clone(),
            workflowId.into(),
            definition.clone(),
            input.clone(),
            journal.clone(),
        )
        .await;
        if result.is_err() {
            // Every node task has ended. A step is still running only because its
            // final state could not be committed; the storage fault outranks the
            // workflow's own error because the owner cannot resume until it clears.
            journal.interruptRunning().await?;
        }
        result
    }
}

/// Path of a step within its Job; a top-level step states none and is
/// addressed by its node.
pub fn stepPath(step: &WorkflowStepRun) -> &str {
    step.stepPath.as_deref().unwrap_or(&step.nodeId)
}
