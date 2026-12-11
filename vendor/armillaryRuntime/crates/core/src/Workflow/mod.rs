//! Escapement: bounded dataflow independent of transport, storage and model names.
use crate::*;
use std::collections::{BTreeMap, BTreeSet};
mod Builder;
mod Contracts;
mod DataNodes;
mod Expressions;
mod LoopNode;
mod Mapping;
mod Runner;
mod StrictJson;
mod WorkflowComposition;
pub use Builder::WorkflowBuilder;
pub use DataNodes::ProtocolSchema;
pub use Mapping::{Dependencies, Evaluate};
pub use WorkflowComposition::{Composition, CompositionPlan};

pub const ValueLimit: usize = crate::Limits::WorkflowValueBytes;
pub fn Bounded(Value: &Value) -> Result<()> {
    if crate::StableJson::ToVec(Value).expect("JSON").len() > ValueLimit {
        return Err(Fault::New(
            "Workflow.ValueLimit",
            format!(
                "Workflow value exceeds {}",
                crate::Limits::ByteSize(ValueLimit)
            ),
        ));
    }
    Ok(())
}
/// Workflow schemas are bounded and self-contained: no reference leaves the document.
fn AdmitSchema(Value: &Value) -> Result<()> {
    fn Local(Value: &Value, Depth: usize) -> bool {
        if Depth > LimitWorkflowSchemaDepth as usize {
            return false;
        }
        match Value {
            Value::Object(Object) => Object.iter().all(|(Key, Value)| {
                if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&Key.as_str()) {
                    Value
                        .as_str()
                        .is_some_and(|Reference| Reference.starts_with('#'))
                } else if Key == "$id" {
                    false
                } else {
                    Local(Value, Depth + 1)
                }
            }),
            Value::Array(Items) => Items.iter().all(|Item| Local(Item, Depth + 1)),
            _ => true,
        }
    }
    Bounded(Value)?;
    if !Local(Value, 0) {
        return Err(Fault::New(
            "Workflow.Schema",
            "Only bounded local schemas are supported",
        ));
    }
    Ok(())
}
pub fn Schema(Value: &Value) -> Result<jsonschema::Validator> {
    AdmitSchema(Value)?;
    jsonschema::validator_for(Value).map_err(|Error| Diagnostic("Workflow.Schema", Error))
}
fn Diagnostic(Code: &str, Message: impl std::fmt::Display) -> Fault {
    // The original input stays in the owned step; diagnostics cannot grow with it.
    Fault::New(
        Code,
        Message.to_string().chars().take(1024).collect::<String>(),
    )
}

#[derive(Clone)]
pub struct Graph {
    pub Dependencies: BTreeMap<String, BTreeSet<String>>,
}
pub fn Graph(Definition: &WorkflowDefinition) -> Result<Graph> {
    Shape(Definition)?;
    Schema(&Definition.InputSchema)?;
    Schema(&Definition.OutputSchema)?;
    Edges(Definition)
}
fn Shape(Definition: &WorkflowDefinition) -> Result<()> {
    let Value = json!(Definition);
    Bounded(&Value)?;
    ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &Value)
        .map_err(|Error| Fault::New("Workflow.Definition", Error))
}
fn NodeDependencies(Node: &WorkflowNode, Index: usize) -> Result<BTreeSet<String>> {
    let Mapped = |Field, Value: &Value| {
        Dependencies(Value).map_err(|Error| {
            let Error = Mapping::At(Error, Field);
            let Error = Mapping::At(Error, &Index.to_string());
            Mapping::At(Error, "Nodes").Param("Node", Node.Id.clone())
        })
    };
    let mut Dependencies = Mapped("Input", &Node.Input)?;
    if let Some(Condition) = &Node.When {
        Dependencies.extend(Mapped("When", Condition)?);
    }
    Dependencies.extend(Node.DependsOn.iter().cloned());
    Ok(Dependencies)
}

/// The dependency graph of a definition whose shape and schemas were admitted.
fn Edges(Definition: &WorkflowDefinition) -> Result<Graph> {
    let mut Edges = BTreeMap::new();
    for (Index, Node) in Definition.Nodes.iter().enumerate() {
        let Deps = NodeDependencies(Node, Index)?;
        if Edges.insert(Node.Id.clone(), Deps).is_some() {
            return Err(Fault::New("Workflow.Duplicate", "Duplicate node ID"));
        }
    }
    let mut References =
        Dependencies(&Definition.Output).map_err(|Error| Mapping::At(Error, "Output"))?;
    References.extend(Edges.values().flat_map(|Targets| Targets.iter().cloned()));
    if References.iter().any(|Id| !Edges.contains_key(Id)) {
        return Err(Fault::New("Workflow.Reference", "Unknown node dependency"));
    }
    let mut Complete = BTreeSet::new();
    loop {
        let Next: Vec<_> = Edges
            .iter()
            .filter(|(Id, Deps)| !Complete.contains(*Id) && Deps.is_subset(&Complete))
            .map(|(Id, _)| Id.clone())
            .collect();
        if Next.is_empty() {
            break;
        }
        Complete.extend(Next);
    }
    if Complete.len() != Edges.len() {
        return Err(Fault::New(
            "Workflow.Cycle",
            "Workflow dependencies contain a cycle",
        ));
    }
    Ok(Graph {
        Dependencies: Edges,
    })
}

#[derive(Clone)]
pub struct NodeSpec {
    pub Kind: String,
    pub ImplementationDigest: String,
    pub ConfigSchema: Value,
    pub InputSchema: Value,
    pub OutputSchema: Value,
    pub SideEffect: SideEffect,
}
#[derive(Clone)]
pub struct NodeContext {
    pub Session: SessionContext,
    pub WorkflowId: String,
    pub NodeId: String,
    pub Attempt: u64,
    pub StepPath: String,
    /// Remaining original step/ancestor deadline at dispatch.
    pub Deadline: tokio::time::Instant,
}
#[async_trait]
pub trait NodeExecutor: Send + Sync {
    fn Specification(&self) -> NodeSpec;
    /// Configured ports and retry authority enter the immutable prepared plan.
    fn Resolve(&self, _Config: &Value) -> Result<WorkflowResolvedNode> {
        Ok(DefaultContract(&self.Specification()))
    }
    /// Trusted executor evidence, never parsed from model or tool response content.
    async fn FailureCertainty(
        &self,
        _Context: &NodeContext,
        _Failure: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        Ok(WorkflowExecutionCertainty::Unknown)
    }
    /// Effect executors must persist intent and confirmed results in the owned
    /// node journal, and settle cancellation before returning. Extensions opt in
    /// only after implementing the same recovery contract as built-in nodes.
    fn JournalsEffects(&self) -> bool {
        false
    }
    fn ValidateSession(&self, _Snapshot: &SessionSnapshot, _Config: &Value) -> Result<()> {
        Ok(())
    }
    /// Additional Session-pinned dependencies included in whole-workflow approval.
    fn Dependencies(&self, _Snapshot: &SessionSnapshot, _Config: &Value) -> Result<Option<Value>> {
        Ok(None)
    }
    /// Structural invocation: evaluated from validated configuration, before approval.
    fn Composition(&self, _Config: &Value) -> Result<Option<Composition>> {
        Ok(None)
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value>;
}
fn DefaultContract(Spec: &NodeSpec) -> WorkflowResolvedNode {
    WorkflowResolvedNode {
        Kind: Spec.Kind.clone(),
        ImplementationDigest: Spec.ImplementationDigest.clone(),
        InputSchema: Spec.InputSchema.clone(),
        OutputSchema: Spec.OutputSchema.clone(),
        RetrySafety: WorkflowRetrySafety::Never,
    }
}
/// Completes when the answer of `WorkflowJournal::Ready` may have changed since
/// the watch was opened or last completed. It never completes on its own.
#[async_trait]
pub trait ReadinessWatch: Send {
    async fn Changed(&mut self);
}
#[async_trait]
pub trait WorkflowJournal: Send + Sync {
    /// Durable wakeups also release parked branches while other branches still run.
    async fn Waits(&self) -> Result<Vec<WorkflowWait>> {
        Ok(Vec::new())
    }
    /// Atomically commits the failed attempt and its durable retry wakeup.
    async fn Retry(
        &self,
        _Context: &NodeContext,
        _Failure: &Fault,
        _Observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        Err(Fault::New(
            "Workflow.RetryJournal",
            "Journal does not support durable retries",
        ))
    }
    /// Persists one iteration's immutable input or returns its committed output.
    async fn Iteration(
        &self,
        _Context: &NodeContext,
        _Iteration: u64,
        _Input: &Value,
    ) -> Result<Option<Value>> {
        Err(Fault::New(
            "Workflow.IterationJournal",
            "Journal does not support durable iterations",
        ))
    }
    async fn CommitIteration(
        &self,
        _Context: &NodeContext,
        _Iteration: u64,
        _Input: &Value,
        _Output: &Value,
    ) -> Result<()> {
        Err(Fault::New(
            "Workflow.IterationJournal",
            "Journal does not support durable iterations",
        ))
    }
    async fn Remaining(&self, _Path: &str, Seconds: u64) -> Result<std::time::Duration> {
        Ok(std::time::Duration::from_secs(Seconds))
    }
    async fn ScopeRemaining(&self, _Path: &str, Seconds: u64) -> Result<std::time::Duration> {
        Ok(std::time::Duration::from_secs(Seconds))
    }
    /// Latest committed attempt for each node, including interrupted reservations.
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>>;
    /// False means paused. Closure/cancellation and lost ownership return an error.
    async fn Ready(&self) -> Result<bool>;
    /// Watches whatever `ready` reads. Opened before `ready` is asked, so a
    /// change between that answer and the wait still completes the wait.
    async fn Watch(&self) -> Result<Box<dyn ReadinessWatch>>;
    /// Rechecks durable ownership and pause before reserving this attempt.
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        Skipped: bool,
    ) -> Result<WorkflowStepRun>;
    async fn Finish(&self, Node: &str, Attempt: u64, Result: &Result<Value>) -> Result<()>;
    /// Record every step still reserved as running as interrupted. Only called
    /// while no node task of this workflow executes; afterwards no reservation
    /// blocks a resume. Unknown dispatched effects keep their own records.
    async fn InterruptRunning(&self) -> Result<()>;
}
struct Registered {
    Executor: Arc<dyn NodeExecutor>,
    Spec: NodeSpec,
    Config: Arc<jsonschema::Validator>,
}
#[derive(Clone)]
pub struct Registry {
    Entries: BTreeMap<String, Arc<Registered>>,
    /// Every clone of one registry validates against the same compilations.
    Schemas: Arc<crate::Schemas::SchemaCache>,
}
impl Registry {
    /// The validator of an admitted workflow schema, compiled once per content.
    pub fn Schema(&self, Value: &Value) -> Result<Arc<jsonschema::Validator>> {
        AdmitSchema(Value)?;
        self.Schemas
            .Compiled(Value)
            .map_err(|Error| Fault::New("Workflow.Schema", Error))
    }
    pub fn SideEffect(&self, Plan: &CompositionPlan) -> Result<SideEffect> {
        for Node in Plan.Paths.values() {
            if self.Entry(&Node.Kind)?.Spec.SideEffect != SideEffect::None {
                return Ok(SideEffect::Reconcile);
            }
        }
        Ok(SideEffect::None)
    }
    pub fn New(mut Executors: Vec<Arc<dyn NodeExecutor>>) -> Result<Self> {
        Executors.extend(WorkflowComposition::Builtins());
        Executors.extend(DataNodes::Builtins());
        if Executors.len() > crate::Limits::WorkflowNodeKinds {
            return Err(Fault::New(
                "Workflow.ExecutorLimit",
                format!(
                    "At most {} workflow node kinds may be registered",
                    crate::Limits::WorkflowNodeKinds
                ),
            ));
        }
        let mut Registry = Self {
            Entries: BTreeMap::new(),
            Schemas: Arc::default(),
        };
        for Executor in Executors {
            let Spec = Executor.Specification();
            if Spec.SideEffect != SideEffect::None && !Executor.JournalsEffects() {
                return Err(Fault::New(
                    "Workflow.EffectJournal",
                    "Effect nodes require the durable activity journal contract",
                ));
            }
            if Spec.Kind.is_empty()
                || Spec.Kind.len() > 128
                || Spec.ImplementationDigest.is_empty()
                || Spec.ImplementationDigest.len() > 256
            {
                return Err(Fault::New(
                    "Workflow.Executor",
                    "Escapement requires a bounded node identity",
                ));
            }
            let Item = Registered {
                Config: Registry.Schema(&Spec.ConfigSchema)?,
                Spec: Spec.clone(),
                Executor,
            };
            if Registry.Entries.insert(Spec.Kind, Arc::new(Item)).is_some() {
                return Err(Fault::New(
                    "Workflow.ExecutorDuplicate",
                    "Duplicate node kind",
                ));
            }
        }
        Ok(Registry)
    }
    pub fn Validate(
        &self,
        Definition: &WorkflowDefinition,
        Snapshot: Option<&SessionSnapshot>,
    ) -> Result<Graph> {
        Shape(Definition)?;
        self.Schema(&Definition.InputSchema)?;
        self.Schema(&Definition.OutputSchema)?;
        let Graph = Edges(Definition)?;
        for (Index, Node) in Definition.Nodes.iter().enumerate() {
            let Locate = |Error: Fault, Field: &str| {
                Error
                    .Param("Node", Node.Id.clone())
                    .Param("Path", format!("/Nodes/{Index}/{Field}"))
            };
            let Entry = self
                .Entry(&Node.Kind)
                .map_err(|Error| Locate(Error, "Kind"))?;
            Entry.Config.validate(&Node.Config).map_err(|Error| {
                let Field = format!("config{}", Error.instance_path);
                Locate(Diagnostic("Workflow.Config", Error), &Field)
            })?;
            self.Resolve(Node).map_err(|Error| {
                let Field = if Error.Code == "Workflow.RetryPolicy" {
                    "FailurePolicy"
                } else {
                    "Config"
                };
                Locate(Error, Field)
            })?;
            if let Some(Snapshot) = Snapshot {
                Entry
                    .Executor
                    .ValidateSession(Snapshot, &Node.Config)
                    .map_err(|Error| Locate(Error, "Config"))?;
            }
        }
        Contracts::Validate(self, Definition)?;
        Ok(Graph)
    }
    fn Entry(&self, Kind: &str) -> Result<&Arc<Registered>> {
        self.Entries.get(Kind).ok_or_else(|| {
            Fault::New("Workflow.NodeKind", "Workflow node kind is not registered")
                .Param("Kind", Kind)
        })
    }
    pub fn Resolve(&self, Node: &WorkflowNode) -> Result<WorkflowResolvedNode> {
        let Entry = self.Entry(&Node.Kind)?;
        let Resolved = Entry.Executor.Resolve(&Node.Config)?;
        if Resolved.Kind != Entry.Spec.Kind
            || Resolved.ImplementationDigest != Entry.Spec.ImplementationDigest
        {
            return Err(Fault::New(
                "Workflow.Executor",
                "Resolved node identity differs from registration",
            ));
        }
        self.Schema(&Resolved.InputSchema)?;
        self.Schema(&Resolved.OutputSchema)?;
        if let Some(Policy) = &Node.FailurePolicy {
            if Policy.Mode == "Retry"
                && (Resolved.RetrySafety != WorkflowRetrySafety::ReadOnly
                    || Entry.Spec.SideEffect != SideEffect::None
                    || Entry.Executor.Composition(&Node.Config)?.is_some())
            {
                return Err(Fault::New(
                    "Workflow.RetryPolicy",
                    "Node does not declare read-only retry authority",
                ));
            }
            if Policy.InitialDelayMilliseconds > Policy.MaxDelayMilliseconds {
                return Err(Fault::New(
                    "Workflow.RetryPolicy",
                    "Initial delay exceeds maximum delay",
                ));
            }
        }
        Ok(Resolved)
    }
    pub fn Identities(&self, Definition: &WorkflowDefinition) -> Result<Value> {
        Definition.Nodes.iter().map(|Node| {
            let Spec = &self.Entry(&Node.Kind)?.Spec;
            let Resolved = self.Resolve(Node)?;
            Ok((Node.Id.clone(), json!({"Kind":Spec.Kind,"Digest":Spec.ImplementationDigest,"Config":Spec.ConfigSchema,"Input":Resolved.InputSchema,"Output":Resolved.OutputSchema,"RetrySafety":Resolved.RetrySafety})))
        }).collect::<Result<serde_json::Map<_,_>>>().map(Value::Object)
    }
    pub fn Dependencies(
        &self,
        Plan: &CompositionPlan,
        Snapshot: &SessionSnapshot,
    ) -> Result<Value> {
        let mut Selected = serde_json::Map::new();
        for (Path, Node) in &Plan.Paths {
            if let Some(Value) = self
                .Entry(&Node.Kind)?
                .Executor
                .Dependencies(Snapshot, &Node.Config)?
            {
                Selected.insert(Path.clone(), Value);
            }
        }
        Ok(Value::Object(Selected))
    }
    pub fn Manifests(&self) -> WorkflowNodeList {
        WorkflowNodeList {
            Items: self
                .Entries
                .values()
                .map(|Entry| WorkflowNodeManifest {
                    Kind: Entry.Spec.Kind.clone(),
                    ImplementationDigest: Entry.Spec.ImplementationDigest.clone(),
                    ConfigSchema: Entry.Spec.ConfigSchema.clone(),
                    InputSchema: Entry.Spec.InputSchema.clone(),
                    OutputSchema: Entry.Spec.OutputSchema.clone(),
                    SideEffect: Entry.Spec.SideEffect.clone(),
                    RetrySafety: None,
                })
                .collect(),
        }
    }
    pub fn Plan(
        &self,
        Definition: &WorkflowDefinition,
        Snapshot: &SessionSnapshot,
    ) -> Result<CompositionPlan> {
        CompositionPlan::New(self, Definition, Snapshot)
    }
    pub async fn Execute(
        &self,
        Context: &SessionContext,
        WorkflowId: &str,
        Definition: &WorkflowDefinition,
        Input: &Value,
        Journal: Arc<dyn WorkflowJournal>,
    ) -> Result<Value> {
        let Plan = self.Plan(Definition, &Context.Snapshot)?;
        Plan.ValidateCheckpoints(self, &Journal.Steps().await?)?;
        let Result = Runner::Execute(
            self.clone(),
            Plan,
            Context.clone(),
            WorkflowId.into(),
            Definition.clone(),
            Input.clone(),
            Journal.clone(),
        )
        .await;
        if Result.is_err() {
            // Every node task has ended. A step is still running only because its
            // final state could not be committed; the storage fault outranks the
            // workflow's own error because the owner cannot resume until it clears.
            Journal.InterruptRunning().await?;
        }
        Result
    }
}

/// Path of a step within its Job; a top-level step states none and is
/// addressed by its node.
pub fn StepPath(Step: &WorkflowStepRun) -> &str {
    Step.StepPath.as_deref().unwrap_or(&Step.NodeId)
}
