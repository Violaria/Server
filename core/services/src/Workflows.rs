//! Escapement is an owned Job executor; node implementations do not schedule work.
use crate::*;
use ArmillaryServerPorts::JobRegistration::WorkflowPlanner;
use ArmillaryServerPorts::Workflow::{
    self, NodeContext, NodeExecutor, NodeSpec, Registry, WorkflowJournal,
};
use ArmillaryServerPorts::{Digest, JobContext, JobExecutor, JobExecutorSpec, JobOutput};
use async_trait::async_trait;
pub(crate) struct Workflows {
    pub Registry: Registry,
    Scheduler: Arc<dyn Workflow::WorkflowExecutor>,
    Store: Store,
}
pub(crate) fn SandboxWorkers(Workers: &Workers) -> Vec<ToolDefinition> {
    Workers
        .Describe()
        .into_iter()
        .filter(|Definition| Definition.Attributes.Isolation == Some(ToolIsolation::Sandbox))
        .collect()
}

impl Workflows {
    pub fn New(
        Store: Store,
        Capabilities: Arc<Capabilities>,
        Scheduler: Arc<dyn Workflow::WorkflowExecutor>,
        mut Additional: Vec<Arc<dyn NodeExecutor>>,
    ) -> Result<Arc<Self>> {
        Additional.push(Arc::new(ValueNode));
        Additional.push(Arc::new(WaitNode(Store.clone())));
        Additional.push(Arc::new(CapabilityNode(Capabilities)));
        Ok(Arc::new(Self {
            Registry: Registry::New(Additional)?,
            Scheduler,
            Store,
        }))
    }
    pub fn ValidateSnapshot(&self, Snapshot: &SessionSnapshot) -> Result<()> {
        if ArmillaryServerPorts::StableJson::ToVec(&Snapshot.WorkflowDefinitions)
            .expect("JSON")
            .len()
            > crate::Limits::WorkflowDefinitionsBytes
        {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                format!(
                    "Session workflow definitions exceed {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::WorkflowDefinitionsBytes)
                ),
            ));
        }
        for (Alias, Definition) in Snapshot
            .WorkflowDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.iter())
        {
            if Alias.is_empty() || Alias.len() > crate::Limits::WorkflowAliasBytes {
                return Err(Fault::New(
                    "Workflow.Alias",
                    format!(
                        "Workflow alias must contain 1..{} bytes",
                        crate::Limits::WorkflowAliasBytes
                    ),
                ));
            }
            self.Registry.Plan(Definition, Snapshot)?;
        }
        Ok(())
    }
    fn Definition<'a>(
        &self,
        Snapshot: &'a SessionSnapshot,
        Input: &Value,
    ) -> Result<&'a WorkflowDefinition> {
        let Alias = Input["Workflow"]
            .as_str()
            .ok_or_else(|| Fault::New("Workflow.Input", "Workflow alias is missing"))?;
        Snapshot
            .WorkflowDefinitions
            .as_ref()
            .and_then(|Definitions| Definitions.get(Alias))
            .ok_or_else(|| Fault::New("Workflow.NotBound", "Workflow is not bound in this Session"))
    }
}
struct ValueNode;
struct WaitNode(Store);
#[async_trait]
impl NodeExecutor for WaitNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Wait".into(),
            ImplementationDigest: Digest(b"armillaryWorkflowWait"),
            ConfigSchema: json!({"type":"object","properties":{"Seconds":{"type":"integer","minimum":1,"maximum":LimitWorkflowSeconds},"Signal":{"type":"string","minLength":1,"maxLength":64,"pattern":"^[A-Za-z0-9_.-]+$"}},"oneOf":[{"required":["Seconds"]},{"required":["Signal"]}],"additionalProperties":false}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        self.0.PollWorkflowWait(Context, Config, Input).await
    }
}
#[async_trait]
impl NodeExecutor for ValueNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Value".into(),
            ImplementationDigest: Digest(b"armillaryWorkflowValue"),
            ConfigSchema: json!({"type":"object","properties":{},"additionalProperties":false}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(
        &self,
        _Context: &NodeContext,
        _Config: &Value,
        Input: &Value,
    ) -> Result<Value> {
        Ok(Input.clone())
    }
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilityNodeConfig {
    Binding: String,
}
struct CapabilityNode(Arc<Capabilities>);
#[async_trait]
impl NodeExecutor for CapabilityNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Capability".into(),
            ImplementationDigest: Digest(b"armillaryWorkflowCapability"),
            ConfigSchema: json!({"type":"object","properties":{"Binding":{"type":"string","minLength":1,"maxLength":64}},"required":["Binding"],"additionalProperties":false}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    fn ValidateSession(&self, Snapshot: &SessionSnapshot, Config: &Value) -> Result<()> {
        if !crate::CapabilityRouting::CallsUnattended(&Snapshot.Recipe.Permissions) {
            return Err(Fault::New(
                "Workflow.Permission",
                "Capability nodes require authorized CallCapability without per-call approval; the whole workflow still requires StartJob approval",
            ));
        }
        let Alias = crate::WorkflowAgents::NodeConfig::<CapabilityNodeConfig>(Config)?.Binding;
        let Binding = Snapshot
            .CapabilityBindings
            .as_ref()
            .and_then(|Bindings| Bindings.get(&Alias))
            .ok_or_else(|| {
                Fault::New("Workflow.Binding", "Node references an unbound capability")
            })?;
        if Binding.Capability.SideEffect != SideEffect::None {
            return Err(Fault::New(
                "Capability.JobRequired",
                "Rendering requires its own approved Job",
            ));
        }
        self.0.ValidateResolved(Binding)
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        let Request = CapabilityCall {
            Binding: crate::WorkflowAgents::NodeConfig::<CapabilityNodeConfig>(Config)?.Binding,
            Input: Input.clone(),
        };
        let CallId = format!(
            "wf_{}",
            ArmillaryServerPorts::StableJson::Digest(&(&Context.WorkflowId, &Context.StepPath))
        );
        let Authority = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
                Kind: "Workflow".into(),
                SessionId: Context.Session.SessionId.clone(),
                JobId: Context.WorkflowId.clone(),
                StepId: Context.StepPath.clone(),
            }),
            Fence: Some(GatewayExecutionFence {
                Kind: "Workflow".into(),
                Epoch: Context.Attempt,
            }),
        };
        Ok(json!(
            self.0
                .CallOwned(&Context.Session, &CallId, &Request, &Authority)
                .await?
        ))
    }
}
pub(crate) struct WorkflowJob(pub Arc<Workflows>);
impl WorkflowPlanner for WorkflowJob {
    fn Plan(&self, Snapshot: &SessionSnapshot, Input: &Value) -> Result<JobPlan> {
        self.0
            .Registry
            .Schema(&InputSchema())?
            .validate(Input)
            .map_err(|Error| Fault::New("Workflow.Input", Error.to_string()))?;
        let Definition = self.0.Definition(Snapshot, Input)?;
        let Composition = self.0.Registry.Plan(Definition, Snapshot)?;
        Workflow::Bounded(&Input["Input"])?;
        self.0
            .Registry
            .Schema(&Definition.InputSchema)?
            .validate(&Input["Input"])
            .map_err(|Error| Fault::New("Workflow.Input", Error.to_string()))?;
        let mut Prepared = json!({"Definition":Definition,"Nodes":self.0.Registry.Identities(Definition)?,"Capabilities":Snapshot.CapabilityBindings,"Composition":Composition.Prepared(&self.0.Registry)?});
        // A definition that states no budget may spend the whole grant of its Session.
        let Budget = match Definition.Budget.clone() {
            Some(Explicit) => Explicit,
            // Only an omitted budget uses the workflow policy.
            None => WorkflowBudget {
                MaxTurns: Snapshot.Recipe.Budget.MaxTurns,
                MaxOutputTokens: Snapshot.Recipe.Budget.MaxOutputTokens,
            },
        };
        if Budget.MaxTurns > Snapshot.Recipe.Budget.MaxTurns
            || Budget.MaxOutputTokens > Snapshot.Recipe.Budget.MaxOutputTokens
        {
            return Err(Fault::New(
                "Workflow.Budget",
                "Workflow budget exceeds its Session grant",
            ));
        }
        Prepared["WorkflowBudget"] = json!(Budget);
        let Dependencies = self.0.Registry.Dependencies(&Composition, Snapshot)?;
        if Dependencies
            .as_object()
            .is_some_and(|Object| !Object.is_empty())
        {
            Prepared["NodeDependencies"] = Dependencies;
        }
        let Spec = self.Specification();
        let Plan = JobPlan {
            Kind: Spec.Kind,
            ExecutorDigest: Spec.ImplementationDigest,
            SideEffect: self.0.Registry.SideEffect(&Composition)?,
            Input: Input.clone(),
            Prepared,
            TimeoutSeconds: Definition.TimeoutSeconds,
            OutputLimitBytes: crate::Limits::JobOutputBytes,
        };
        if ArmillaryServerPorts::StableJson::ToVec(&Plan)
            .expect("JSON")
            .len()
            > crate::Limits::WorkflowPlanBytes
        {
            return Err(Fault::New(
                "Workflow.PlanLimit",
                format!(
                    "Prepared workflow plan exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::WorkflowPlanBytes)
                ),
            ));
        }
        Ok(Plan)
    }
}
fn InputSchema() -> Value {
    json!({"type":"object","properties":{"Workflow":{"type":"string","minLength":1,"maxLength":64},"Input":{}},"required":["Workflow","Input"],"additionalProperties":false})
}
#[async_trait]
impl JobExecutor for WorkflowJob {
    fn WorkflowPlanner(&self) -> Option<&dyn WorkflowPlanner> {
        Some(self)
    }
    fn RegisteredClass(&self) -> ArmillaryServerPorts::ExecutionClass {
        ArmillaryServerPorts::ExecutionClass::Workflow
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "Escapement".into(),
            InputSchema: InputSchema(),
            ImplementationDigest: Digest(b"armillaryEscapementOrchestration"),
        }
    }
    fn SpecificationFor(&self, Snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        let Definitions = Snapshot
            .WorkflowDefinitions
            .as_ref()
            .filter(|Definitions| !Definitions.is_empty())?;
        let mut Spec = self.Specification();
        Spec.InputSchema["properties"]["Workflow"]["enum"] =
            json!(Definitions.keys().collect::<Vec<_>>());
        Some(Spec)
    }
    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        self.Plan(&Context.Snapshot, Input)
    }
    async fn Execute(
        &self,
        Context: &JobContext,
        Plan: &JobPlan,
        _Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        if self.Prepare(Context, &Plan.Input).await? != *Plan {
            return Err(Fault::New(
                "Workflow.PlanChanged",
                "Workflow or executor identity changed",
            ));
        }
        let mut Definition = self.0.Definition(&Context.Snapshot, &Plan.Input)?.clone();
        Definition.TimeoutSeconds = self
            .0
            .Store
            .WorkflowSecondsRemaining(
                &Context.SessionId,
                &Context.JobId,
                Definition.TimeoutSeconds,
            )
            .await?;
        let Journal = Recorder {
            Store: self.0.Store.clone(),
            Context: Context.Session.clone(),
            Job: Context.JobId.clone(),
        };
        let Value = self
            .0
            .Scheduler
            .Execute(
                &self.0.Registry,
                &Context.Session,
                &Context.JobId,
                &Definition,
                &Plan.Input["Input"],
                Arc::new(Journal),
            )
            .await?;
        let Artifact=self.0.Store.PublishArtifact(&Context.SessionId,&ArmillaryServerPorts::StableJson::ToVec(&Value).expect("JSON"),"application/json",json!({"Kind":"WorkflowResult","JobId":Context.JobId,"Definition":{"Id":Definition.Id,"Revision":Definition.Revision}})).await?;
        Ok(JobOutcome {
            Artifacts: vec![Artifact.clone()],
            Content: json!({"Workflow":Plan.Input["Workflow"],"Output":Artifact,"Steps":Definition.Nodes.len()}),
            IsError: false,
            Receipt: None,
        })
    }
}
struct Recorder {
    Store: Store,
    Context: SessionContext,
    Job: String,
}
struct OwnerWatch {
    Session: Subscription,
    Jobs: Subscription,
}
#[async_trait]
impl Workflow::ReadinessWatch for OwnerWatch {
    async fn Changed(&mut self) {
        tokio::select! {
            _ = self.Session.Changed() => {}
            _ = self.Jobs.Changed() => {}
        }
    }
}
#[async_trait]
impl WorkflowJournal for Recorder {
    async fn Waits(&self) -> Result<Vec<WorkflowWait>> {
        self.Store
            .WorkflowWaits(&self.Context.SessionId, &self.Job)
            .await
    }
    async fn Retry(
        &self,
        Context: &NodeContext,
        Failure: &Fault,
        Observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        self.Store
            .RetryWorkflowStep(Context, Failure, Observation)
            .await
    }
    async fn Iteration(
        &self,
        Context: &NodeContext,
        Iteration: u64,
        Input: &Value,
    ) -> Result<Option<Value>> {
        self.Store
            .BeginWorkflowIteration(Context, Iteration, Input)
            .await
    }
    async fn CommitIteration(
        &self,
        Context: &NodeContext,
        Iteration: u64,
        Input: &Value,
        Output: &Value,
    ) -> Result<()> {
        self.Store
            .CommitWorkflowIteration(Context, Iteration, Input, Output)
            .await
    }
    async fn ScopeRemaining(&self, Path: &str, Seconds: u64) -> Result<Duration> {
        self.Store
            .WorkflowScopeRemaining(&self.Job, Path, Seconds)
            .await
    }
    async fn Remaining(&self, Path: &str, Seconds: u64) -> Result<Duration> {
        self.Store
            .WorkflowStepRemaining(&self.Job, Path, Seconds)
            .await
    }
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(LatestSteps(&self.Store, &self.Context.SessionId, &self.Job)
            .await?
            .into_values()
            .collect())
    }
    async fn InterruptRunning(&self) -> Result<()> {
        InterruptRunningSteps(&self.Store, &self.Context.SessionId, &self.Job).await
    }
    async fn Ready(&self) -> Result<bool> {
        self.Store
            .WorkflowReady(&self.Context.SessionId, &self.Job)
            .await
    }
    async fn Watch(&self) -> Result<Box<dyn Workflow::ReadinessWatch>> {
        // Readiness is the Session's state and the Job's state and cancellation.
        Ok(Box::new(OwnerWatch {
            Session: self
                .Store
                .Subscribe(Topic::Session(self.Context.SessionId.clone()))
                .await?,
            Jobs: self.Store.Subscribe(Topic::Jobs).await?,
        }))
    }
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        Skipped: bool,
    ) -> Result<WorkflowStepRun> {
        self.Store
            .BeginWorkflowStep(
                &self.Context.SessionId,
                &self.Job,
                Path,
                Node,
                Input,
                Skipped,
            )
            .await
    }
    async fn Finish(&self, Node: &str, Attempt: u64, Result: &Result<Value>) -> Result<()> {
        let Interrupted = Err(Fault::New(
            "Workflow.Interrupted",
            "Host shutdown interrupted this step",
        ));
        let Result = if Result.is_err()
            && self
                .Context
                .Control
                .Stopping
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            &Interrupted
        } else {
            Result
        };
        self.Store
            .FinishWorkflowStep(&self.Context.SessionId, &self.Job, Node, Attempt, Result)
            .await
    }
}

/// The latest attempt of every step path of one workflow.
pub(crate) async fn LatestSteps(
    Store: &Store,
    Session: &str,
    Job: &str,
) -> Result<BTreeMap<String, WorkflowStepRun>> {
    let mut Latest = BTreeMap::new();
    for Step in Store.WorkflowSteps(Session, Job).await? {
        Latest.insert(Workflow::StepPath(&Step).to_owned(), Step);
    }
    Ok(Latest)
}
/// Settles the step reservations of a workflow whose execution has ended, so a
/// resume is not refused for a step nobody runs. Dispatched effects without a
/// result keep their activity record and still require reconciliation.
pub(crate) async fn InterruptRunningSteps(Store: &Store, Session: &str, Job: &str) -> Result<()> {
    Store
        .InterruptWorkflowSteps(
            Session,
            Job,
            "Execution ended before the step result was recorded",
        )
        .await
        .map(|_| ())
}
