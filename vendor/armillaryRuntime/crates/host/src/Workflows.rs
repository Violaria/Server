//! Escapement is an owned Job executor; node implementations do not schedule work.
use crate::*;
use ArmillaryCore::Workflow::{
    self, NodeContext, NodeExecutor, NodeSpec, Registry, WorkflowJournal,
};
use ArmillaryCore::{JobContext, JobExecutor, JobExecutorSpec, JobOutput, digest};
use async_trait::async_trait;
pub(crate) struct Workflows {
    pub registry: Registry,
    pub host: crate::WorkflowAgents::SourceHost,
    store: Store,
}
pub(crate) fn sandboxWorkers(workers: &Workers) -> Vec<ToolDefinition> {
    workers
        .describe()
        .into_iter()
        .filter(|definition| definition.attributes.isolation == Some(ToolIsolation::Sandbox))
        .collect()
}

impl Workflows {
    pub fn new(
        store: Store,
        capabilities: Arc<Capabilities>,
        host: crate::WorkflowAgents::SourceHost,
        mut additional: Vec<Arc<dyn NodeExecutor>>,
    ) -> Result<Arc<Self>> {
        additional.push(Arc::new(ValueNode));
        additional.push(Arc::new(WaitNode(store.clone())));
        additional.push(Arc::new(CapabilityNode(capabilities)));
        Ok(Arc::new(Self {
            registry: Registry::new(additional)?,
            host,
            store,
        }))
    }
    pub fn validateSnapshot(&self, snapshot: &SessionSnapshot) -> Result<()> {
        if ArmillaryCore::StableJson::toVec(&snapshot.workflowDefinitions)
            .expect("JSON")
            .len()
            > crate::Limits::WORKFLOW_DEFINITIONS_BYTES
        {
            return Err(Fault::new(
                "workflow.valueLimit",
                format!(
                    "Session workflow definitions exceed {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::WORKFLOW_DEFINITIONS_BYTES)
                ),
            ));
        }
        for (alias, definition) in snapshot
            .workflowDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|entries| entries.iter())
        {
            if alias.is_empty() || alias.len() > crate::Limits::WORKFLOW_ALIAS_BYTES {
                return Err(Fault::new(
                    "workflow.alias",
                    format!(
                        "Workflow alias must contain 1..{} bytes",
                        crate::Limits::WORKFLOW_ALIAS_BYTES
                    ),
                ));
            }
            self.registry.plan(definition, snapshot)?;
        }
        Ok(())
    }
    fn definition<'a>(
        &self,
        snapshot: &'a SessionSnapshot,
        input: &Value,
    ) -> Result<&'a WorkflowDefinition> {
        let alias = input["workflow"]
            .as_str()
            .ok_or_else(|| Fault::new("workflow.input", "Workflow alias is missing"))?;
        snapshot
            .workflowDefinitions
            .as_ref()
            .and_then(|definitions| definitions.get(alias))
            .ok_or_else(|| Fault::new("workflow.notBound", "Workflow is not bound in this Session"))
    }
}
struct ValueNode;
struct WaitNode(Store);
#[async_trait]
impl NodeExecutor for WaitNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "wait".into(),
            implementationDigest: digest(b"armillaryWorkflowWait"),
            configSchema: json!({"type":"object","properties":{"seconds":{"type":"integer","minimum":1,"maximum":LimitWorkflowSeconds},"signal":{"type":"string","minLength":1,"maxLength":64,"pattern":"^[A-Za-z0-9_.-]+$"}},"oneOf":[{"required":["seconds"]},{"required":["signal"]}],"additionalProperties":false}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        self.0.pollWorkflowWait(context, config, input).await
    }
}
#[async_trait]
impl NodeExecutor for ValueNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "value".into(),
            implementationDigest: digest(b"armillaryWorkflowValue"),
            configSchema: json!({"type":"object","properties":{},"additionalProperties":false}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(
        &self,
        _context: &NodeContext,
        _config: &Value,
        input: &Value,
    ) -> Result<Value> {
        Ok(input.clone())
    }
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CapabilityNodeConfig {
    binding: String,
}
struct CapabilityNode(Arc<Capabilities>);
#[async_trait]
impl NodeExecutor for CapabilityNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "capability".into(),
            implementationDigest: digest(b"armillaryWorkflowCapability"),
            configSchema: json!({"type":"object","properties":{"binding":{"type":"string","minLength":1,"maxLength":64}},"required":["binding"],"additionalProperties":false}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    fn validateSession(&self, snapshot: &SessionSnapshot, config: &Value) -> Result<()> {
        if !crate::CapabilityRouting::callsUnattended(&snapshot.recipe.permissions) {
            return Err(Fault::new(
                "workflow.permission",
                "Capability nodes require authorized CallCapability without per-call approval; the whole workflow still requires StartJob approval",
            ));
        }
        let alias = crate::WorkflowAgents::nodeConfig::<CapabilityNodeConfig>(config)?.binding;
        let binding = snapshot
            .capabilityBindings
            .as_ref()
            .and_then(|bindings| bindings.get(&alias))
            .ok_or_else(|| {
                Fault::new("workflow.binding", "Node references an unbound capability")
            })?;
        if binding.capability.sideEffect != SideEffect::None {
            return Err(Fault::new(
                "capability.jobRequired",
                "Rendering requires its own approved Job",
            ));
        }
        self.0.validateResolved(binding)
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        let request = CapabilityCall {
            binding: crate::WorkflowAgents::nodeConfig::<CapabilityNodeConfig>(config)?.binding,
            input: input.clone(),
        };
        let callId = format!(
            "wf_{}",
            ArmillaryCore::StableJson::digest(&(&context.workflowId, &context.stepPath))
        );
        let authority = ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
                kind: "workflow".into(),
                sessionId: context.session.sessionId.clone(),
                jobId: context.workflowId.clone(),
                stepId: context.stepPath.clone(),
            }),
            fence: Some(GatewayExecutionFence {
                kind: "workflow".into(),
                epoch: context.attempt,
            }),
        };
        Ok(json!(
            self.0
                .callOwned(&context.session, &callId, &request, &authority)
                .await?
        ))
    }
}
pub(crate) struct WorkflowJob(pub Arc<Workflows>);
impl WorkflowJob {
    pub(super) fn plan(&self, snapshot: &SessionSnapshot, input: &Value) -> Result<JobPlan> {
        self.0
            .registry
            .schema(&inputSchema())?
            .validate(input)
            .map_err(|error| Fault::new("workflow.input", error.to_string()))?;
        let definition = self.0.definition(snapshot, input)?;
        let composition = self.0.registry.plan(definition, snapshot)?;
        Workflow::bounded(&input["input"])?;
        self.0
            .registry
            .schema(&definition.inputSchema)?
            .validate(&input["input"])
            .map_err(|error| Fault::new("workflow.input", error.to_string()))?;
        let mut prepared = json!({"definition":definition,"nodes":self.0.registry.identities(definition)?,"capabilities":snapshot.capabilityBindings,"composition":composition.prepared(&self.0.registry)?});
        // A definition that states no budget may spend the whole grant of its Session.
        let budget = definition.budget.clone().unwrap_or(WorkflowBudget {
            maxTurns: snapshot.recipe.budget.maxTurns,
            maxOutputTokens: snapshot.recipe.budget.maxOutputTokens,
        });
        if budget.maxTurns > snapshot.recipe.budget.maxTurns
            || budget.maxOutputTokens > snapshot.recipe.budget.maxOutputTokens
        {
            return Err(Fault::new(
                "workflow.budget",
                "Workflow budget exceeds its Session grant",
            ));
        }
        prepared["workflowBudget"] = json!(budget);
        let dependencies = self.0.registry.dependencies(&composition, snapshot)?;
        if dependencies
            .as_object()
            .is_some_and(|object| !object.is_empty())
        {
            prepared["nodeDependencies"] = dependencies;
        }
        let plan = JobPlan {
            kind: "escapement".into(),
            executorDigest: self.specification().implementationDigest,
            sideEffect: self.0.registry.sideEffect(&composition)?,
            input: input.clone(),
            prepared,
            timeoutSeconds: definition.timeoutSeconds,
            outputLimitBytes: crate::Limits::JOB_OUTPUT_BYTES,
        };
        if ArmillaryCore::StableJson::toVec(&plan).expect("JSON").len()
            > crate::Limits::WORKFLOW_PLAN_BYTES
        {
            return Err(Fault::new(
                "workflow.planLimit",
                format!(
                    "Prepared workflow plan exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::WORKFLOW_PLAN_BYTES)
                ),
            ));
        }
        Ok(plan)
    }
}
fn inputSchema() -> Value {
    json!({"type":"object","properties":{"workflow":{"type":"string","minLength":1,"maxLength":64},"input":{}},"required":["workflow","input"],"additionalProperties":false})
}
#[async_trait]
impl JobExecutor for WorkflowJob {
    fn RegisteredClass(&self) -> ArmillaryCore::ExecutionClass {
        ArmillaryCore::ExecutionClass::Workflow
    }
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "escapement".into(),
            inputSchema: inputSchema(),
            implementationDigest: digest(b"armillaryEscapementOrchestration"),
        }
    }
    fn specificationFor(&self, snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        let definitions = snapshot
            .workflowDefinitions
            .as_ref()
            .filter(|definitions| !definitions.is_empty())?;
        let mut spec = self.specification();
        spec.inputSchema["properties"]["workflow"]["enum"] =
            json!(definitions.keys().collect::<Vec<_>>());
        Some(spec)
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        self.plan(&context.snapshot, input)
    }
    async fn execute(
        &self,
        context: &JobContext,
        plan: &JobPlan,
        _output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        if self.prepare(context, &plan.input).await? != *plan {
            return Err(Fault::new(
                "workflow.planChanged",
                "Workflow or executor identity changed",
            ));
        }
        let mut definition = self.0.definition(&context.snapshot, &plan.input)?.clone();
        definition.timeoutSeconds = self
            .0
            .store
            .workflowSecondsRemaining(
                &context.sessionId,
                &context.jobId,
                definition.timeoutSeconds,
            )
            .await?;
        let journal = Recorder {
            store: self.0.store.clone(),
            context: context.session.clone(),
            job: context.jobId.clone(),
        };
        let value = self
            .0
            .registry
            .execute(
                &context.session,
                &context.jobId,
                &definition,
                &plan.input["input"],
                Arc::new(journal),
            )
            .await?;
        let artifact=self.0.store.publishArtifact(&context.sessionId,&ArmillaryCore::StableJson::toVec(&value).expect("JSON"),"application/json",json!({"kind":"workflowResult","jobId":context.jobId,"definition":{"id":definition.id,"revision":definition.revision}})).await?;
        Ok(JobOutcome {
            artifacts: vec![artifact.clone()],
            content: json!({"workflow":plan.input["workflow"],"output":artifact,"steps":definition.nodes.len()}),
            isError: false,
            receipt: None,
        })
    }
}
struct Recorder {
    store: Store,
    context: SessionContext,
    job: String,
}
struct OwnerWatch {
    session: Subscription,
    jobs: Subscription,
}
#[async_trait]
impl Workflow::ReadinessWatch for OwnerWatch {
    async fn changed(&mut self) {
        tokio::select! {
            _ = self.session.changed() => {}
            _ = self.jobs.changed() => {}
        }
    }
}
#[async_trait]
impl WorkflowJournal for Recorder {
    async fn waits(&self) -> Result<Vec<WorkflowWait>> {
        self.store
            .workflowWaits(&self.context.sessionId, &self.job)
            .await
    }
    async fn retry(
        &self,
        context: &NodeContext,
        failure: &Fault,
        observation: &WorkflowRetryObservation,
    ) -> Result<()> {
        self.store
            .retryWorkflowStep(context, failure, observation)
            .await
    }
    async fn iteration(
        &self,
        context: &NodeContext,
        iteration: u64,
        input: &Value,
    ) -> Result<Option<Value>> {
        self.store
            .beginWorkflowIteration(context, iteration, input)
            .await
    }
    async fn commitIteration(
        &self,
        context: &NodeContext,
        iteration: u64,
        input: &Value,
        output: &Value,
    ) -> Result<()> {
        self.store
            .commitWorkflowIteration(context, iteration, input, output)
            .await
    }
    async fn scopeRemaining(&self, path: &str, seconds: u64) -> Result<Duration> {
        self.store
            .workflowScopeRemaining(&self.job, path, seconds)
            .await
    }
    async fn remaining(&self, path: &str, seconds: u64) -> Result<Duration> {
        self.store
            .workflowStepRemaining(&self.job, path, seconds)
            .await
    }
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(latestSteps(&self.store, &self.context.sessionId, &self.job)
            .await?
            .into_values()
            .collect())
    }
    async fn interruptRunning(&self) -> Result<()> {
        interruptRunningSteps(&self.store, &self.context.sessionId, &self.job).await
    }
    async fn ready(&self) -> Result<bool> {
        self.store
            .workflowReady(&self.context.sessionId, &self.job)
            .await
    }
    async fn watch(&self) -> Result<Box<dyn Workflow::ReadinessWatch>> {
        // Readiness is the Session's state and the Job's state and cancellation.
        Ok(Box::new(OwnerWatch {
            session: self
                .store
                .subscribe(Topic::Session(self.context.sessionId.clone()))
                .await?,
            jobs: self.store.subscribe(Topic::Jobs).await?,
        }))
    }
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        skipped: bool,
    ) -> Result<WorkflowStepRun> {
        self.store
            .beginWorkflowStep(
                &self.context.sessionId,
                &self.job,
                path,
                node,
                input,
                skipped,
            )
            .await
    }
    async fn finish(&self, node: &str, attempt: u64, result: &Result<Value>) -> Result<()> {
        let interrupted = Err(Fault::new(
            "workflow.interrupted",
            "Host shutdown interrupted this step",
        ));
        let result = if result.is_err()
            && self
                .context
                .control
                .stopping
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            &interrupted
        } else {
            result
        };
        self.store
            .finishWorkflowStep(&self.context.sessionId, &self.job, node, attempt, result)
            .await
    }
}

/// The latest attempt of every step path of one workflow.
pub(crate) async fn latestSteps(
    store: &Store,
    session: &str,
    job: &str,
) -> Result<BTreeMap<String, WorkflowStepRun>> {
    let mut latest = BTreeMap::new();
    for step in store.workflowSteps(session, job).await? {
        latest.insert(Workflow::stepPath(&step).to_owned(), step);
    }
    Ok(latest)
}
/// Settles the step reservations of a workflow whose execution has ended, so a
/// resume is not refused for a step nobody runs. Dispatched effects without a
/// result keep their activity record and still require reconciliation.
pub(crate) async fn interruptRunningSteps(store: &Store, session: &str, job: &str) -> Result<()> {
    store
        .interruptWorkflowSteps(
            session,
            job,
            "Execution ended before the step result was recorded",
        )
        .await
        .map(|_| ())
}
