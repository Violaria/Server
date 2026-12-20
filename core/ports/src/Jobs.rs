//! Executor-independent plans and output. Server admission combines quotas with Kernel workspace claims.
use crate::*;

pub use ArmillaryKernel::Workspace::{WorkspaceBusy, WorkspaceGate, WorkspaceHold};

#[derive(Clone, Debug)]
pub struct JobExecutorSpec {
    pub Kind: String,
    pub InputSchema: Value,
    pub ImplementationDigest: String,
}

pub struct JobContext {
    pub Session: SessionContext,
    pub JobId: String,
    pub CallId: String,
    pub Binding: Option<JobBinding>,
    pub Recovering: bool,
}
impl std::ops::Deref for JobContext {
    type Target = SessionContext;
    fn deref(&self) -> &SessionContext {
        &self.Session
    }
}

#[async_trait]
pub trait JobOutput: Send + Sync {
    /// Persist retained text before publishing its cursor; truncated can accompany an empty chunk.
    async fn Append(&self, Stream: &str, Text: &str, Truncated: bool) -> Result<()>;
}

#[async_trait]
pub trait JobExecutor: Send + Sync {
    fn RegisteredClass(&self) -> ExecutionClass {
        ExecutionClass::Task
    }
    fn DeviceOperation(&self) -> Option<JobRegistration::DeviceOperation> {
        None
    }
    fn WorkflowPlanner(&self) -> Option<&dyn JobRegistration::WorkflowPlanner> {
        None
    }
    fn Specification(&self) -> JobExecutorSpec;
    fn SpecificationFor(&self, _Snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        Some(self.Specification())
    }
    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan>;
    /// Physical resource group held for the approved Job, including during adoption.
    fn Resource(&self, _Plan: &JobPlan) -> Result<Option<JobResource>> {
        Ok(None)
    }
    fn Recoverable(&self) -> bool {
        false
    }
    /// Whether a fault from Observe or Stop confirms that the execution has
    /// ended at its owner. Adoption then proceeds and Execute records the end.
    fn Ended(&self, _Error: &Fault) -> bool {
        false
    }
    /// The workspace this executor's Jobs change; the scheduler holds it for
    /// the Job's whole execution. None for Jobs that change no workspace.
    fn WorkspaceGate(&self, _Context: &SessionContext) -> Result<Option<Arc<dyn WorkspaceGate>>> {
        Ok(None)
    }
    async fn Stop(&self, _Context: &JobContext) -> Result<()> {
        Err(Fault::New(
            "Job.InteractionUnsupported",
            "Executor has no independent lifecycle",
        ))
    }
    /// Computes an immutable checkpoint without dispatching the effect.
    async fn Bind(&self, _Context: &JobContext, _Plan: &JobPlan) -> Result<Option<JobBinding>> {
        Ok(None)
    }
    async fn Observe(&self, _Context: &JobContext, _After: &str) -> Result<JobObservation> {
        Err(Fault::New(
            "Job.InteractionUnsupported",
            "Executor has no observation port",
        ))
    }
    fn ValidateInteraction(&self, _Operation: &Value) -> Result<()> {
        Err(Fault::New(
            "Job.InteractionUnsupported",
            "Executor has no interaction port",
        ))
    }
    async fn Interact(
        &self,
        _Context: &JobContext,
        _Request: &JobInteractionRequest,
    ) -> Result<Value> {
        Err(Fault::New(
            "Job.InteractionUnsupported",
            "Executor has no interaction port",
        ))
    }
    /// Ok confirms an outcome, including a definite pre-dispatch rejection.
    /// Err leaves a dispatched effect uncertain and is classified by sideEffect.
    async fn Execute(
        &self,
        Context: &JobContext,
        Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome>;
}

pub fn JobPreview(Job: JobPlan) -> ToolPreview {
    ToolPreview::Job(PreparedJob(Job))
}
pub fn PreparedJob(Job: JobPlan) -> JobToolPreview {
    JobToolPreview {
        Kind: "Job".into(),
        Digest: Digest(&crate::StableJson::ToVec(&json!(Job)).expect("JSON value")),
        Job,
    }
}

pub fn JobInteractionResult(Call: &ToolCall, Receipt: JobInteractionReceipt) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: Receipt.Value.clone(),
        IsError: false,
        Artifacts: vec![],
        Receipt: Some(EffectReceipt::JobInteraction(JobInteractionEffectReceipt {
            Kind: "JobInteraction".into(),
            JobInteraction: Receipt,
        })),
    }
}
