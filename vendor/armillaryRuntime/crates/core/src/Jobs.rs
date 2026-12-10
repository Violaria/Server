//! Executor-independent plans and output. The kernel schedules Jobs and the Host supplies persistence.
use crate::*;

pub use ArmillaryKernel::JobAdmissionPolicy::{WorkspaceBusy, WorkspaceGate, WorkspaceHold};

#[derive(Clone, Debug)]
pub struct JobExecutorSpec {
    pub kind: String,
    pub inputSchema: Value,
    pub implementationDigest: String,
}

pub struct JobContext {
    pub session: SessionContext,
    pub jobId: String,
    pub callId: String,
    pub binding: Option<JobBinding>,
    pub recovering: bool,
}
impl std::ops::Deref for JobContext {
    type Target = SessionContext;
    fn deref(&self) -> &SessionContext {
        &self.session
    }
}

#[async_trait]
pub trait JobOutput: Send + Sync {
    /// Persist retained text before publishing its cursor; truncated can accompany an empty chunk.
    async fn append(&self, stream: &str, text: &str, truncated: bool) -> Result<()>;
}

#[async_trait]
pub trait JobExecutor: Send + Sync {
    fn RegisteredClass(&self) -> ExecutionClass {
        ExecutionClass::Task
    }
    fn specification(&self) -> JobExecutorSpec;
    fn specificationFor(&self, _snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        Some(self.specification())
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan>;
    /// Physical resource group held for the approved Job, including during adoption.
    fn resource(&self, _plan: &JobPlan) -> Result<Option<JobResource>> {
        Ok(None)
    }
    fn recoverable(&self) -> bool {
        false
    }
    /// The workspace this executor's Jobs change; the scheduler holds it for
    /// the Job's whole execution. None for Jobs that change no workspace.
    fn workspaceGate(&self, _context: &SessionContext) -> Result<Option<Arc<dyn WorkspaceGate>>> {
        Ok(None)
    }
    async fn stop(&self, _context: &JobContext) -> Result<()> {
        Err(Fault::new(
            "job.interactionUnsupported",
            "Executor has no independent lifecycle",
        ))
    }
    /// Computes an immutable checkpoint without dispatching the effect.
    async fn bind(&self, _context: &JobContext, _plan: &JobPlan) -> Result<Option<JobBinding>> {
        Ok(None)
    }
    async fn observe(&self, _context: &JobContext, _after: &str) -> Result<JobObservation> {
        Err(Fault::new(
            "job.interactionUnsupported",
            "Executor has no observation port",
        ))
    }
    fn validateInteraction(&self, _operation: &Value) -> Result<()> {
        Err(Fault::new(
            "job.interactionUnsupported",
            "Executor has no interaction port",
        ))
    }
    async fn interact(
        &self,
        _context: &JobContext,
        _request: &JobInteractionRequest,
    ) -> Result<Value> {
        Err(Fault::new(
            "job.interactionUnsupported",
            "Executor has no interaction port",
        ))
    }
    /// Ok confirms an outcome, including a definite pre-dispatch rejection.
    /// Err leaves a dispatched effect uncertain and is classified by sideEffect.
    async fn execute(
        &self,
        context: &JobContext,
        plan: &JobPlan,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome>;
}

pub fn jobPreview(job: JobPlan) -> ToolPreview {
    ToolPreview::Job(preparedJob(job))
}
pub fn preparedJob(job: JobPlan) -> JobToolPreview {
    JobToolPreview {
        kind: "job".into(),
        digest: digest(&crate::StableJson::toVec(&json!(job)).expect("JSON value")),
        job,
    }
}

pub fn jobInteractionResult(call: &ToolCall, receipt: JobInteractionReceipt) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: receipt.value.clone(),
        isError: false,
        artifacts: vec![],
        receipt: Some(EffectReceipt::JobInteraction(JobInteractionEffectReceipt {
            kind: "jobInteraction".into(),
            jobInteraction: receipt,
        })),
    }
}
