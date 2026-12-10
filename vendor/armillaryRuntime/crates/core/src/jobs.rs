//! Executor-independent plans and output. Scheduling and storage belong to the Host.
use crate::*;

/// Why a workspace cannot be held for a Job right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceBusy {
    /// A foreground tool of a Run in this Host holds or awaits it.
    Run,
    /// Another process holds its cross-process lease.
    External,
}
/// Held for a running Job; dropping it releases the workspace.
pub type WorkspaceHold = Box<dyn Send + Sync>;
/// The workspace a Job changes, as its executor exposes it to the scheduler.
pub trait WorkspaceGate: Send + Sync {
    /// One key per directory, so Jobs for one directory queue together.
    fn key(&self) -> String;
    /// Holds the workspace for a Job without waiting. A recovered Job's own
    /// process already holds the cross-process lease, so it is not checked.
    fn tryHold(
        &self,
        recovering: bool,
    ) -> Result<std::result::Result<WorkspaceHold, WorkspaceBusy>>;
}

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
    fn specification(&self) -> JobExecutorSpec;
    fn specificationFor(&self, _snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        Some(self.specification())
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan>;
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
        digest: digest(&crate::stableJson::toVec(&json!(job)).expect("JSON value")),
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
