//! Session-owned execution. No HTTP, database, vendor SDK or process-global context.
use armillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub mod agents;
pub mod automaticCompaction;
pub mod budget;
pub use budget::{BudgetState, SamplingKind, SamplingReservation};
pub mod chunkedCompaction;
pub mod compaction;
pub mod configuration;
pub mod deferredTools;
pub mod dialogue;
pub mod summaryProgram;
pub mod taskMemo;
pub use summaryProgram::{SummaryProgram, SummaryStep};
pub mod context;
pub mod gateway;
pub mod inference;
pub mod inferenceContext;
pub use inferenceContext::{CallContext, InferenceContext, InferenceOwner, InferenceScope};
pub mod memory;
pub mod memoryArchive;
pub mod memoryCapture;
pub mod memoryChunks;
pub mod memoryFederation;
pub mod memoryGeneration;
pub mod memoryIndex;
pub mod memoryQuery;
pub mod memoryRetrieval;
pub mod memoryScope;
pub mod sourceContext;
pub mod stableJson;

pub type Result<T> = std::result::Result<T, Fault>;
pub mod modelControls;
pub mod modelResults;
pub mod native;
pub mod nativeTools;
pub mod permissionRules;
pub mod principals;
mod readOnlyCommands;
mod shellScript;
pub use modelResults::ModelOutcome;
pub mod research;
pub mod schemas;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fault {
    pub code: String,
    pub message: String,
    pub params: Box<Value>,
    /// Trusted, in-process adapter evidence. Wire errors cannot grant retry authority.
    #[serde(skip)]
    pub inference: Option<Box<gateway::health::DriverFailure>>,
}
impl Fault {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            params: Box::new(json!({})),
            inference: None,
        }
    }
    pub fn param(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.params[key] = value.into();
        self
    }
    pub fn cancelled() -> Self {
        Self::new("run.cancelled", "Run was cancelled")
    }
    /// The wire form of this fault for the request or record `requestId`
    /// names. The protocol's fault registry alone answers for the class and
    /// for whether repeating the request can succeed.
    pub fn errorInfo(&self, requestId: impl Into<String>) -> armillaryProtocol::ErrorInfo {
        armillaryProtocol::ErrorInfo {
            code: self.code.clone(),
            class: armillaryProtocol::faultClass(&self.code),
            message: self.message.clone(),
            params: self.params.as_ref().clone(),
            requestId: requestId.into(),
            retryable: armillaryProtocol::faultRetryable(&self.code),
        }
    }
}
impl std::fmt::Display for Fault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Fault {}
pub fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub fn validatePreview(preview: &ToolPreview) -> Result<()> {
    armillaryProtocol::validate("ToolPreview", &json!(preview))
        .map_err(|error| Fault::new("tool.invalidPreview", error))?;
    let body = match preview {
        ToolPreview::FileChange(preview) => json!(preview.fileChange),
        ToolPreview::Command(preview) => json!(preview.command),
        ToolPreview::Job(preview) => json!(preview.job),
        ToolPreview::Mcp(preview) => json!(preview.mcp),
        ToolPreview::Research(preview) => json!(preview.research),
        ToolPreview::JobInteraction(preview) => json!(preview.jobInteraction),
    };
    if preview.digest() != digest(&crate::stableJson::toVec(&body).expect("JSON value")) {
        return Err(Fault::new(
            "tool.invalidPreview",
            "Preview digest does not match its contents",
        ));
    }
    Ok(())
}
pub fn filePreview(change: FileChangePreview) -> ToolPreview {
    ToolPreview::FileChange(FileToolPreview {
        kind: "fileChange".into(),
        digest: digest(&crate::stableJson::toVec(&json!(change)).expect("JSON value")),
        fileChange: change,
    })
}
pub fn commandPreview(command: CommandPreview) -> ToolPreview {
    ToolPreview::Command(CommandToolPreview {
        kind: "command".into(),
        digest: digest(&crate::stableJson::toVec(&json!(command)).expect("JSON value")),
        command,
    })
}
/// Whether a model Recipe profile yields one assistant message: the agent
/// profile, and the one that also declares provider tools.
pub fn singleMessageProfile(profile: &str) -> bool {
    matches!(profile, "agent" | "nativeTools")
}
pub fn textMessage(role: &str, text: impl Into<String>) -> Message {
    Message {
        native: None,
        skill: None,
        source: None,
        id: id(),
        role: role.into(),
        blocks: vec![ContentBlock {
            kind: "text".into(),
            text: Some(text.into()),
            toolCall: None,
            toolResult: None,
            artifact: None,
            nativeTool: None,
        }],
    }
}

pub use armillaryProtocol::ToolDefinition as ToolSpec;

/// The artifact owner of a Session.
pub fn sessionArtifacts(session: &str) -> armillaryProtocol::ArtifactOwner {
    armillaryProtocol::ArtifactOwner {
        kind: "session".into(),
        id: session.into(),
    }
}
/// The artifact owner of a client's model call.
pub fn callArtifacts(call: &str) -> armillaryProtocol::ArtifactOwner {
    armillaryProtocol::ArtifactOwner {
        kind: "call".into(),
        id: call.into(),
    }
}

#[async_trait]
pub trait ArtifactPublisher: Send + Sync {
    async fn publish(
        &self,
        owner: &armillaryProtocol::ArtifactOwner,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef>;
}

/// Session-scoped access to immutable artifacts used by capability adapters.
#[async_trait]
pub trait SessionMediaPort: Send + Sync {
    async fn describe(&self, session: &str, id: &str) -> Result<ArtifactRef>;
    async fn read(&self, session: &str, id: &str, limit: usize) -> Result<(ArtifactRef, Vec<u8>)>;
    async fn publishMedia(
        &self,
        session: &str,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef>;
}

#[derive(Default)]
pub struct Control {
    pub cancel: CancellationToken,
    paused: AtomicBool,
    pub stopping: AtomicBool,
    wake: Notify,
}
impl Control {
    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
    pub fn isPaused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }
    pub fn interrupt(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        self.cancel.cancel();
    }
    pub async fn safePoint(&self, journal: &dyn Journal) -> Result<()> {
        loop {
            let notified = self.wake.notified();
            if self.cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
            if !self.isPaused() {
                return Ok(());
            }
            journal.checkpoint("paused").await?;
            tokio::select! { _ = notified => {}, _ = self.cancel.cancelled() => return Err(Fault::cancelled()) }
        }
    }
}

#[derive(Clone)]
pub struct SessionContext {
    /// Internal purpose restriction; auxiliary inference cannot invoke provider tools.
    pub modelTools: nativeTools::ModelToolMode,
    /// Host-owned choice, never accepted from client/model JSON.
    pub gatewaySelection: Option<Arc<gateway::selection::ModelSelection>>,
    /// Main-Run control values; auxiliary inference uses the Recipe defaults.
    pub modelControls: Option<modelControls::ControlValues>,
    pub sessionId: String,
    pub runId: String,
    pub workspaceId: String,
    /// The Session's worktree, whose directory tools use instead of the workspace's.
    pub worktreeId: Option<String>,
    pub snapshot: SessionSnapshot,
    pub control: Arc<Control>,
}

#[derive(Debug)]
pub struct ModelOutput {
    pub message: Message,
    pub outputTokens: u64,
}

#[async_trait]
pub trait EventSink: Send + Sync {
    async fn remoteInitial(
        &self,
        _initial: &gateway::operations::RemoteInitialResponse,
    ) -> Result<()> {
        Err(Fault::new(
            "model.operationUnsupported",
            "This inference path has no initial response journal",
        ))
    }
    async fn remoteInitialResponse(
        &self,
        _operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn supportsRemoteStream(&self) -> bool {
        false
    }
    async fn remoteFrame(&self, _frame: &gateway::operations::RemoteStreamFrame) -> Result<()> {
        Err(Fault::new(
            "model.operationUnsupported",
            "This inference path has no native frame journal",
        ))
    }
    async fn remoteFrames(
        &self,
        _operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        Err(Fault::new(
            "model.operationUnsupported",
            "This inference path cannot replay native frames",
        ))
    }

    /// Trusted adapter receipt, committed before polling a remote operation.
    /// Ordinary event JSON cannot establish ownership of a provider request.
    async fn remoteOperation(&self, _operation: &ModelOperationResult) -> Result<()> {
        Err(Fault::new(
            "model.operationUnsupported",
            "This inference path has no durable remote-operation journal",
        ))
    }
    /// Internal journal identity for inference tools; never obtained from event JSON.
    fn executionAuthority(&self) -> Option<gateway::ledger::DispatchAuthority> {
        None
    }
    async fn emit(&self, kind: &str, payload: Value) -> Result<()>;
    /// Trusted adapter accounting; ordinary streamed JSON cannot invoke this port.
    async fn usage(&self, _usage: &armillaryProtocol::GatewayUsage) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
pub trait LanguageModel: Send + Sync {
    async fn selectOwned(
        &self,
        request: inference::ModelRequest<'_>,
        _journal: &dyn Journal,
        _slot: &str,
    ) -> Result<SessionContext> {
        Ok(request.context.clone())
    }
    async fn measureOwned(
        &self,
        request: inference::ModelRequest<'_>,
        _journal: &dyn Journal,
    ) -> Result<ContextMeasurement> {
        self.measureContext(
            request.context,
            request.messages,
            request.tools,
            request.remainingTokens,
        )
        .await
    }
    async fn generateResultOwned(
        &self,
        request: inference::ModelRequest<'_>,
        journal: &dyn Journal,
        reservation: &SamplingReservation,
        kind: SamplingKind,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.generateOwned(request, journal, reservation, kind, events)
            .await
            .map(Into::into)
    }
    async fn generateOwned(
        &self,
        request: inference::ModelRequest<'_>,
        _journal: &dyn Journal,
        _reservation: &SamplingReservation,
        _kind: SamplingKind,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.generate(
            request.context,
            request.messages,
            request.tools,
            request.remainingTokens,
            events,
        )
        .await
    }

    /// Read-only preflight for context policies; never emits or dispatches generation.
    async fn measureContext(
        &self,
        _context: &SessionContext,
        _messages: &[Message],
        _tools: &[ToolSpec],
        _remainingTokens: u64,
    ) -> Result<ContextMeasurement> {
        Err(Fault::new(
            "model.contextUnsupported",
            "Driver does not implement context measurement",
        ))
    }

    async fn generate(
        &self,
        context: &SessionContext,
        messages: &[Message],
        tools: &[ToolSpec],
        remainingTokens: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}
#[async_trait]
pub trait ToolHost: Send + Sync {
    async fn loadSourceMemory(
        &self,
        _context: &SessionContext,
        _messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        Ok(None)
    }
    async fn sourceMemoryEvidence(
        &self,
        _context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        Ok(None)
    }

    async fn loadMemory(&self, _context: &SessionContext) -> Result<Option<MemoryContext>> {
        Ok(None)
    }
    fn describe(&self) -> Vec<ToolSpec>;
    /// The call that submits `workflow` as a Job under `id`. The host that
    /// owns Job submission answers; every host wrapping it passes the question on.
    fn workflowSubmission(&self, _id: &str, _workflow: &WorkflowRunInput) -> Result<ToolCall> {
        Err(Fault::new(
            "workflow.submissionRejected",
            "No tool host accepts workflow submissions",
        ))
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec>;
    fn describeFor(&self, _snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        self.describe()
    }
    fn validateFor(&self, _context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        self.validate(call)
    }
    async fn prepare(
        &self,
        _context: &SessionContext,
        _call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        Ok(None)
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if preview.is_some() {
            return Err(Fault::new(
                "tool.previewUnsupported",
                "Executor does not support prepared calls",
            ));
        }
        self.invoke(context, call, events).await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult>;
}
/// A tool batch already committed by the model, including the preview request
/// that suspended it. The worker's cancellation and pause control is always new.
pub struct ParkedToolTurn {
    pub snapshot: SessionSnapshot,
    pub calls: Vec<ToolCall>,
    pub waitingCall: String,
}

#[async_trait]
pub trait Journal: EventSink {
    /// Read the separately reserved selector sample under this journal's authority.
    async fn selectorSampling(
        &self,
        _parent: &SamplingReservation,
    ) -> Result<modelResults::selectors::SelectorSampling> {
        Err(Fault::new(
            "model.selectorReservation",
            "This journal reserves no selector samples",
        ))
    }
    /// An already accepted candidate turn must reuse its original reservation.
    async fn pendingSummaryProgram(&self) -> Result<Option<SummaryProgram>> {
        Ok(None)
    }
    async fn beginSummaryProgram(&self, _program: &SummaryProgram) -> Result<SummaryProgram> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal cannot preserve a summary program",
        ))
    }
    async fn stageSummaryStep(
        &self,
        _program: &SummaryProgram,
        _step: &SummaryStep,
    ) -> Result<SummaryProgram> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal cannot atomically stage summary sampling",
        ))
    }
    async fn commitSummaryStep(
        &self,
        _program: &SummaryProgram,
        _output: &ModelOutput,
    ) -> Result<SummaryProgram> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal cannot atomically confirm summary progress",
        ))
    }
    async fn pendingSampling(&self) -> Result<Option<SamplingReservation>> {
        Ok(None)
    }
    async fn toolCallIds(&self) -> Result<Vec<String>> {
        Ok(vec![])
    }
    fn inferenceAuthority(&self) -> Result<gateway::ledger::DispatchAuthority> {
        Err(Fault::new(
            "gateway.ownerUnsupported",
            "Journal has no inference authority",
        ))
    }
    async fn inferenceReservation(
        &self,
        _reservation: &SamplingReservation,
    ) -> Result<gateway::ledger::ExecutionReservation> {
        Err(Fault::new(
            "gateway.budgetUnsupported",
            "Journal has no inference reservation identity",
        ))
    }

    async fn budgetState(&self) -> Result<BudgetState> {
        Err(Fault::new(
            "budget.unsupported",
            "Journal has no durable execution budget",
        ))
    }
    async fn reserveSampling(
        &self,
        _kind: SamplingKind,
        _tokens: u64,
    ) -> Result<SamplingReservation> {
        Err(Fault::new(
            "budget.unsupported",
            "Journal cannot reserve sampling",
        ))
    }
    async fn reserveSelectedSampling(
        &self,
        kind: SamplingKind,
        tokens: u64,
        _selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        self.reserveSampling(kind, tokens).await
    }
    /// Confirm cost and (for main inference) publish its message in one transaction.
    async fn commitSampling(
        &self,
        _reservation: &SamplingReservation,
        _output: &ModelOutput,
    ) -> Result<()> {
        Err(Fault::new(
            "budget.unsupported",
            "Journal cannot confirm sampling",
        ))
    }
    async fn sourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        Ok(None)
    }
    async fn freezeSourceMemory(
        &self,
        _context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        Err(Fault::new(
            "memory.contextUnsupported",
            "Journal cannot freeze source context",
        ))
    }
    async fn freezeMemory(&self, _context: &MemoryContext) -> Result<MemoryContext> {
        Err(Fault::new(
            "memory.unsupported",
            "Journal does not support durable recall",
        ))
    }
    /// Consume this journal's own inputs only, after all tool results. The store
    /// must atomically commit delivery receipts with the conversation projection.
    async fn consumeInputs(&self, _woke: bool) -> Result<()> {
        Ok(())
    }

    /// A confirmed result must be reused before preparing or approving an effect again.
    fn requiresEffectReconciliation(&self, effect: &SideEffect) -> bool {
        *effect == SideEffect::Reconcile
    }
    async fn savedCall(&self, _call: &ToolCall) -> Result<Option<ToolResult>> {
        Ok(None)
    }
    async fn messages(&self) -> Result<Vec<Message>>;
    async fn appendMessage(&self, message: &Message) -> Result<()>;
    /// Atomically publish the projection and complete this Run. No final transition follows.
    async fn commitCompaction(&self, _checkpoint: &ContextCompaction) -> Result<()> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal does not support compaction",
        ))
    }
    async fn reuseCompaction(&self, _request: &CompactionReuse) -> Result<()> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal does not support checkpoint reuse",
        ))
    }
    async fn beginAutomaticCompaction(
        &self,
        _attempt: &AutomaticCompactionAttempt,
    ) -> Result<bool> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal does not support automatic compaction",
        ))
    }
    async fn failAutomaticCompaction(&self, _id: &str, _error: &Fault) -> Result<()> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal does not support automatic compaction",
        ))
    }
    async fn commitAutomaticCompaction(
        &self,
        _id: &str,
        _checkpoint: &ContextCompaction,
    ) -> Result<()> {
        Err(Fault::new(
            "compaction.unsupported",
            "Journal does not support automatic compaction",
        ))
    }
    async fn transition(&self, state: RunState, error: Option<&Fault>) -> Result<()>;
    /// Intent must be durable before returning None and dispatching the call.
    /// `attributes` are those of the call's pinned definition: the journal
    /// keeps what it needs of them with the call record, because a result can
    /// also be committed later by reconciliation or by the tool's own ledger.
    async fn beginCall(
        &self,
        call: &ToolCall,
        effect: &SideEffect,
        attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>>;
    async fn beginPreparedCall(
        &self,
        call: &ToolCall,
        effect: &SideEffect,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>> {
        if preview.is_some() {
            return Err(Fault::new(
                "tool.previewUnsupported",
                "Journal does not support prepared calls",
            ));
        }
        self.beginCall(call, effect, attributes).await
    }
    /// Save the completed effect before waiting for sibling calls.
    async fn recordCallResult(&self, result: &ToolResult) -> Result<()>;
    /// Persist a known rejection without claiming that the executor was dispatched.
    async fn recordRejection(
        &self,
        call: &ToolCall,
        result: &ToolResult,
        attributes: &ToolAttributes,
    ) -> Result<()>;
    /// Append the already saved result to the model transcript in call order.
    async fn finishCall(&self, result: &ToolResult) -> Result<()>;
    /// Whether the Session plans, so that tools with an effect are refused.
    async fn planning(&self) -> Result<bool> {
        Ok(false)
    }
    /// Waits for the decision on `call`. `hook` is the notice of the hook that
    /// asked for the approval, shown to the person who decides.
    /// The committed tool turn that reached a durable approval before shutdown.
    async fn parkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        Ok(None)
    }
    async fn approvalForTurn(
        &self,
        context: &SessionContext,
        _calls: &[ToolCall],
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
    ) -> Result<bool> {
        self.approval(call, preview, attributes, hook, &context.control.cancel)
            .await
    }
    async fn approval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool>;
    async fn checkpoint(&self, label: &str) -> Result<()>;
}

mod agent;
pub mod skills;
pub use agent::{AgentJournal, AgentState};
pub mod engine;
pub mod inputs;
pub mod limits;
pub mod toolAttributes;
pub use toolAttributes::ToolAttributeRules;
mod jobs;
pub use jobs::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, WorkspaceBusy, WorkspaceGate,
    WorkspaceHold, jobInteractionResult, jobPreview, preparedJob,
};
pub mod hooks;
mod toolBatch;
pub use engine::{Runtime, TOOL_SETTLEMENT};

pub mod prompts;
/// Render an unlabelled prompt, as consumed by legacy configuration callers.
pub fn renderPrompt(
    prompt: &PromptDefinition,
    values: &BTreeMap<String, String>,
) -> Result<PromptSnapshot> {
    prompts::render(prompt, None, values)
}

mod capabilities;
pub use capabilities::*;
mod resources;
pub use resources::{ResourcePermit, ResourceScheduler};

pub mod calendar;
pub mod credentials;
pub mod sessionCron;
pub mod workflow;
