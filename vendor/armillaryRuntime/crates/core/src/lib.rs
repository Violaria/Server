//! Session-owned execution. No HTTP, database, vendor SDK or process-global context.
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub mod Agents;
pub mod AutomaticCompaction;
pub use ArmillaryKernel::{JobAdmissionPolicy, JobRegistration::ExecutionClass, SamplingBudget};
pub use SamplingBudget::{BudgetState, SamplingKind, SamplingReservation};
pub mod ChunkedCompaction;
pub mod Compaction;
pub mod Configuration;
pub mod DeferredTools;
pub mod Dialogue;
pub mod BackgroundSummarization;
pub mod TaskMemoCommands;
pub use BackgroundSummarization::{SummaryProgram, SummaryStep};
pub mod Context;
pub mod Gateway;
pub mod Inference;
pub mod InferenceOwnership;
pub use InferenceOwnership::{CallContext, InferenceContext, InferenceOwner, InferenceScope};
pub mod Memory;
pub mod MemoryArchiveAccess;
pub mod MemoryCapture;
pub mod MemoryChunks;
pub mod MemoryFederation;
pub mod MemoryGeneration;
pub mod MemoryIndexContracts;
pub mod MemoryQuery;
pub mod MemoryRetrieval;
pub mod MemoryAccessRules;
pub mod SourceContext;
pub use ArmillaryKernel::{BuildCommandPreview as commandPreview, BuildFilePreview as filePreview, Fault,
    HashBytes as digest, Result, StableJson, ValidatePreview as validatePreview};
pub mod ModelControls;
pub mod ModelResults;
pub mod Native;
pub mod NativeTools;
pub mod PermissionRules;
pub mod Principals;
mod ReadOnlyCommands;
mod ShellScript;
pub use ModelResults::ModelOutcome;
pub mod Research;
pub mod Schemas;

pub fn id() -> String {
    uuid::Uuid::new_v4().to_string()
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

pub use ArmillaryProtocol::ToolDefinition as ToolSpec;

/// The artifact owner of a Session.
pub fn sessionArtifacts(session: &str) -> ArmillaryProtocol::ArtifactOwner {
    ArmillaryProtocol::ArtifactOwner {
        kind: "session".into(),
        id: session.into(),
    }
}
/// The artifact owner of a client's model call.
pub fn callArtifacts(call: &str) -> ArmillaryProtocol::ArtifactOwner {
    ArmillaryProtocol::ArtifactOwner {
        kind: "call".into(),
        id: call.into(),
    }
}

#[async_trait]
pub trait ArtifactPublisher: Send + Sync {
    async fn publish(
        &self,
        owner: &ArmillaryProtocol::ArtifactOwner,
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
    pub modelTools: NativeTools::ModelToolMode,
    /// Host-owned choice, never accepted from client/model JSON.
    pub gatewaySelection: Option<Arc<Gateway::Selection::ModelSelection>>,
    /// Main-Run control values; auxiliary inference uses the Recipe defaults.
    pub modelControls: Option<ModelControls::ControlValues>,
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
        _initial: &Gateway::Operations::RemoteInitialResponse,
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
    async fn remoteFrame(&self, _frame: &Gateway::Operations::RemoteStreamFrame) -> Result<()> {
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
    fn executionAuthority(&self) -> Option<Gateway::Ledger::DispatchAuthority> {
        None
    }
    async fn emit(&self, kind: &str, payload: Value) -> Result<()>;
    /// Trusted adapter accounting; ordinary streamed JSON cannot invoke this port.
    async fn usage(&self, _usage: &ArmillaryProtocol::GatewayUsage) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
pub trait LanguageModel: Send + Sync {
    async fn selectOwned(
        &self,
        request: Inference::ModelRequest<'_>,
        _journal: &dyn Journal,
        _slot: &str,
    ) -> Result<SessionContext> {
        Ok(request.context.clone())
    }
    async fn measureOwned(
        &self,
        request: Inference::ModelRequest<'_>,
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
        request: Inference::ModelRequest<'_>,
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
        request: Inference::ModelRequest<'_>,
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
    ) -> Result<ModelResults::Selectors::SelectorSampling> {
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
    fn inferenceAuthority(&self) -> Result<Gateway::Ledger::DispatchAuthority> {
        Err(Fault::new(
            "gateway.ownerUnsupported",
            "Journal has no inference authority",
        ))
    }
    async fn inferenceReservation(
        &self,
        _reservation: &SamplingReservation,
    ) -> Result<Gateway::Ledger::ExecutionReservation> {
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
    /// Whether automatic mode judges a request for `call` before it is raised.
    async fn judges(
        &self,
        _call: &ToolCall,
        _preview: Option<&ToolPreview>,
        _hook: Option<&HookNotice>,
    ) -> Result<bool> {
        Ok(false)
    }
    /// The committed tool turn that reached a durable approval before shutdown.
    async fn parkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        Ok(None)
    }
    /// Waits for the decision on `call`.
    async fn approvalForTurn(
        &self,
        context: &SessionContext,
        _calls: &[ToolCall],
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        notes: ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.approval(
            call,
            preview,
            attributes,
            notes.hook,
            &context.control.cancel,
        )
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

mod Agent;
mod LastTurn;
pub mod Skills;
pub use Agent::{AgentJournal, AgentState};
pub mod Engine;
pub mod Inputs;
pub mod Limits;
pub mod ToolAttributePolicy;
pub use ToolAttributePolicy::ToolAttributeRules;
mod Jobs;
pub use Jobs::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, WorkspaceBusy, WorkspaceGate,
    WorkspaceHold, jobInteractionResult, jobPreview, preparedJob,
};
pub mod Hooks;
mod ToolBatch;
pub use Engine::{Runtime, TOOL_SETTLEMENT};

pub mod AutoMode;
pub mod Prompts;
pub use AutoMode::{ApprovalNotes, Judgment};
/// Render an unlabelled prompt, as consumed by legacy configuration callers.
pub fn renderPrompt(
    prompt: &PromptDefinition,
    values: &BTreeMap<String, String>,
) -> Result<PromptSnapshot> {
    Prompts::render(prompt, None, values)
}

mod Capabilities;
pub use Capabilities::*;
pub use ArmillaryKernel::{JobResource, JobResourceHold, ResourcePermit, ResourceScheduler};

pub mod Calendar;
pub mod Credentials;
pub mod SessionCron;
pub mod Workflow;
