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
pub mod CachedContents;
pub mod JobAdmissionPolicy;
pub mod JobRegistration;
pub mod SamplingBudget;
pub mod Sandboxes;
pub mod ScreenImage;
pub use JobRegistration::ExecutionClass;
pub use SamplingBudget::{BudgetState, SamplingKind, SamplingReservation};
pub mod BackgroundSummarization;
pub mod ChunkedCompaction;
pub mod Compaction;
pub mod Configuration;
pub use ArmillaryKernel::Patch;
pub use ArmillaryKernel::ProjectFiles;
pub use ArmillaryKernel::Screen;
pub use ArmillaryKernel::SkillFiles;
pub mod DeferredTools;
pub mod Dialogue;
pub mod Layers;
pub mod TaskMemoCommands;
pub use BackgroundSummarization::{SummaryProgram, SummaryStep};
pub mod Context;
pub mod Gateway;
pub mod Inference;
pub mod InferenceOwnership;
pub use InferenceOwnership::{CallContext, InferenceContext, InferenceOwner, InferenceScope};
pub mod Memory;
pub mod MemoryAccessRules;
pub mod MemoryArchiveAccess;
pub mod MemoryCapture;
pub mod MemoryChunks;
pub mod MemoryFederation;
pub mod MemoryGeneration;
pub mod MemoryIndexContracts;
pub mod MemoryQuery;
pub mod MemoryRetrieval;
pub mod SourceContext;
pub use ArmillaryKernel::ToolDispatch::ValidateResult;
pub use ArmillaryKernel::{
    BuildCommandPreview as CommandPreview, BuildFilePreview as FilePreview,
    BuildMailPreview as MailPreview, Fault, HashBytes as Digest, Result, StableJson,
    ValidatePreview,
};
pub mod ModelControls;
pub mod ModelResults;
pub mod Native;
pub mod NativeTools;
pub mod PermissionRules;
pub mod Principals;
mod ReadOnlyCommands;
mod ShellScript;
pub use ModelResults::ModelOutcome;
pub mod Realtime;
pub mod Research;
pub mod Schemas;

/// The type definitions of the bundled protocol, parsed once for the process.
pub fn ProtocolDefinitions() -> &'static Value {
    static Document: std::sync::LazyLock<Value> = std::sync::LazyLock::new(|| {
        serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Bundled protocol")
    });
    &Document["$defs"]
}
pub fn Id() -> String {
    uuid::Uuid::new_v4().to_string()
}
/// Whether a model Recipe profile yields one assistant message: the agent
/// profile, and the one that also declares provider tools.
pub fn SingleMessageProfile(Profile: &str) -> bool {
    matches!(Profile, "Agent" | "NativeTools")
}
pub fn TextMessage(Role: &str, Text: impl Into<String>) -> Message {
    Message {
        Native: None,
        Skill: None,
        Source: None,
        Id: Id(),
        Role: Role.into(),
        Blocks: vec![ContentBlock {
            Kind: "Text".into(),
            Text: Some(Text.into()),
            ToolCall: None,
            ToolResult: None,
            Artifact: None,
            NativeTool: None,
        }],
    }
}

pub use ArmillaryProtocol::ToolDefinition as ToolSpec;

/// The artifact owner of a Session.
pub fn SessionArtifacts(Session: &str) -> ArmillaryProtocol::ArtifactOwner {
    ArmillaryProtocol::ArtifactOwner {
        Kind: "Session".into(),
        Id: Session.into(),
    }
}
/// The artifact owner of a client's model call.
pub fn CallArtifacts(Call: &str) -> ArmillaryProtocol::ArtifactOwner {
    ArmillaryProtocol::ArtifactOwner {
        Kind: "Call".into(),
        Id: Call.into(),
    }
}

#[async_trait]
pub trait ArtifactPublisher: Send + Sync {
    async fn Publish(
        &self,
        Owner: &ArmillaryProtocol::ArtifactOwner,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef>;
}

/// Session-scoped access to immutable artifacts used by capability adapters.
#[async_trait]
pub trait SessionMediaPort: Send + Sync {
    async fn Describe(&self, Session: &str, Id: &str) -> Result<ArtifactRef>;
    async fn Read(&self, Session: &str, Id: &str, Limit: usize) -> Result<(ArtifactRef, Vec<u8>)>;
    async fn PublishMedia(
        &self,
        Session: &str,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef>;
}

#[derive(Default)]
pub struct Control {
    pub ScreenImage: ScreenImage::Inbox,
    pub Steps: RunSteps::Steps,
    pub Cancel: CancellationToken,
    Paused: AtomicBool,
    pub Stopping: AtomicBool,
    /// The last context reading of this run. Sampling takes it, so it never outlives a turn.
    Reading: std::sync::Mutex<Option<Context::Reading>>,
    Wake: Notify,
}
impl Control {
    /// Cancellation propagates down the workflow, never to a parent or a sibling.
    pub fn Child(&self) -> Self {
        Self {
            Cancel: self.Cancel.child_token(),
            ..Self::default()
        }
    }
    pub fn Reading(&self) -> Result<std::sync::MutexGuard<'_, Option<Context::Reading>>> {
        self.Reading
            .lock()
            .map_err(|_| Fault::New("Model.ContextReading", "Context reading is unavailable"))
    }
    pub fn Pause(&self) {
        self.ScreenImage.Clear();
        self.Paused.store(true, Ordering::SeqCst);
        self.Wake.notify_waiters();
    }
    pub fn Resume(&self) {
        self.Paused.store(false, Ordering::SeqCst);
        self.Wake.notify_waiters();
    }
    pub fn IsPaused(&self) -> bool {
        self.Paused.load(Ordering::SeqCst)
    }
    pub fn Interrupt(&self) {
        self.ScreenImage.Clear();
        self.Stopping.store(true, Ordering::SeqCst);
        self.Cancel.cancel();
    }
    pub async fn SafePoint(&self, Journal: &dyn CheckpointJournal) -> Result<()> {
        loop {
            let Notified = self.Wake.notified();
            if self.Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            if !self.IsPaused() {
                return Ok(());
            }
            Journal.Checkpoint("Paused").await?;
            tokio::select! { _ = Notified => {}, _ = self.Cancel.cancelled() => return Err(Fault::Cancelled()) }
        }
    }
}

#[derive(Clone)]
pub struct SessionContext {
    /// Internal purpose restriction; auxiliary inference cannot invoke provider tools.
    pub ModelTools: NativeTools::ModelToolMode,
    /// Host-owned choice, never accepted from client/model JSON.
    pub GatewaySelection: Option<Arc<Gateway::Selection::ModelSelection>>,
    /// Main-Run control values; auxiliary inference uses the Recipe defaults.
    pub ModelControls: Option<ModelControls::ControlValues>,
    pub SessionId: String,
    pub RunId: String,
    pub WorkspaceId: String,
    /// The Session's worktree, whose directory tools use instead of the workspace's.
    pub WorktreeId: Option<String>,
    pub Snapshot: SessionSnapshot,
    pub Control: Arc<Control>,
}

#[derive(Debug)]
pub struct ModelOutput {
    pub Message: Message,
    pub OutputTokens: u64,
}

#[async_trait]
pub trait EventSink: Send + Sync {
    /// The ledger identity for this dispatch. Adapters may use it for remote idempotency.
    fn AttemptId(&self) -> Option<&str> {
        None
    }
    fn JournalsOperations(&self) -> bool {
        false
    }
    async fn RemoteInitial(
        &self,
        _Initial: &Gateway::Operations::RemoteInitialResponse,
    ) -> Result<()> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "This inference path has no initial response journal",
        ))
    }
    async fn RemoteInitialResponse(
        &self,
        _Operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn SupportsRemoteStream(&self) -> bool {
        false
    }
    async fn RemoteFrame(&self, _Frame: &Gateway::Operations::RemoteStreamFrame) -> Result<()> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "This inference path has no native frame journal",
        ))
    }
    async fn RemoteFrames(
        &self,
        _Operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "This inference path cannot replay native frames",
        ))
    }

    /// Trusted adapter receipt, committed before polling a remote operation.
    /// Ordinary event JSON cannot establish ownership of a provider request.
    async fn RemoteOperation(&self, _Operation: &ModelOperationResult) -> Result<()> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "This inference path has no durable remote-operation journal",
        ))
    }
    /// Internal journal identity for inference tools; never obtained from event JSON.
    fn ExecutionAuthority(&self) -> Option<Gateway::Ledger::DispatchAuthority> {
        None
    }
    async fn Emit(&self, Kind: &str, Payload: Value) -> Result<()>;
    /// Trusted adapter accounting; ordinary streamed JSON cannot invoke this port.
    async fn Usage(&self, _Usage: &ArmillaryProtocol::GatewayUsage) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
pub trait LanguageModel: Send + Sync {
    async fn SelectOwned(
        &self,
        Request: Inference::ModelRequest<'_>,
        _Journal: &dyn InferenceJournal,
        _Slot: &str,
    ) -> Result<SessionContext> {
        Ok(Request.Context.clone())
    }
    async fn MeasureOwned(
        &self,
        Request: Inference::ModelRequest<'_>,
        _Journal: &dyn InferenceJournal,
    ) -> Result<ContextMeasurement> {
        self.MeasureContext(
            Request.Context,
            Request.Messages,
            Request.Tools,
            Request.RemainingTokens,
        )
        .await
    }
    async fn GenerateResultOwned(
        &self,
        Request: Inference::ModelRequest<'_>,
        Journal: &dyn InferenceJournal,
        Reservation: &SamplingReservation,
        Kind: SamplingKind,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.GenerateOwned(Request, Journal, Reservation, Kind, Events)
            .await
            .map(Into::into)
    }
    async fn GenerateOwned(
        &self,
        Request: Inference::ModelRequest<'_>,
        _Journal: &dyn InferenceJournal,
        _Reservation: &SamplingReservation,
        _Kind: SamplingKind,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.Generate(
            Request.Context,
            Request.Messages,
            Request.Tools,
            Request.RemainingTokens,
            Events,
        )
        .await
    }

    /// Read-only preflight for context policies; never emits or dispatches generation.
    async fn MeasureContext(
        &self,
        _Context: &SessionContext,
        _Messages: &[Message],
        _Tools: &[ToolSpec],
        _RemainingTokens: u64,
    ) -> Result<ContextMeasurement> {
        Err(Fault::New(
            "Model.ContextUnsupported",
            "Driver does not implement context measurement",
        ))
    }

    async fn Generate(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        Tools: &[ToolSpec],
        RemainingTokens: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}
#[async_trait]
pub trait ToolHost: Send + Sync {
    /// Host notices for the next main model request. Never append them to user history.
    async fn TurnNotices(
        &self,
        _Context: &SessionContext,
        _Turn: u64,
        _Replay: bool,
    ) -> Result<Vec<Message>> {
        Ok(Vec::new())
    }

    async fn LoadSourceMemory(
        &self,
        _Context: &SessionContext,
        _Messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        Ok(None)
    }
    async fn SourceMemoryEvidence(
        &self,
        _Context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        Ok(None)
    }

    fn Describe(&self) -> Vec<ToolSpec>;
    /// The call that submits `workflow` as a Job under `id`. The host that
    /// owns Job submission answers; every host wrapping it passes the question on.
    fn WorkflowSubmission(&self, _Id: &str, _Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        Err(Fault::New(
            "Workflow.SubmissionRejected",
            "No tool host accepts workflow submissions",
        ))
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec>;
    fn DescribeFor(&self, _Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        self.Describe()
    }
    fn ValidateFor(&self, _Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        self.Validate(Call)
    }
    async fn Prepare(
        &self,
        _Context: &SessionContext,
        _Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        Ok(None)
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if Preview.is_some() {
            return Err(Fault::New(
                "Tool.PreviewUnsupported",
                "Executor does not support prepared calls",
            ));
        }
        self.Invoke(Context, Call, Events).await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult>;
}
/// A tool batch already committed by the model, including the preview request
/// that suspended it. The worker's cancellation and pause control is always new.
pub struct ParkedToolTurn {
    pub Snapshot: SessionSnapshot,
    pub Calls: Vec<ToolCall>,
    pub WaitingCall: String,
}

/// An earlier Run of the Session that froze a source selection: its frame
/// stays before its first message in every later request.
#[derive(Clone, Debug)]
pub struct EarlierRun {
    pub RunId: String,
    /// The Run's first message.
    pub Start: String,
    pub Snapshot: SessionSnapshot,
}

/// Where the current Run begins in the conversation a journal returns. The
/// frames of a Run go before its first message, so the conversation before
/// them is the same in every request of the Session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunStart {
    /// The whole conversation belongs to the current Run.
    Conversation,
    /// The current Run begins with this message.
    Message(String),
    /// The current Run has no message yet.
    End,
}

mod Journals;
pub use Journals::*;

mod Agent;
pub mod Skills;
pub use Agent::{AgentJournal, AgentState};
pub mod Inputs;
pub mod Limits;
pub mod Orchestration;
pub mod RunPolicy;
pub mod RunSteps;
mod Services;
pub mod ToolAttributePolicy;
pub mod ToolImages;
pub use ToolAttributePolicy::ToolAttributeRules;
mod Jobs;
pub use Jobs::{
    JobContext, JobExecutor, JobExecutorSpec, JobInteractionResult, JobOutput, JobPreview,
    PreparedJob, WorkspaceBusy, WorkspaceGate, WorkspaceHold,
};
pub mod Hooks;
mod ToolBatch;
pub use RunPolicy::ToolSettlement;
pub use Services::Runtime;

pub mod AutoMode;
pub mod Prompts;
pub use AutoMode::{ApprovalNotes, Judgment};
/// Render an unlabelled prompt, as consumed by legacy configuration callers.
pub fn RenderPrompt(
    Prompt: &PromptDefinition,
    Values: &BTreeMap<String, String>,
) -> Result<PromptSnapshot> {
    Prompts::Render(Prompt, None, Values)
}

mod Capabilities;
pub use ArmillaryKernel::{
    GatewayAdmission, JobResource, JobResourceHold, RateCharge, ResourcePermit, ResourceScheduler,
};
pub use Capabilities::*;

pub mod Calendar;
pub mod Clock;
pub mod Credentials;
pub mod SessionCron;
pub mod TriggerPolicy;
pub mod Workflow;

/// A single use of a live mobile connection. Dropping the receiver cancels
/// the request. Answers cannot cross connections.
pub struct MobileCall {
    pub Request: ArmillaryProtocol::Mobile::Request,
    pub Reply: tokio::sync::oneshot::Sender<ArmillaryProtocol::Mobile::Answer>,
}

/// Only for advisory, in-memory state. Persistent mutations remain transactional.
#[track_caller]
pub fn RecoverLock<T>(Lock: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    let Site = std::panic::Location::caller();
    Lock.lock().unwrap_or_else(|Poisoned| {
        eprintln!("Recovering poisoned worker lock at {Site}");
        Poisoned.into_inner()
    })
}
