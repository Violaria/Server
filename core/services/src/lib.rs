//! Server services shared by Armillarium and headless callers.
//! Owns execution and persistence; contains no HTTP listener or user interface.
pub use ArmillaryDrivers::ModelDriver;
use ArmillaryDrivers::{HttpTransport, ModelDrivers};
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{Control, Id, Runtime, SessionContext, ToolAttributeRules, ToolHost};
pub use ArmillaryServerPorts::{Fault, Principals::Caller, Result};
use ArmillaryStore::Store;
use ArmillaryTools::{Tools, WorkerConfig, Workers};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
mod Accounting;
pub use Accounting::AccountingService;
mod CapabilityTrials;
mod Gateway;
pub use Gateway::GatewayService;
use Workspace::Folders;
use Workspace::Shells;
use Workspace::Transfers;
use Workspace::Worktrees;
mod MobileChannel;
mod Workspace;
use Tool::Hooks;
pub use Workspace::WorkspaceService;
mod Tool;
use JobApi::ExecutionEntry;
pub use Tool::ToolService;
mod JobApi;
pub use JobApi::JobService;
use Knowledge::MemoryFederation;
use Knowledge::MemoryIndexMaintenance;
use Knowledge::Notes;
mod Knowledge;
pub use Knowledge::MemoryService;
mod Agents;
mod Approvals;
mod ServiceApi;
pub use AnonymousSessions::Attachment;
pub use Approvals::ApprovalService;
use Approvals::{ApprovalModes, PermissionRules};
pub use Configuration::ConfigurationService;
use Configuration::{CompactionPreferences, RecipeCatalog, SessionConfiguration};
pub use Principals::IdentityService;
pub use Session::SessionService;
use Session::{AnonymousSessions, Attention, TaskMemoService};
mod Api;
mod Attachments;
pub use Attention::AttentionBatch;
mod Background;
mod CandidateApi;
mod CapabilityJobs;
mod CapabilityRouting;
mod Configuration;
pub use CapabilityRouting::Capabilities;
mod Config;
mod Crons;
mod Inference;
mod Inputs;
pub mod Limits;
mod LocalPlugins;
mod Memory;
mod Principals;
mod Reflection;
mod RemoteRecovery;
mod RenderJobs;
mod Research;
mod ResearchTools;
mod RetrievalTools;
mod WakeTimers;
pub use ArmillaryDrivers::Research::Network::{
    Egress as ResearchEgress, EgressMode as ResearchEgressMode, Resolver as ResearchResolver,
};
mod Dialogue;
mod Skills;
pub use Crons::SessionCronConfig;
mod DeviceGrants;
mod DeviceJobs;
mod IdleCompaction;
mod Sandboxes;
pub use Folders::{DeviceChannel, DeviceStream};
pub use Sandboxes::{ReserveGuest, SandboxController, SandboxRecovery};
pub use Transfers::{BridgeSide, BridgeStream};
mod AnonymousCleanup;
mod Jobs;
mod SandboxAccess;
mod Session;
mod SessionCommands;
mod Supervision;
mod Triggers;
mod Voice;
pub use Voice::{VoiceInbound, VoiceOutbound};
mod WorkflowAgents;
mod Workflows;
pub use ArmillaryStore::{Subscription, Topic};
pub use Config::HostConfig;
pub use Config::WorktreesConfig;
pub use Jobs::{JobConfig, JobManager, PhoneReadoutGrant};
pub use Triggers::TriggerConfig;
pub use WakeTimers::Intervals;

pub struct HostExtensions {
    pub SandboxEnrollment: Option<ArmillaryServerPorts::Sandboxes::Enrollment>,
    pub SandboxRecovery: Vec<SandboxRecovery>,
    pub Executors: ArmillaryServerPorts::Orchestration::Executors,
    pub Background: ArmillaryServerPorts::Orchestration::BackgroundServices,
    pub SearchProviders: Vec<Arc<dyn ArmillaryServerPorts::Research::WebSearchProvider>>,
    pub ModelDrivers: Vec<Arc<dyn ModelDriver>>,
    pub CapabilityDrivers: Vec<Arc<dyn ArmillaryServerPorts::CapabilityDriver>>,
    pub WorkflowNodes: Vec<Arc<dyn ArmillaryServerPorts::Workflow::NodeExecutor>>,
    /// The derived memory index. Without one, the Host opens the embedded
    /// index under its data directory at first use.
    pub MemoryIndex: Option<Arc<dyn ArmillaryServerPorts::MemoryIndexContracts::MemoryIndexEngine>>,
}

impl HostExtensions {
    /// Execution policy is supplied by the application, before opening storage.
    pub fn New(Executors: ArmillaryServerPorts::Orchestration::Executors) -> Self {
        Self {
            SandboxEnrollment: None,
            SandboxRecovery: vec![],
            Executors,
            Background: Default::default(),
            SearchProviders: Vec::new(),
            ModelDrivers: Vec::new(),
            CapabilityDrivers: Vec::new(),
            WorkflowNodes: Vec::new(),
            MemoryIndex: None,
        }
    }
}

struct Resources {
    Config: Arc<HostConfig>,
    Store: Store,
    HostId: String,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
}

/// Shared services and the lifetime of the tasks started for this data directory.
pub struct ServerCore {
    SandboxBindings: Vec<SandboxRecovery>,
    SandboxEnrollment: Option<ArmillaryServerPorts::Sandboxes::Enrollment>,
    pub Identity: Arc<IdentityService>,
    pub Configuration: Arc<ConfigurationService>,
    pub Sessions: Arc<SessionService>,
    pub Approvals: ApprovalService,
    pub Gateway: Arc<GatewayService>,
    pub Accounting: Arc<AccountingService>,
    pub Workspace: WorkspaceService,
    pub Tooling: ToolService,
    pub Jobs: JobService,
    pub Memory: Arc<MemoryService>,
    pub Config: HostConfig,
    pub Store: Store,
    pub HostId: String,
    Runtime: Runtime,
    Executors: ArmillaryServerPorts::Orchestration::Executors,
    RecoveryWake: Arc<tokio::sync::Notify>,
    Voices: Voice::Voices,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
    _StopOnDrop: tokio_util::sync::DropGuard,
    Triggers: std::sync::OnceLock<Arc<Triggers::TriggerManager>>,
    _DataLock: std::fs::File,
}

/// Compatibility name for callers that open a local server.
pub use ServerCore as Host;

mod Startup;
pub use Startup::ReadHostId;
use Startup::ServiceLink;

fn MailText(Field: &serde_json::Value) -> &str {
    Field.as_str().unwrap_or_default()
}
