//! Server services shared by Armillarium and headless callers.
//! Owns execution and persistence; contains no HTTP listener or user interface.
pub use ArmillaryDrivers::ModelDriver;
use ArmillaryDrivers::{HttpTransport, ModelDrivers};
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{Control, Id, Runtime, SessionContext, ToolAttributeRules, ToolHost};
pub use ArmillaryServerPorts::{Fault, Principals::Caller, Result};
use ArmillaryStore::Store;
use ArmillaryTools::{Tools, WorkerConfig, Workers, Workspace as WorkspaceDirectory};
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
mod Gateway;
pub use Gateway::GatewayService;
use Workspace::Folders;
use Workspace::Shells;
use Workspace::Transfers;
use Workspace::Worktrees;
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
mod WorkflowAgents;
mod Workflows;
pub use ArmillaryStore::{Subscription, Topic};
pub use Config::HostConfig;
pub use Config::WorktreesConfig;
pub use Jobs::{JobConfig, JobManager};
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
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
    _StopOnDrop: tokio_util::sync::DropGuard,
    Triggers: std::sync::OnceLock<Arc<Triggers::TriggerManager>>,
    _DataLock: std::fs::File,
}

/// Compatibility name for callers that open a local server.
pub use ServerCore as Host;

async fn TerminalExecutor(
    Config: &HostConfig,
    Tools: Arc<Tools>,
) -> Result<Option<ArmillaryTools::Pty::TerminalJobExecutor>> {
    let Some(Terminal) = Config.Jobs.as_ref().and_then(|Jobs| Jobs.Terminal.clone()) else {
        return Ok(None);
    };
    let Execution = Config.Execution.clone().ok_or_else(|| {
        Fault::New(
            "Pty.Config",
            "Terminal Jobs require execution configuration",
        )
    })?;
    let Root = Config.DataDir.join("terminals");
    Ok(Some(
        tokio::task::spawn_blocking(move || {
            ArmillaryTools::Pty::TerminalJobExecutor::New(Tools, Execution, &Terminal, Root)
        })
        .await
        .map_err(|Error| Fault::New("Pty.Config", Error.to_string()))??,
    ))
}

fn RegisterNoteDrivers(
    Additional: &mut Vec<Arc<dyn ArmillaryServerPorts::CapabilityDriver>>,
    Notes: &Arc<Notes::Notes>,
    Driver: &ModelDrivers,
) {
    Additional.push(Arc::new(ArmillaryDrivers::Capabilities::NoteDriver {
        Source: ArmillaryDrivers::Capabilities::Markdown,
        Folders: Notes.clone(),
    }));
    Additional.push(Arc::new(ArmillaryDrivers::Capabilities::NoteDriver {
        Source: ArmillaryDrivers::Capabilities::Notion {
            Transport: Driver.Transport.clone(),
        },
        Folders: Notes.clone(),
    }));
    Additional.push(Arc::new(ArmillaryDrivers::Capabilities::NoteDriver {
        Source: ArmillaryDrivers::Capabilities::GitLab {
            Transport: Driver.Transport.clone(),
        },
        Folders: Notes.clone(),
    }));
}

fn ConfigureTools(
    Config: &HostConfig,
    Store: &Store,
) -> Result<(Arc<Tools>, Arc<ArmillaryTools::Mcp::Mcp>)> {
    let Workspaces = Config
        .Workspaces
        .iter()
        .map(|(Id, Path)| Ok((Id.clone(), WorkspaceDirectory::Open(Path)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let Mcp = Arc::new(ArmillaryTools::Mcp::Mcp::New(
        Config.McpServers.clone(),
        Config.Secrets.clone(),
    )?);
    let (WorkerConfigs, PluginGrants) = LocalPlugins::Contributions(Config)?;
    let Tools = Arc::new(
        Tools::New(
            Workspaces,
            Workers::New(WorkerConfigs, Config.WorkerSandbox())?
                .WithPluginGrants(PluginGrants)?
                .WithArtifacts(Arc::new(Store.clone())),
            Config.ReadDescription.clone(),
        )?
        .WithFileTools(
            Config
                .ToolDescriptions
                .iter()
                .filter(|(Name, _)| {
                    !(Skills::Owns(Name)
                        || ResearchTools::Owns(Name)
                        || Memory::Owns(Name)
                        || RetrievalTools::Owns(Name)
                        || Agents::Owns(Name))
                })
                .map(|(Key, Value)| (Key.clone(), Value.clone()))
                .collect(),
        )?
        .WithExecution(Config.Execution.clone())?
        .WithMcp(Mcp.clone())?,
    );
    Ok((Tools, Mcp))
}

struct ModelResources {
    Credentials: Arc<ArmillaryStore::CredentialVault>,
    Driver: Arc<ModelDrivers>,
}
async fn OpenModels(
    Config: &HostConfig,
    ModelDrivers: Vec<Arc<dyn ModelDriver>>,
    Store: &Store,
) -> Result<ModelResources> {
    let Credentials =
        ArmillaryStore::CredentialVault::Open(&Config.DataDir.join("credentials")).await?;
    let Transport =
        Arc::new(HttpTransport::New(Config.Secrets.clone())?.WithCredentials(Credentials.clone()));
    let Responses = Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Store.clone()))
            .WithCachedContents(Arc::new(Store.clone())),
    );
    let mut Models = ArmillaryDrivers::Native::BuiltIn(&Transport, &Responses);
    Models.extend(ModelDrivers);
    let Driver = Arc::new(ModelDrivers::New(Transport, Models)?);
    Ok(ModelResources {
        Credentials,
        Driver,
    })
}

struct SessionTools {
    Tools: Arc<Agents::AgentTools>,
    History: Arc<std::sync::OnceLock<std::sync::Weak<MemoryService>>>,
}
fn AssembleSessionTools(
    Config: &HostConfig,
    Store: &Store,
    CapabilityTools: Arc<CapabilityRouting::CapabilityTools>,
    Jobs: Option<Arc<JobManager>>,
) -> Result<SessionTools> {
    let Tools = CapabilityTools;
    let Tools = Arc::new(Jobs::JobTools { Inner: Tools, Jobs });
    let Tools = Arc::new(Crons::CronTools {
        Inner: Tools,
        Store: Store.clone(),
        Config: Config.SessionCron.clone(),
    });
    let Tools = Arc::new(Skills::SkillTools::New(Tools, &Config.ToolDescriptions)?);
    let Tools = Arc::new(RetrievalTools::RetrievalTools::New(
        Tools,
        &Config.ToolDescriptions,
    )?);
    let History = Tools.Host.clone();
    let Tools = Arc::new(Memory::MemoryTools::New(
        Tools,
        Config.ToolDescriptions.clone(),
    )?);
    let Tools = Arc::new(Agents::AgentTools::New(
        Tools,
        Config.ToolDescriptions.clone(),
    )?);
    Ok(SessionTools { Tools, History })
}

impl ServerCore {
    /// Opens the one Host of a data directory with the caller's extensions.
    pub async fn Open(Config: HostConfig, Extensions: HostExtensions) -> Result<Arc<Self>> {
        let HostExtensions {
            SandboxEnrollment,
            SandboxRecovery,
            Executors,
            mut Background,
            SearchProviders,
            ModelDrivers,
            CapabilityDrivers: mut Additional,
            WorkflowNodes: mut Nodes,
            MemoryIndex: ProvidedMemoryIndex,
        } = Extensions;
        Config.Validate()?;
        let Research = Arc::new(Research::Research::New(&Config, SearchProviders)?);
        tokio::fs::create_dir_all(&Config.DataDir)
            .await
            .map_err(|Error| Fault::New("Storage.Directory", Error.to_string()))?;
        let DataLock = LockDataDirectory(&Config.DataDir)?;
        let Store = Store::Open(&Config.DataDir)
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Store"))?;
        if Config.SessionCron.is_some() {
            Executors.Schedule.SessionCrons(
                &mut Background,
                WakeTimers::Period(Config.Intervals.SessionCronMs),
                Arc::new(Crons::SessionCrons(Store.clone())),
            )?;
        }
        let HostId = PersistentId(&Config.DataDir).await?;
        let ModelResources {
            Credentials,
            Driver,
        } = OpenModels(&Config, ModelDrivers, &Store).await?;
        let Notes = Notes::Notes::New(&Config.DataDir);
        RegisterNoteDrivers(&mut Additional, &Notes, &Driver);
        let (Capabilities, Comfy) = CapabilityRouting::Assemble(&Driver, &Store, Additional)?;
        let (Tools, Mcp) = ConfigureTools(&Config, &Store)?;
        let Hooks = Arc::new(Hooks::Hooks::Open(&Config, Tools.clone(), Store.clone()).await?);
        let Identity = Arc::new(IdentityService::New(
            Store.clone(),
            Tools.Workspaces.keys().cloned(),
            SandboxEnrollment
                .as_ref()
                .map(|Policy| SandboxAccess::SandboxAccess::New(&HostId, Policy)),
        ));
        let Folders = Folders::Devices::New(Store.clone(), Identity.clone());
        Tools.UseDevices(Arc::new(Folders.clone()));
        let Worktrees = Worktrees::Worktrees::Open(&Config, Tools.clone())?;
        let CapabilityTools = Arc::new(CapabilityRouting::CapabilityTools {
            Inner: Arc::new(ResearchTools::ResearchTools::New(
                Tools.clone(),
                Research.clone(),
                Store.clone(),
            )?),
            Capabilities: Capabilities.clone(),
            Description: Config.CapabilityDescription.clone(),
        });
        let Accounting = Arc::new(AccountingService::New(Arc::new(Store.clone())));
        let Inference =
            Inference::GovernedModel::New(Store.clone(), Driver.clone(), Accounting.clone());
        let WorkflowHost = WorkflowAgents::SourceHost::default();
        Nodes.extend(WorkflowAgents::Nodes(
            Store.clone(),
            Driver.clone(),
            Inference.clone(),
            CapabilityTools.clone(),
            Hooks.clone(),
            WorkflowHost.clone(),
            Workflows::SandboxWorkers(&Tools.Workers),
        ));
        let Workflows = Workflows::Workflows::New(
            Store.clone(),
            Capabilities.clone(),
            WorkflowHost,
            Executors.Workflows.clone(),
            Nodes,
        )?;
        let Jobs = Jobs::Assemble(
            &Config,
            &Tools,
            &Store,
            &Capabilities,
            &Workflows,
            &Folders,
            &Comfy,
        )
        .await?;
        let SessionTools { Tools, History } =
            AssembleSessionTools(&Config, &Store, CapabilityTools, Jobs)?;
        let Runtime = Runtime {
            Model: Inference.clone(),
            Tools: Tools.clone(),
            Hooks: Hooks::ScopedHooks::Runs(Hooks.clone()),
        };
        let Shutdown = CancellationToken::new();
        let Configuration = Arc::new(ConfigurationService::New(
            Store.clone(),
            Identity.clone(),
            HostId.clone(),
            Config.DataDir.clone(),
            Configuration::Sources {
                Driver: Driver.clone(),
                Research: Research.clone(),
                Capabilities: Capabilities.clone(),
                Workflows: Workflows.clone(),
                Hooks: Hooks.clone(),
                Tools: Tools.clone(),
            },
        ));
        let Sessions = Arc::new(SessionService::New(
            Store.clone(),
            Identity.clone(),
            Configuration.clone(),
            Shutdown.clone(),
        ));
        let Approvals = ApprovalService::New(Store.clone(), Identity.clone(), Tools.Jobs.clone());
        let Resources = Resources {
            Store: Store.clone(),
            Config: Arc::new(Config.clone()),
            HostId: HostId.clone(),
            Tasks: TaskTracker::new(),
            Shutdown: Shutdown.clone(),
        };
        let Gateway = Arc::new(GatewayService::New(
            &Resources,
            Configuration.clone(),
            Accounting.clone(),
            Driver.clone(),
            Inference,
            Capabilities.clone(),
            Credentials,
        ));
        let Workspace = WorkspaceService::New(
            &Resources,
            Identity.clone(),
            Configuration.clone(),
            Sessions.clone(),
            Folders,
            Worktrees,
        );
        let Memory = MemoryService::New(
            &Resources,
            Identity.clone(),
            Configuration.clone(),
            Capabilities.clone(),
            Driver,
            Notes,
            ProvidedMemoryIndex,
        );
        Memory
            .RegisterMaintenance(Executors.Schedule.as_ref(), &mut Background)
            .await?;
        let JobApi = JobService::New(
            &Resources,
            Identity.clone(),
            Configuration.clone(),
            Sessions.clone(),
            Tools.Jobs.clone(),
            Workflows.clone(),
        );
        let Tooling = ToolService::New(
            Store.clone(),
            Identity.clone(),
            Research,
            Hooks,
            Tools.clone(),
            Capabilities,
            Mcp,
        );
        let _ = History.set(Arc::downgrade(&Memory));
        let Host = Arc::new(Self {
            SandboxBindings: SandboxRecovery.clone(),
            SandboxEnrollment,
            Identity,
            Configuration,
            Sessions,
            Approvals,
            Gateway,
            Accounting,
            Workspace,
            Tooling,
            Jobs: JobApi,
            Memory,
            Config,
            Store,
            HostId,
            Runtime,
            Executors,
            RecoveryWake: Arc::default(),
            Tasks: Resources.Tasks,
            _StopOnDrop: Shutdown.clone().drop_guard(),
            Shutdown,
            Triggers: Default::default(),
            _DataLock: DataLock,
        });
        let _ = Tools.Host.set(Arc::downgrade(&Host));
        let _ = Workflows.Host.set(Arc::downgrade(&Host));
        Host.RecoverServices(SandboxRecovery).await?;
        Host.StartBackgroundWork(Background);
        Sandboxes::Watch(&Host);
        Ok(Host)
    }
    async fn RecoverServices(
        self: &Arc<Self>,
        SandboxRecovery: Vec<SandboxRecovery>,
    ) -> Result<()> {
        self.Store
            .Recover()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Recovery"))?;
        Sandboxes::Recover(self, SandboxRecovery)
            .await
            .map_err(|Error| Error.Param("StartupPhase", "SandboxRecovery"))?;
        self.Workspace
            .RecoverWorktrees()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Worktrees"))?;
        if let Some(Jobs) = self.Jobs.Manager() {
            Jobs.RecoverBindings().await?;
        }
        self.StartAnonymousSessions()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "AnonymousSessions"))?;
        Ok(())
    }
    /// Starts the wakeups and dispatch loops of an opened and recovered Host.
    fn StartBackgroundWork(
        self: &Arc<Self>,
        Services: ArmillaryServerPorts::Orchestration::BackgroundServices,
    ) {
        if let Some(Jobs) = self.Jobs.Manager() {
            Jobs.StartWakeups(WakeTimers::Period(self.Config.Intervals.WorkflowWakeMs));
        }
        self.StartAgentDispatch();
        self.StartRemoteRecovery();
        self.Gateway.StartRemoteCleanup();
        self.StartInputDispatch();
        Background::Start(Services, &self.Tasks, &self.Shutdown);
        self.Memory.StartMemoryQueries();
        self.Memory.StartNotes();
        self.Memory.StartPages();
        self.Memory.StartRepos();
        self.Gateway.StartProbes();
        self.Memory.StartContributionExpiry();
        self.Gateway.ResumeModelCalls();
    }
}

/// Takes the exclusive lock that makes this process the one Host of a data directory.
fn LockDataDirectory(DataDir: &Path) -> Result<std::fs::File> {
    let DataLock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(DataDir.join("service.lock"))
        .map_err(|Error| Fault::New("Storage.Lock", Error.to_string()))?;
    DataLock
        .try_lock()
        .map_err(|_| Fault::New("Server.DataInUse", "Another Host owns this data directory"))?;
    Ok(DataLock)
}

/// The identity is published by rename: `host-id` either is absent or holds a
/// complete, synced value, whenever the process stops.
async fn PersistentId(Data: &Path) -> Result<String> {
    let Failure = |Error: std::io::Error| Fault::New("Storage.Identity", Error.to_string());
    let Path = Data.join("host-id");
    if !tokio::fs::try_exists(&Path).await.map_err(Failure)? {
        use tokio::io::AsyncWriteExt;
        let Pending = Data.join("host-id.pending");
        let mut Options = tokio::fs::OpenOptions::new();
        Options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        Options.mode(0o600);
        let mut File = Options.open(&Pending).await.map_err(Failure)?;
        File.write_all(Id().as_bytes()).await.map_err(Failure)?;
        File.sync_all().await.map_err(Failure)?;
        drop(File);
        tokio::fs::rename(&Pending, &Path).await.map_err(Failure)?;
        tokio::fs::File::open(Data)
            .await
            .map_err(Failure)?
            .sync_all()
            .await
            .map_err(Failure)?;
    }
    ReadHostId(Data).await
}

/// Read an already provisioned identity without opening or initializing a Host.
pub async fn ReadHostId(Data: &Path) -> Result<String> {
    let Value = tokio::fs::read_to_string(Data.join("host-id"))
        .await
        .map_err(|_| Fault::New("Storage.Identity", "Persistent Host identity unavailable"))?;
    uuid::Uuid::parse_str(Value.trim())
        .map_err(|_| Fault::New("Storage.Identity", "Invalid persistent Host identity"))?;
    Ok(Value.trim().into())
}

#[cfg(test)]
mod IdentityTests {
    use super::PersistentId;

    #[tokio::test]
    async fn AnInterruptedFirstWriteLeavesNoIdentityAndTheNextStartPublishesOne() {
        let Dir = tempfile::tempdir().unwrap();
        // A stop between create and rename leaves only the unpublished file.
        std::fs::write(Dir.path().join("host-id.pending"), "").unwrap();
        let First = PersistentId(Dir.path()).await.unwrap();
        assert!(!Dir.path().join("host-id.pending").exists());
        assert_eq!(
            std::fs::read_to_string(Dir.path().join("host-id")).unwrap(),
            First
        );
        assert_eq!(PersistentId(Dir.path()).await.unwrap(), First);
    }

    #[tokio::test]
    async fn APublishedIdentityIsNeverReplaced() {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("host-id"), "not-an-identity").unwrap();
        let Error = PersistentId(Dir.path()).await.unwrap_err();
        assert_eq!(Error.Code, "Storage.Identity");
        assert_eq!(
            std::fs::read_to_string(Dir.path().join("host-id")).unwrap(),
            "not-an-identity"
        );
    }
}
