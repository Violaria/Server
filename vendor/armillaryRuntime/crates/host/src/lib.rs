//! Shared application host for embedded clients and long-lived services.
//! Owns execution and persistence; contains no HTTP listener or user interface.
use ArmillaryCore::{Control, Id, Runtime, SessionContext, ToolAttributeRules, ToolHost};
pub use ArmillaryCore::{Fault, Principals::Caller, Result};
pub use ArmillaryDrivers::ModelDriver;
use ArmillaryDrivers::{HttpTransport, ModelDrivers};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use ArmillaryTools::{HookPrograms, Tools, WorkerConfig, Workers, Workspace};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

mod Agents;
mod AnonymousSessions;
pub use AnonymousSessions::Attachment;
mod Api;
mod Attachments;
mod Attention;
pub use Attention::AttentionBatch;
mod CachedContents;
mod CandidateApi;
mod CapabilityJobs;
mod CapabilityRouting;
mod Configuration;
mod GatewayManagement;
pub use CapabilityRouting::Capabilities;
mod Config;
mod Crons;
mod Hooks;
mod Inference;
mod Inputs;
mod LanguageObservation;
pub mod Limits;
mod LocalPlugins;
mod Locks;
mod Memory;
mod MemoryApi;
mod MemoryCapture;
mod MemoryEmbedding;
mod MemoryFederation;
mod MemoryIndexMaintenance;
mod MemoryMaintenance;
mod MemoryOperations;
mod MemoryQuery;
mod ModelCalls;
mod Notes;
mod Pages;
mod Principals;
mod Probes;
mod RecipeCatalog;
mod RemoteCleanup;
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
mod SourceContext;
mod TaskMemoService;
pub use Crons::SessionCronConfig;
mod ApprovalModes;
mod CompactionPreferences;
mod ExecutionEntry;
mod ExecutionNode;
mod Folders;
pub use Folders::ComputerStream;
mod Jobs;
mod PermissionRules;
mod RemoteJobs;
mod Session;
mod SessionConfiguration;
mod Stage;
mod Supervision;
mod Triggers;
mod WorkflowAgents;
mod Workflows;
mod Worktrees;
pub use ArmillaryStore::{Subscription, Topic};
pub use Config::HostConfig;
pub use Config::WorktreesConfig;
pub use ExecutionNode::ExecutionNodeConfig;
pub use Jobs::{JobConfig, JobManager};
pub use RemoteJobs::ExecutionTargetConfig;
pub use Triggers::TriggerConfig;
pub use WakeTimers::Intervals;

#[derive(Default)]
pub struct HostExtensions {
    pub SearchProviders: Vec<Arc<dyn ArmillaryCore::Research::WebSearchProvider>>,
    pub ModelDrivers: Vec<Arc<dyn ModelDriver>>,
    pub CapabilityDrivers: Vec<Arc<dyn ArmillaryCore::CapabilityDriver>>,
    pub WorkflowNodes: Vec<Arc<dyn ArmillaryCore::Workflow::NodeExecutor>>,
    pub MemoryStores: Vec<Arc<dyn ArmillaryCore::Memory::MemoryStore>>,
    pub MemoryRetrievers: Vec<Arc<dyn ArmillaryCore::Memory::MemoryRetriever>>,
    /// The derived memory index. Without one, the Host opens the embedded
    /// index under its data directory at first use.
    pub MemoryIndex: Option<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
}

pub struct Host {
    pub Config: HostConfig,
    Research: Arc<Research::Research>,
    // Infrastructure access is for adapters and integration tests. UI uses api methods.
    pub Store: Store,
    Credentials: Arc<ArmillaryStore::CredentialVault>,
    Driver: Arc<ModelDrivers>,
    Inference: Arc<Inference::GovernedModel>,
    pub Capabilities: Arc<Capabilities>,
    /// The one cache of compiled schemas of this Host, shared with `capabilities`.
    Schemas: Arc<ArmillaryCore::Schemas::SchemaCache>,
    pub Mcp: Arc<ArmillaryTools::Mcp::Mcp>,
    Tools: Arc<Agents::AgentTools>,
    Worktrees: Option<Arc<Worktrees::Worktrees>>,
    Folders: Folders::Computers,
    ExecutionNode: Option<Arc<ExecutionNode::ExecutionNode>>,
    Runtime: Runtime,
    Workflows: Arc<Workflows::Workflows>,
    pub HostId: String,
    // Lock order. A command takes its Session's lock first and holds it to its
    // end. Under it, `controls`, `agent_controls` and `memory_contributions` are
    // taken one at a time and released before any wait on a tool, driver or MCP
    // server; the one nesting is `controls` then `agent_controls`, to read both
    // owner tables at once. The Store's write lock is innermost. No path takes a
    // Session lock while holding any of these, nor a second Session's lock.
    Sessions: Locks::SessionLocks,
    Controls: Mutex<BTreeMap<String, (String, Arc<Control>)>>,
    /// Model calls running in this Host, by call ID.
    CallControls: Mutex<BTreeMap<String, ModelCalls::RunningCall>>,
    AgentControls: Mutex<BTreeMap<String, Agents::OwnedAgent>>,
    /// Host-side reasons to look at the queues again that no Store topic
    /// reports: a Run released its Session, or a Session resumed.
    InputWake: Arc<tokio::sync::Notify>,
    AgentWake: Arc<tokio::sync::Notify>,
    RecoveryWake: Arc<tokio::sync::Notify>,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
    Triggers: std::sync::OnceLock<Arc<Triggers::TriggerManager>>,
    /// One reader or writer of the stage settings at a time.
    StageGate: Mutex<()>,
    /// One reader or writer of the compaction settings at a time.
    CompactionGate: Mutex<()>,
    /// The configured hooks, asked by Runs, Agents, workflows and Session events.
    Hooks: Arc<Hooks::Hooks>,
    _DataLock: std::fs::File,
    MemoryContributions: Mutex<BTreeMap<String, MemoryFederation::ContributionBuffer>>,
    Notes: Arc<Notes::Notes>,
    MemoryIndex:
        tokio::sync::OnceCell<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
    ProvidedMemoryIndex: Option<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
    /// The index generations read in full and found whole.
    MemoryVerified: Mutex<std::collections::BTreeSet<String>>,
    /// The event streams open on Sessions, which keep anonymous ones attached.
    AnonymousLeases: AnonymousSessions::Leases,
}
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

impl Host {
    /// Opens the one Host of a data directory with the caller's extensions.
    pub async fn Open(Config: HostConfig, Extensions: HostExtensions) -> Result<Arc<Self>> {
        let HostExtensions {
            SearchProviders,
            ModelDrivers,
            CapabilityDrivers: mut Additional,
            WorkflowNodes: mut Nodes,
            MemoryStores,
            MemoryRetrievers,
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
        let HostId = PersistentId(&Config.DataDir).await?;
        let Credentials =
            ArmillaryStore::CredentialVault::Open(&Config.DataDir.join("credentials")).await?;
        let Transport = Arc::new(
            HttpTransport::New(Config.Secrets.clone())?.WithCredentials(Credentials.clone()),
        );
        let Responses = Arc::new(
            ArmillaryCore::Native::NativeResponses::New(Arc::new(Store.clone()))
                .WithCachedContents(Arc::new(Store.clone())),
        );
        let mut Models = ArmillaryDrivers::Native::BuiltIn(&Transport, &Responses);
        Models.extend(ModelDrivers);
        let Driver = Arc::new(ModelDrivers::New(Transport, Models)?);
        let Notes = Notes::Notes::New(&Config.DataDir);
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
        let (Capabilities, Comfy) = CapabilityRouting::Assemble(&Driver, &Store, Additional)?;
        let Workspaces = Config
            .Workspaces
            .iter()
            .map(|(Id, Path)| Ok((Id.clone(), Workspace::Open(Path)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let Mcp = Arc::new(ArmillaryTools::Mcp::Mcp::New(
            Config.McpServers.clone(),
            Config.Secrets.clone(),
        )?);
        let (WorkerConfigs, PluginGrants) = LocalPlugins::Contributions(&Config)?;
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
        let (Views, Programs) = LocalPlugins::Hooks(&Config)?;
        let Hooks = Arc::new(Hooks::Hooks {
            Views,
            Programs: HookPrograms::New(Programs, Config.WorkerSandbox())?,
            Tools: Tools.clone(),
            Store: Store.clone(),
        });
        let Folders = Folders::Computers::New(Store.clone());
        Tools.UseComputers(Arc::new(Folders.clone()));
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
        let Inference = Inference::GovernedModel::New(Store.clone(), Driver.clone());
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
        let Workflows =
            Workflows::Workflows::New(Store.clone(), Capabilities.clone(), WorkflowHost, Nodes)?;
        let ExecutionNode = ExecutionNode::Assemble(&Config, Tools.clone(), &Store).await?;
        let Jobs = Jobs::Assemble(
            &Config,
            &Tools,
            &Store,
            &Capabilities,
            &Workflows,
            &Driver.Transport,
            &Comfy,
        )
        .await?;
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
            Store.clone(),
            MemoryStores,
            MemoryRetrievers,
        )?);
        let Tools = Arc::new(Agents::AgentTools::New(
            Tools,
            Config.ToolDescriptions.clone(),
        )?);
        let Runtime = Runtime {
            Model: Inference.clone(),
            Tools: Tools.clone(),
            Hooks: Hooks::ScopedHooks::Runs(Hooks.clone()),
        };
        let Host = Arc::new(Self {
            Research,
            Config,
            Store,
            Credentials,
            Driver,
            Inference,
            Schemas: Capabilities.Schemas.clone(),
            Capabilities,
            Tools,
            Worktrees,
            Folders,
            ExecutionNode,
            Hooks,
            Runtime,
            Workflows,
            HostId,
            Controls: Mutex::new(BTreeMap::new()),
            CallControls: Mutex::new(BTreeMap::new()),
            Sessions: Locks::SessionLocks::default(),
            InputWake: Arc::default(),
            AgentWake: Arc::default(),
            RecoveryWake: Arc::default(),
            AgentControls: Mutex::new(BTreeMap::new()),
            Tasks: TaskTracker::new(),
            Shutdown: CancellationToken::new(),
            Mcp,
            Triggers: std::sync::OnceLock::new(),
            StageGate: Mutex::new(()),
            CompactionGate: Mutex::new(()),
            _DataLock: DataLock,
            Notes,
            MemoryIndex: tokio::sync::OnceCell::new(),
            MemoryVerified: Mutex::new(std::collections::BTreeSet::new()),
            ProvidedMemoryIndex,
            MemoryContributions: Mutex::new(BTreeMap::new()),
            AnonymousLeases: Default::default(),
        });
        // The cells were created empty for this Host a few lines above: the
        // first and only `set` cannot find them occupied.
        let _ = Host.Tools.Host.set(Arc::downgrade(&Host));
        let _ = History.set(Arc::downgrade(&Host));
        let _ = Host.Notes.Host.set(Arc::downgrade(&Host));
        let _ = Host.Workflows.Host.set(Arc::downgrade(&Host));
        Host.Store
            .Recover()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Recovery"))?;
        Host.RecoverWorktrees()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Worktrees"))?;
        if let Some(Jobs) = &Host.Tools.Jobs {
            Jobs.RecoverBindings().await?;
        }
        Host.StartAnonymousSessions()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "AnonymousSessions"))?;
        Host.StartBackgroundWork();
        Ok(Host)
    }
    /// Starts the wakeups and dispatch loops of an opened and recovered Host.
    fn StartBackgroundWork(self: &Arc<Self>) {
        if let Some(Jobs) = &self.Tools.Jobs {
            Jobs.StartWakeups(WakeTimers::Period(self.Config.Intervals.WorkflowWakeMs));
        }
        self.StartAgentDispatch();
        self.StartRemoteRecovery();
        self.StartRemoteCleanup();
        self.StartInputDispatch();
        self.StartSessionCrons();
        self.StartMemoryCapture();
        self.StartMemoryIndex();
        self.StartMemoryQueries();
        self.StartNotes();
        self.StartPages();
        self.StartProbes();
        self.StartMemoryCleanup();
        self.StartContributionExpiry();
        self.ResumeModelCalls();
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
    let Value = tokio::fs::read_to_string(Path).await.map_err(Failure)?;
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
