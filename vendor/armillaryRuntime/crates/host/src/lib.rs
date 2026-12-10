//! Shared application host for embedded clients and long-lived services.
//! Owns execution and persistence; contains no HTTP listener or user interface.
use ArmillaryCore::{Control, Runtime, SessionContext, ToolAttributeRules, ToolHost, id};
pub use ArmillaryCore::{Fault, Result, Principals::Caller};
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
mod CandidateApi;
mod CapabilityRouting;
mod CapabilityJobs;
mod Configuration;
mod GatewayManagement;
pub use CapabilityRouting::Capabilities;
mod Config;
mod Crons;
mod Hooks;
mod Inference;
mod Inputs;
mod WakeTimers;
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
pub use WakeTimers::Intervals;
pub use Jobs::{JobConfig, JobManager};
pub use RemoteJobs::ExecutionTargetConfig;
pub use Triggers::TriggerConfig;

#[derive(Default)]
pub struct HostExtensions {
    pub searchProviders: Vec<Arc<dyn ArmillaryCore::Research::WebSearchProvider>>,
    pub modelDrivers: Vec<Arc<dyn ModelDriver>>,
    pub capabilityDrivers: Vec<Arc<dyn ArmillaryCore::CapabilityDriver>>,
    pub workflowNodes: Vec<Arc<dyn ArmillaryCore::Workflow::NodeExecutor>>,
    pub memoryStores: Vec<Arc<dyn ArmillaryCore::Memory::MemoryStore>>,
    pub memoryRetrievers: Vec<Arc<dyn ArmillaryCore::Memory::MemoryRetriever>>,
    /// The derived memory index. Without one, the Host opens the embedded
    /// index under its data directory at first use.
    pub memoryIndex: Option<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
}

pub struct Host {
    pub config: HostConfig,
    research: Arc<Research::Research>,
    // Infrastructure access is for adapters and integration tests. UI uses api methods.
    pub store: Store,
    credentials: Arc<ArmillaryStore::CredentialVault>,
    driver: Arc<ModelDrivers>,
    inference: Arc<Inference::GovernedModel>,
    pub capabilities: Arc<Capabilities>,
    /// The one cache of compiled schemas of this Host, shared with `capabilities`.
    schemas: Arc<ArmillaryCore::Schemas::SchemaCache>,
    pub mcp: Arc<ArmillaryTools::Mcp::Mcp>,
    tools: Arc<Agents::AgentTools>,
    worktrees: Option<Arc<Worktrees::Worktrees>>,
    folders: Folders::Computers,
    executionNode: Option<Arc<ExecutionNode::ExecutionNode>>,
    runtime: Runtime,
    workflows: Arc<Workflows::Workflows>,
    pub hostId: String,
    // Lock order. A command takes its Session's lock first and holds it to its
    // end. Under it, `controls`, `agent_controls` and `memory_contributions` are
    // taken one at a time and released before any wait on a tool, driver or MCP
    // server; the one nesting is `controls` then `agent_controls`, to read both
    // owner tables at once. The Store's write lock is innermost. No path takes a
    // Session lock while holding any of these, nor a second Session's lock.
    sessions: Locks::SessionLocks,
    controls: Mutex<BTreeMap<String, (String, Arc<Control>)>>,
    /// Model calls running in this Host, by call ID.
    callControls: Mutex<BTreeMap<String, ModelCalls::RunningCall>>,
    agentControls: Mutex<BTreeMap<String, Agents::OwnedAgent>>,
    /// Host-side reasons to look at the queues again that no Store topic
    /// reports: a Run released its Session, or a Session resumed.
    inputWake: Arc<tokio::sync::Notify>,
    agentWake: Arc<tokio::sync::Notify>,
    recoveryWake: Arc<tokio::sync::Notify>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    triggers: std::sync::OnceLock<Arc<Triggers::TriggerManager>>,
    /// One reader or writer of the stage settings at a time.
    stageGate: Mutex<()>,
    /// One reader or writer of the compaction settings at a time.
    compactionGate: Mutex<()>,
    /// The configured hooks, asked by Runs, Agents, workflows and Session events.
    hooks: Arc<Hooks::Hooks>,
    _dataLock: std::fs::File,
    memoryContributions: Mutex<BTreeMap<String, MemoryFederation::ContributionBuffer>>,
    notes: Arc<Notes::Notes>,
    memoryIndex: tokio::sync::OnceCell<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
    providedMemoryIndex: Option<Arc<dyn ArmillaryCore::MemoryIndexContracts::MemoryIndexEngine>>,
    /// The index generations read in full and found whole.
    memoryVerified: Mutex<std::collections::BTreeSet<String>>,
    /// The event streams open on Sessions, which keep anonymous ones attached.
    anonymousLeases: AnonymousSessions::Leases,
}
async fn terminalExecutor(
    config: &HostConfig,
    tools: Arc<Tools>,
) -> Result<Option<ArmillaryTools::Pty::TerminalJobExecutor>> {
    let Some(terminal) = config.jobs.as_ref().and_then(|jobs| jobs.terminal.clone()) else {
        return Ok(None);
    };
    let execution = config.execution.clone().ok_or_else(|| {
        Fault::new(
            "pty.config",
            "Terminal Jobs require execution configuration",
        )
    })?;
    let root = config.dataDir.join("terminals");
    Ok(Some(
        tokio::task::spawn_blocking(move || {
            ArmillaryTools::Pty::TerminalJobExecutor::new(tools, execution, &terminal, root)
        })
        .await
        .map_err(|error| Fault::new("pty.config", error.to_string()))??,
    ))
}

impl Host {
    /// Opens the one Host of a data directory with the caller's extensions.
    pub async fn open(config: HostConfig, extensions: HostExtensions) -> Result<Arc<Self>> {
        let HostExtensions {
            searchProviders,
            modelDrivers,
            capabilityDrivers: mut additional,
            workflowNodes: mut nodes,
            memoryStores,
            memoryRetrievers,
            memoryIndex: providedMemoryIndex,
        } = extensions;
        config.validate()?;
        let research = Arc::new(Research::Research::new(&config, searchProviders)?);
        tokio::fs::create_dir_all(&config.dataDir)
            .await
            .map_err(|error| Fault::new("storage.directory", error.to_string()))?;
        let dataLock = lockDataDirectory(&config.dataDir)?;
        let store = Store::open(&config.dataDir)
            .await
            .map_err(|error| error.param("startupPhase", "store"))?;
        let hostId = persistentId(&config.dataDir).await?;
        let credentials =
            ArmillaryStore::CredentialVault::open(&config.dataDir.join("credentials")).await?;
        let transport = Arc::new(
            HttpTransport::new(config.secrets.clone())?.withCredentials(credentials.clone()),
        );
        let responses = Arc::new(ArmillaryCore::Native::NativeResponses::new(Arc::new(
            store.clone(),
        )));
        let mut models = ArmillaryDrivers::Native::builtIn(&transport, &responses);
        models.extend(modelDrivers);
        let driver = Arc::new(ModelDrivers::new(transport, models)?);
        let notes = Notes::Notes::new(&config.dataDir);
        additional.push(Arc::new(ArmillaryDrivers::Capabilities::NoteDriver {
            source: ArmillaryDrivers::Capabilities::Markdown,
            folders: notes.clone(),
        }));
        additional.push(Arc::new(ArmillaryDrivers::Capabilities::NoteDriver {
            source: ArmillaryDrivers::Capabilities::Notion {
                transport: driver.transport.clone(),
            },
            folders: notes.clone(),
        }));
        let (capabilities, comfy) = CapabilityRouting::assemble(&driver, &store, additional)?;
        let workspaces = config
            .workspaces
            .iter()
            .map(|(id, path)| Ok((id.clone(), Workspace::open(path)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mcp = Arc::new(ArmillaryTools::Mcp::Mcp::new(
            config.mcpServers.clone(),
            config.secrets.clone(),
        )?);
        let (workerConfigs, pluginGrants) = LocalPlugins::contributions(&config)?;
        let tools = Arc::new(
            Tools::new(
                workspaces,
                Workers::new(workerConfigs, config.workerSandbox())?
                    .withPluginGrants(pluginGrants)?
                    .withArtifacts(Arc::new(store.clone())),
                config.readDescription.clone(),
            )?
            .withFileTools(
                config
                    .toolDescriptions
                    .iter()
                    .filter(|(name, _)| {
                        !(Skills::owns(name)
                            || ResearchTools::owns(name)
                            || Memory::owns(name)
                            || RetrievalTools::owns(name)
                            || Agents::owns(name))
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )?
            .withExecution(config.execution.clone())?
            .withMcp(mcp.clone())?,
        );
        let (views, programs) = LocalPlugins::hooks(&config)?;
        let hooks = Arc::new(Hooks::Hooks {
            views,
            programs: HookPrograms::new(programs, config.workerSandbox())?,
            tools: tools.clone(),
            store: store.clone(),
        });
        let folders = Folders::Computers::new(store.clone());
        tools.useComputers(Arc::new(folders.clone()));
        let worktrees = Worktrees::Worktrees::open(&config, tools.clone())?;
        let capabilityTools = Arc::new(CapabilityRouting::CapabilityTools {
            inner: Arc::new(ResearchTools::ResearchTools::new(
                tools.clone(),
                research.clone(),
                store.clone(),
            )?),
            capabilities: capabilities.clone(),
            description: config.capabilityDescription.clone(),
        });
        let inference = Inference::GovernedModel::new(store.clone(), driver.clone());
        let workflowHost = WorkflowAgents::SourceHost::default();
        nodes.extend(WorkflowAgents::nodes(
            store.clone(),
            driver.clone(),
            inference.clone(),
            capabilityTools.clone(),
            hooks.clone(),
            workflowHost.clone(),
            Workflows::sandboxWorkers(&tools.workers),
        ));
        let workflows =
            Workflows::Workflows::new(store.clone(), capabilities.clone(), workflowHost, nodes)?;
        let executionNode = ExecutionNode::assemble(&config, tools.clone(), &store).await?;
        let jobs = Jobs::assemble(
            &config,
            &tools,
            &store,
            &capabilities,
            &workflows,
            &driver.transport,
            &comfy,
        )
        .await?;
        let tools = capabilityTools;
        let tools = Arc::new(Jobs::JobTools { inner: tools, jobs });
        let tools = Arc::new(Crons::CronTools {
            inner: tools,
            store: store.clone(),
            config: config.sessionCron.clone(),
        });
        let tools = Arc::new(Skills::SkillTools::new(tools, &config.toolDescriptions)?);
        let tools = Arc::new(RetrievalTools::RetrievalTools::new(
            tools,
            &config.toolDescriptions,
        )?);
        let history = tools.host.clone();
        let tools = Arc::new(Memory::MemoryTools::new(
            tools,
            config.toolDescriptions.clone(),
            store.clone(),
            memoryStores,
            memoryRetrievers,
        )?);
        let tools = Arc::new(Agents::AgentTools::new(
            tools,
            config.toolDescriptions.clone(),
        )?);
        let runtime = Runtime {
            model: inference.clone(),
            tools: tools.clone(),
            hooks: Hooks::ScopedHooks::runs(hooks.clone()),
        };
        let host = Arc::new(Self {
            research,
            config,
            store,
            credentials,
            driver,
            inference,
            schemas: capabilities.schemas.clone(),
            capabilities,
            tools,
            worktrees,
            folders,
            executionNode,
            hooks,
            runtime,
            workflows,
            hostId,
            controls: Mutex::new(BTreeMap::new()),
            callControls: Mutex::new(BTreeMap::new()),
            sessions: Locks::SessionLocks::default(),
            inputWake: Arc::default(),
            agentWake: Arc::default(),
            recoveryWake: Arc::default(),
            agentControls: Mutex::new(BTreeMap::new()),
            tasks: TaskTracker::new(),
            shutdown: CancellationToken::new(),
            mcp,
            triggers: std::sync::OnceLock::new(),
            stageGate: Mutex::new(()),
            compactionGate: Mutex::new(()),
            _dataLock: dataLock,
            notes,
            memoryIndex: tokio::sync::OnceCell::new(),
            memoryVerified: Mutex::new(std::collections::BTreeSet::new()),
            providedMemoryIndex,
            memoryContributions: Mutex::new(BTreeMap::new()),
            anonymousLeases: Default::default(),
        });
        // The cells were created empty for this Host a few lines above: the
        // first and only `set` cannot find them occupied.
        let _ = host.tools.host.set(Arc::downgrade(&host));
        let _ = history.set(Arc::downgrade(&host));
        let _ = host.notes.host.set(Arc::downgrade(&host));
        let _ = host.workflows.host.set(Arc::downgrade(&host));
        host.store
            .recover()
            .await
            .map_err(|error| error.param("startupPhase", "recovery"))?;
        host.recoverWorktrees()
            .await
            .map_err(|error| error.param("startupPhase", "worktrees"))?;
        if let Some(jobs) = &host.tools.jobs {
            jobs.recoverBindings().await?;
        }
        host.startAnonymousSessions()
            .await
            .map_err(|error| error.param("startupPhase", "anonymousSessions"))?;
        host.startBackgroundWork();
        Ok(host)
    }
    /// Starts the wakeups and dispatch loops of an opened and recovered Host.
    fn startBackgroundWork(self: &Arc<Self>) {
        if let Some(jobs) = &self.tools.jobs {
            jobs.startWakeups(WakeTimers::period(self.config.intervals.workflowWakeMs));
        }
        self.startAgentDispatch();
        self.startRemoteRecovery();
        self.startRemoteCleanup();
        self.startInputDispatch();
        self.startSessionCrons();
        self.startMemoryCapture();
        self.startMemoryIndex();
        self.startMemoryQueries();
        self.startNotes();
        self.startPages();
        self.startProbes();
        self.startMemoryCleanup();
        self.startContributionExpiry();
        self.resumeModelCalls();
    }
}

/// Takes the exclusive lock that makes this process the one Host of a data directory.
fn lockDataDirectory(dataDir: &Path) -> Result<std::fs::File> {
    let dataLock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dataDir.join("service.lock"))
        .map_err(|error| Fault::new("storage.lock", error.to_string()))?;
    dataLock
        .try_lock()
        .map_err(|_| Fault::new("server.dataInUse", "Another Host owns this data directory"))?;
    Ok(dataLock)
}

/// The identity is published by rename: `host-id` either is absent or holds a
/// complete, synced value, whenever the process stops.
async fn persistentId(data: &Path) -> Result<String> {
    let failure = |error: std::io::Error| Fault::new("storage.identity", error.to_string());
    let path = data.join("host-id");
    if !tokio::fs::try_exists(&path).await.map_err(failure)? {
        use tokio::io::AsyncWriteExt;
        let pending = data.join("host-id.pending");
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(&pending).await.map_err(failure)?;
        file.write_all(id().as_bytes()).await.map_err(failure)?;
        file.sync_all().await.map_err(failure)?;
        drop(file);
        tokio::fs::rename(&pending, &path).await.map_err(failure)?;
        tokio::fs::File::open(data)
            .await
            .map_err(failure)?
            .sync_all()
            .await
            .map_err(failure)?;
    }
    let value = tokio::fs::read_to_string(path).await.map_err(failure)?;
    uuid::Uuid::parse_str(value.trim())
        .map_err(|_| Fault::new("storage.identity", "Invalid persistent Host identity"))?;
    Ok(value.trim().into())
}

#[cfg(test)]
mod IdentityTests {
    use super::persistentId;

    #[tokio::test]
    async fn anInterruptedFirstWriteLeavesNoIdentityAndTheNextStartPublishesOne() {
        let dir = tempfile::tempdir().unwrap();
        // A stop between create and rename leaves only the unpublished file.
        std::fs::write(dir.path().join("host-id.pending"), "").unwrap();
        let first = persistentId(dir.path()).await.unwrap();
        assert!(!dir.path().join("host-id.pending").exists());
        assert_eq!(
            std::fs::read_to_string(dir.path().join("host-id")).unwrap(),
            first
        );
        assert_eq!(persistentId(dir.path()).await.unwrap(), first);
    }

    #[tokio::test]
    async fn aPublishedIdentityIsNeverReplaced() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("host-id"), "not-an-identity").unwrap();
        let error = persistentId(dir.path()).await.unwrap_err();
        assert_eq!(error.code, "storage.identity");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("host-id")).unwrap(),
            "not-an-identity"
        );
    }
}
