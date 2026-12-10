//! Shared application host for embedded clients and long-lived services.
//! Owns execution and persistence; contains no HTTP listener or user interface.
use armillaryCore::{Control, Runtime, SessionContext, ToolAttributeRules, ToolHost, id};
pub use armillaryCore::{Fault, Result, principals::Caller};
pub use armillaryDrivers::ModelDriver;
use armillaryDrivers::{HttpTransport, ModelDrivers};
use armillaryProtocol::*;
use armillaryStore::Store;
use armillaryTools::{HookPrograms, Tools, WorkerConfig, Workers, Workspace};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

mod agents;
mod anonymousSessions;
pub use anonymousSessions::Attachment;
mod api;
mod attachments;
mod attention;
pub use attention::AttentionBatch;
mod candidateApi;
mod capabilities;
mod capabilityJobs;
mod configuration;
mod gatewayManagement;
pub use capabilities::Capabilities;
mod config;
mod crons;
mod hooks;
mod inference;
mod inputs;
mod intervals;
mod languageObservation;
pub mod limits;
mod localPlugins;
mod locks;
mod memory;
mod memoryApi;
mod memoryCapture;
mod memoryEmbedding;
mod memoryFederation;
mod memoryIndex;
mod memoryMaintenance;
mod memoryOperations;
mod memoryQuery;
mod modelCalls;
mod notes;
mod pages;
mod principals;
mod probes;
mod recipeCatalog;
mod remoteCleanup;
mod remoteRecovery;
mod renderJobs;
mod research;
mod researchTools;
mod retrievalTools;
pub use armillaryDrivers::research::network::{
    Egress as ResearchEgress, EgressMode as ResearchEgressMode, Resolver as ResearchResolver,
};
mod dialogue;
mod skills;
mod sourceContext;
mod taskMemo;
pub use crons::SessionCronConfig;
mod approvalModes;
mod compactionSettings;
mod executionEntry;
mod executionNode;
mod folders;
pub use folders::ComputerStream;
mod jobs;
mod permissionRules;
mod remoteJobs;
mod session;
mod sessionSettings;
mod stage;
mod supervision;
mod triggers;
mod workflowAgents;
mod workflows;
mod worktrees;
pub use armillaryStore::{Subscription, Topic};
pub use config::HostConfig;
pub use config::WorktreesConfig;
pub use executionNode::ExecutionNodeConfig;
pub use intervals::Intervals;
pub use jobs::{JobConfig, JobManager};
pub use remoteJobs::ExecutionTargetConfig;
pub use triggers::TriggerConfig;

#[derive(Default)]
pub struct HostExtensions {
    pub searchProviders: Vec<Arc<dyn armillaryCore::research::WebSearchProvider>>,
    pub modelDrivers: Vec<Arc<dyn ModelDriver>>,
    pub capabilityDrivers: Vec<Arc<dyn armillaryCore::CapabilityDriver>>,
    pub workflowNodes: Vec<Arc<dyn armillaryCore::workflow::NodeExecutor>>,
    pub memoryStores: Vec<Arc<dyn armillaryCore::memory::MemoryStore>>,
    pub memoryRetrievers: Vec<Arc<dyn armillaryCore::memory::MemoryRetriever>>,
    /// The derived memory index. Without one, the Host opens the embedded
    /// index under its data directory at first use.
    pub memoryIndex: Option<Arc<dyn armillaryCore::memoryIndex::MemoryIndexEngine>>,
}

pub struct Host {
    pub config: HostConfig,
    research: Arc<research::Research>,
    // Infrastructure access is for adapters and integration tests. UI uses api methods.
    pub store: Store,
    credentials: Arc<armillaryStore::CredentialVault>,
    driver: Arc<ModelDrivers>,
    inference: Arc<inference::GovernedModel>,
    pub capabilities: Arc<Capabilities>,
    /// The one cache of compiled schemas of this Host, shared with `capabilities`.
    schemas: Arc<armillaryCore::schemas::SchemaCache>,
    pub mcp: Arc<armillaryTools::mcp::Mcp>,
    tools: Arc<agents::AgentTools>,
    worktrees: Option<Arc<worktrees::Worktrees>>,
    folders: folders::Computers,
    executionNode: Option<Arc<executionNode::ExecutionNode>>,
    runtime: Runtime,
    workflows: Arc<workflows::Workflows>,
    pub hostId: String,
    // Lock order. A command takes its Session's lock first and holds it to its
    // end. Under it, `controls`, `agent_controls` and `memory_contributions` are
    // taken one at a time and released before any wait on a tool, driver or MCP
    // server; the one nesting is `controls` then `agent_controls`, to read both
    // owner tables at once. The Store's write lock is innermost. No path takes a
    // Session lock while holding any of these, nor a second Session's lock.
    sessions: locks::SessionLocks,
    controls: Mutex<BTreeMap<String, (String, Arc<Control>)>>,
    /// Model calls running in this Host, by call ID.
    callControls: Mutex<BTreeMap<String, modelCalls::RunningCall>>,
    agentControls: Mutex<BTreeMap<String, agents::OwnedAgent>>,
    /// Host-side reasons to look at the queues again that no Store topic
    /// reports: a Run released its Session, or a Session resumed.
    inputWake: Arc<tokio::sync::Notify>,
    agentWake: Arc<tokio::sync::Notify>,
    recoveryWake: Arc<tokio::sync::Notify>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    triggers: std::sync::OnceLock<Arc<triggers::TriggerManager>>,
    /// One reader or writer of the stage settings at a time.
    stageGate: Mutex<()>,
    /// One reader or writer of the compaction settings at a time.
    compactionGate: Mutex<()>,
    /// The configured hooks, asked by Runs, Agents, workflows and Session events.
    hooks: Arc<hooks::Hooks>,
    _dataLock: std::fs::File,
    memoryContributions: Mutex<BTreeMap<String, memoryFederation::ContributionBuffer>>,
    notes: Arc<notes::Notes>,
    memoryIndex: tokio::sync::OnceCell<Arc<dyn armillaryCore::memoryIndex::MemoryIndexEngine>>,
    providedMemoryIndex: Option<Arc<dyn armillaryCore::memoryIndex::MemoryIndexEngine>>,
    /// The index generations read in full and found whole.
    memoryVerified: Mutex<std::collections::BTreeSet<String>>,
    /// The event streams open on Sessions, which keep anonymous ones attached.
    anonymousLeases: anonymousSessions::Leases,
}
async fn terminalExecutor(
    config: &HostConfig,
    tools: Arc<Tools>,
) -> Result<Option<armillaryTools::pty::TerminalJobExecutor>> {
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
            armillaryTools::pty::TerminalJobExecutor::new(tools, execution, &terminal, root)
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
        let research = Arc::new(research::Research::new(&config, searchProviders)?);
        tokio::fs::create_dir_all(&config.dataDir)
            .await
            .map_err(|error| Fault::new("storage.directory", error.to_string()))?;
        let dataLock = lockDataDirectory(&config.dataDir)?;
        let store = Store::open(&config.dataDir)
            .await
            .map_err(|error| error.param("startupPhase", "store"))?;
        let hostId = persistentId(&config.dataDir).await?;
        let credentials =
            armillaryStore::CredentialVault::open(&config.dataDir.join("credentials")).await?;
        let transport = Arc::new(
            HttpTransport::new(config.secrets.clone())?.withCredentials(credentials.clone()),
        );
        let responses = Arc::new(armillaryCore::native::NativeResponses::new(Arc::new(
            store.clone(),
        )));
        let mut models = armillaryDrivers::native::builtIn(&transport, &responses);
        models.extend(modelDrivers);
        let driver = Arc::new(ModelDrivers::new(transport, models)?);
        let notes = notes::Notes::new(&config.dataDir);
        additional.push(Arc::new(armillaryDrivers::capabilities::NoteDriver {
            source: armillaryDrivers::capabilities::Markdown,
            folders: notes.clone(),
        }));
        additional.push(Arc::new(armillaryDrivers::capabilities::NoteDriver {
            source: armillaryDrivers::capabilities::Notion {
                transport: driver.transport.clone(),
            },
            folders: notes.clone(),
        }));
        let (capabilities, comfy) = capabilities::assemble(&driver, &store, additional)?;
        let workspaces = config
            .workspaces
            .iter()
            .map(|(id, path)| Ok((id.clone(), Workspace::open(path)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mcp = Arc::new(armillaryTools::mcp::Mcp::new(
            config.mcpServers.clone(),
            config.secrets.clone(),
        )?);
        let (workerConfigs, pluginGrants) = localPlugins::contributions(&config)?;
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
                        !(skills::owns(name)
                            || researchTools::owns(name)
                            || memory::owns(name)
                            || retrievalTools::owns(name)
                            || agents::owns(name))
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )?
            .withExecution(config.execution.clone())?
            .withMcp(mcp.clone())?,
        );
        let (views, programs) = localPlugins::hooks(&config)?;
        let hooks = Arc::new(hooks::Hooks {
            views,
            programs: HookPrograms::new(programs, config.workerSandbox())?,
            tools: tools.clone(),
            store: store.clone(),
        });
        let folders = folders::Computers::new(store.clone());
        tools.useComputers(Arc::new(folders.clone()));
        let worktrees = worktrees::Worktrees::open(&config, tools.clone())?;
        let capabilityTools = Arc::new(capabilities::CapabilityTools {
            inner: Arc::new(researchTools::ResearchTools::new(
                tools.clone(),
                research.clone(),
                store.clone(),
            )?),
            capabilities: capabilities.clone(),
            description: config.capabilityDescription.clone(),
        });
        let inference = inference::GovernedModel::new(store.clone(), driver.clone());
        let workflowHost = workflowAgents::SourceHost::default();
        nodes.extend(workflowAgents::nodes(
            store.clone(),
            driver.clone(),
            inference.clone(),
            capabilityTools.clone(),
            hooks.clone(),
            workflowHost.clone(),
            workflows::sandboxWorkers(&tools.workers),
        ));
        let workflows =
            workflows::Workflows::new(store.clone(), capabilities.clone(), workflowHost, nodes)?;
        let executionNode = executionNode::assemble(&config, tools.clone(), &store).await?;
        let jobs = jobs::assemble(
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
        let tools = Arc::new(jobs::JobTools { inner: tools, jobs });
        let tools = Arc::new(crons::CronTools {
            inner: tools,
            store: store.clone(),
            config: config.sessionCron.clone(),
        });
        let tools = Arc::new(skills::SkillTools::new(tools, &config.toolDescriptions)?);
        let tools = Arc::new(retrievalTools::RetrievalTools::new(
            tools,
            &config.toolDescriptions,
        )?);
        let history = tools.host.clone();
        let tools = Arc::new(memory::MemoryTools::new(
            tools,
            config.toolDescriptions.clone(),
            store.clone(),
            memoryStores,
            memoryRetrievers,
        )?);
        let tools = Arc::new(agents::AgentTools::new(
            tools,
            config.toolDescriptions.clone(),
        )?);
        let runtime = Runtime {
            model: inference.clone(),
            tools: tools.clone(),
            hooks: hooks::ScopedHooks::runs(hooks.clone()),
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
            sessions: locks::SessionLocks::default(),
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
            jobs.startWakeups(intervals::period(self.config.intervals.workflowWakeMs));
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
mod identityTests {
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
