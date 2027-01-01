//! Build the model, tool and workflow dependencies shared by the service APIs.
use super::*;
use ArmillaryTools::Workspace as WorkspaceDirectory;

pub(super) struct Inputs {
    pub Research: Arc<Research::Research>,
    pub ModelDrivers: Vec<Arc<dyn ModelDriver>>,
    pub CapabilityDrivers: Vec<Arc<dyn ArmillaryServerPorts::CapabilityDriver>>,
    pub WorkflowNodes: Vec<Arc<dyn ArmillaryServerPorts::Workflow::NodeExecutor>>,
}

pub(super) struct Dependencies {
    pub Sources: Configuration::Sources,
    pub Identity: Arc<IdentityService>,
    pub Folders: Folders::Devices,
    pub Worktrees: Option<Arc<Worktrees::Worktrees>>,
    pub Accounting: Arc<AccountingService>,
    pub Inference: Arc<Inference::GovernedModel>,
    pub Credentials: Arc<ArmillaryStore::CredentialVault>,
    pub Mcp: Arc<ArmillaryTools::Mcp::Mcp>,
    pub Notes: Arc<Notes::Notes>,
}

impl Dependencies {
    pub async fn Build(
        Resources: &Resources,
        Inputs: Inputs,
        Scheduler: Arc<dyn ArmillaryServerPorts::Workflow::WorkflowExecutor>,
        SandboxEnrollment: Option<&ArmillaryServerPorts::Sandboxes::Enrollment>,
        Links: &Links,
    ) -> Result<Self> {
        let Resources {
            Store,
            HostId,
            Config,
            ..
        } = Resources;
        let Inputs {
            Research,
            ModelDrivers,
            CapabilityDrivers: mut Additional,
            WorkflowNodes: mut Nodes,
        } = Inputs;
        let ModelResources {
            Credentials,
            Driver,
        } = OpenModels(HostId, Config, ModelDrivers, Store).await?;
        let Notes = Notes::Notes::New(&Config.DataDir, Links.Memory.clone());
        RegisterNoteDrivers(&mut Additional, &Notes, &Driver);
        let (Capabilities, Comfy) = CapabilityRouting::Assemble(&Driver, Store, Additional)?;
        let (Tools, Mcp) = ConfigureTools(Config, Store)?;
        let Hooks = Arc::new(
            Hooks::Hooks::Open(Config, Tools.clone(), Store.clone(), Capabilities.clone()).await?,
        );
        let Identity = Arc::new(IdentityService::New(
            Store.clone(),
            Tools.Workspaces.keys().cloned(),
            SandboxEnrollment.map(|Policy| SandboxAccess::SandboxAccess::New(HostId, Policy)),
        ));
        let Folders = Folders::Devices::New(Store.clone(), Identity.clone());
        Tools.UseDevices(Arc::new(Folders.clone()));
        let Worktrees = Worktrees::Worktrees::Open(Config, Tools.clone())?;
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
        Nodes.extend(WorkflowAgents::Nodes(
            Store.clone(),
            Driver.clone(),
            Inference.clone(),
            CapabilityTools.clone(),
            Hooks.clone(),
            Links.Host.clone(),
            Workflows::SandboxWorkers(&Tools.Workers),
        ));
        let Workflows =
            Workflows::Workflows::New(Store.clone(), Capabilities.clone(), Scheduler, Nodes)?;
        let Jobs = Jobs::Assemble(
            Config,
            &Tools,
            Store,
            &Capabilities,
            &Workflows,
            &Folders,
            &Comfy,
        )
        .await?;
        let Tools = AssembleSessionTools(Config, Store, CapabilityTools, Jobs, Links)?;
        Ok(Self {
            Sources: Configuration::Sources {
                Driver,
                Tools,
                Capabilities,
                Research,
                Hooks,
                Workflows,
                Notes: Notes.clone(),
            },
            Identity,
            Folders,
            Worktrees,
            Accounting,
            Inference,
            Credentials,
            Mcp,
            Notes,
        })
    }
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
    HostId: &str,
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
    Models.push(Arc::new(ArmillaryDrivers::Native::ArmillaryDriver {
        HostId: HostId.into(),
        Transport: Transport.clone(),
        Responses: Responses.clone(),
    }));
    Models.extend(ModelDrivers);
    let Driver = Arc::new(ModelDrivers::New(Transport, Models)?);
    Ok(ModelResources {
        Credentials,
        Driver,
    })
}

fn AssembleSessionTools(
    Config: &HostConfig,
    Store: &Store,
    CapabilityTools: Arc<CapabilityRouting::CapabilityTools>,
    Jobs: Option<Arc<JobManager>>,
    Links: &Links,
) -> Result<Arc<Agents::AgentTools>> {
    let Tools = CapabilityTools;
    let Tools = Arc::new(Jobs::JobTools { Inner: Tools, Jobs });
    if Tools
        .Describe()
        .iter()
        .any(|Spec| Spec.Name == ArmillaryServerPorts::Clock::ToolName)
    {
        return Err(Fault::New(
            "Tool.Duplicate",
            "Another tool is named GetCurrentTime",
        ));
    }
    let Tools = Arc::new(Crons::CronTools {
        Inner: Tools,
        Store: Store.clone(),
        Config: Config.SessionCron.clone(),
        HostZone: ArmillaryServerPorts::Clock::HostZone(Config.TimeZone.as_deref())?,
    });
    let Tools = Arc::new(Skills::SkillTools::New(Tools, &Config.ToolDescriptions)?);
    let Tools = Arc::new(RetrievalTools::RetrievalTools::New(
        Tools,
        &Config.ToolDescriptions,
        Links.Memory.clone(),
    )?);
    let Tools = Arc::new(Memory::MemoryTools::New(
        Tools,
        Config.ToolDescriptions.clone(),
    )?);
    let Tools = Arc::new(Agents::AgentTools::New(
        Tools,
        Config.ToolDescriptions.clone(),
        Links.Host.clone(),
    )?);
    Ok(Tools)
}
