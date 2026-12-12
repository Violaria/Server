use crate::*;
pub(crate) mod MemoryApi;
pub(crate) mod MemoryCapture;
pub(crate) mod MemoryEmbedding;
pub(crate) mod MemoryFederation;
pub(crate) mod MemoryIndexMaintenance;
pub(crate) mod MemoryMaintenance;
pub(crate) mod MemoryOperations;
pub(crate) mod MemoryQuery;
pub(crate) mod Notes;
pub(crate) mod Pages;
pub(crate) mod Repos;
pub(crate) mod SourceContext;

pub struct MemoryService {
    pub(crate) Store: Store,
    Identity: Arc<IdentityService>,
    Configuration: Arc<ConfigurationService>,
    Config: Arc<HostConfig>,
    Driver: Arc<ModelDrivers>,
    Capabilities: Arc<Capabilities>,
    HostId: String,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
    Notes: Arc<Notes::Notes>,
    MemoryContributions: Mutex<BTreeMap<String, MemoryFederation::ContributionBuffer>>,
    MemoryIndex: tokio::sync::OnceCell<
        Arc<dyn ArmillaryServerPorts::MemoryIndexContracts::MemoryIndexEngine>,
    >,
    ProvidedMemoryIndex:
        Option<Arc<dyn ArmillaryServerPorts::MemoryIndexContracts::MemoryIndexEngine>>,
    MemoryVerified: Mutex<std::collections::BTreeSet<String>>,
}

impl MemoryService {
    pub(super) fn New(
        Resources: &Resources,
        Identity: Arc<IdentityService>,
        Configuration: Arc<ConfigurationService>,
        Capabilities: Arc<Capabilities>,
        Driver: Arc<ModelDrivers>,
        Notes: Arc<Notes::Notes>,
        ProvidedMemoryIndex: Option<
            Arc<dyn ArmillaryServerPorts::MemoryIndexContracts::MemoryIndexEngine>,
        >,
    ) -> Arc<Self> {
        let Service = Arc::new(Self {
            Store: Resources.Store.clone(),
            Identity,
            Configuration,
            Capabilities,
            Driver,
            Config: Resources.Config.clone(),
            HostId: Resources.HostId.clone(),
            Tasks: Resources.Tasks.clone(),
            Shutdown: Resources.Shutdown.clone(),
            Notes: Notes.clone(),
            ProvidedMemoryIndex,
            MemoryIndex: Default::default(),
            MemoryVerified: Default::default(),
            MemoryContributions: Default::default(),
        });
        let _ = Notes.Memory.set(Arc::downgrade(&Service));
        Service
    }
    pub(crate) async fn DiscardContributions(&self, Session: &str) {
        self.MemoryContributions
            .lock()
            .await
            .retain(|_, Entry| Entry.Session != Session);
    }
    pub(crate) async fn FinishContributions(&self, RunId: &str) {
        let mut Buffers = self.MemoryContributions.lock().await;
        crate::Supervision::Settled(
            "Finishing memory contributions",
            self.Store.FinishMemoryContributions(RunId).await,
        );
        Buffers.retain(|_, Buffer| Buffer.Run.as_deref() != Some(RunId));
    }
    pub(crate) async fn ClearContributions(&self) {
        self.MemoryContributions.lock().await.clear();
    }
}
impl MemoryService {
    pub async fn CollectResearchPage(
        &self,
        Caller: &Caller,
        Request: ResearchCollectRequest,
    ) -> Result<ResearchCollectReceipt> {
        ValidateDocument("ResearchCollectRequest", &json!(Request))
            .map_err(|Error| Fault::New("Research.Collection", Error))?;
        let Session = self.Identity.Reach(Caller, &Request.SessionId).await?;
        let Archive = self
            .MemoryArchiveConfig(&Request.Archive, &Session.WorkspaceId)
            .await?;
        self.Store
            .CollectResearchPage(&Archive, &Session.WorkspaceId, &Request)
            .await
    }
}
