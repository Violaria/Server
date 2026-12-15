use crate::*;
pub(crate) mod CachedContents;
mod Exchange;
pub(crate) mod GatewayManagement;
pub(crate) mod ModelCalls;
mod ModelChange;
pub(crate) mod Probes;
pub(crate) mod RemoteCleanup;

pub struct GatewayService {
    Store: Store,
    Configuration: Arc<ConfigurationService>,
    Accounting: Arc<AccountingService>,
    Driver: Arc<ModelDrivers>,
    Inference: Arc<Inference::GovernedModel>,
    pub(crate) Capabilities: Arc<Capabilities>,
    Credentials: Arc<ArmillaryStore::CredentialVault>,
    Config: Arc<HostConfig>,
    Feed: ArmillaryDrivers::Exchange::ExchangeFeed,
    CallControls: Mutex<BTreeMap<String, ModelCalls::RunningCall>>,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
}

impl GatewayService {
    pub async fn Probe(&self, Id: &str, Revision: u64) -> Result<Value> {
        self.ProbeVersion(Id, Revision, true).await
    }
    pub(crate) async fn ProbeVersion(
        &self,
        Id: &str,
        Revision: u64,
        Manual: bool,
    ) -> Result<Value> {
        let Instance: BackendInstance =
            serde_json::from_value(self.Configuration.Config("Instances", Id, Revision).await?)
                .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))?;
        self.ProbeInstance(&Instance, Manual).await
    }

    pub(super) fn New(
        Resources: &Resources,
        Configuration: Arc<ConfigurationService>,
        Accounting: Arc<AccountingService>,
        Driver: Arc<ModelDrivers>,
        Inference: Arc<Inference::GovernedModel>,
        Capabilities: Arc<Capabilities>,
        Credentials: Arc<ArmillaryStore::CredentialVault>,
    ) -> Self {
        Self {
            Store: Resources.Store.clone(),
            Configuration,
            Accounting,
            Driver,
            Inference,
            Capabilities,
            Credentials,
            Config: Resources.Config.clone(),
            Tasks: Resources.Tasks.clone(),
            Shutdown: Resources.Shutdown.clone(),
            Feed: Default::default(),
            CallControls: Default::default(),
        }
    }
    pub(crate) fn ModelsDriver(&self) -> &Arc<ModelDrivers> {
        &self.Driver
    }
    pub(crate) fn Inference(&self) -> &Arc<Inference::GovernedModel> {
        &self.Inference
    }
}
