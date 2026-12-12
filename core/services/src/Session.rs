use crate::*;
mod Admission;
pub(crate) mod AnonymousSessions;
pub(crate) mod Attention;
pub(crate) use Admission::{RunResources, Selection};
mod Branch;
pub(crate) use Branch::BranchId;
mod History;
mod Lifecycle;
mod Locks;
pub(crate) use Lifecycle::{SessionResources, UnavailableRecipe};
mod Ownership;
mod Queue;
pub(crate) mod TaskMemoService;

pub struct SessionService {
    Store: Store,
    Identity: Arc<IdentityService>,
    Configuration: Arc<ConfigurationService>,
    Shutdown: CancellationToken,
    Commands: Locks::SessionLocks,
    Controls: Mutex<BTreeMap<String, (String, Arc<Control>)>>,
    AgentControls: Mutex<BTreeMap<String, (String, Arc<Control>)>>,
    InputWake: Arc<tokio::sync::Notify>,
    AgentWake: Arc<tokio::sync::Notify>,
    AnonymousLeases: AnonymousSessions::Leases,
}
impl SessionService {
    pub(super) fn New(
        Store: Store,
        Identity: Arc<IdentityService>,
        Configuration: Arc<ConfigurationService>,
        Shutdown: CancellationToken,
    ) -> Self {
        Self {
            Store,
            Identity,
            Configuration,
            Shutdown,
            Commands: Default::default(),
            Controls: Default::default(),
            AgentControls: Default::default(),
            InputWake: Default::default(),
            AgentWake: Default::default(),
            AnonymousLeases: Default::default(),
        }
    }
    pub(crate) async fn Lock(&self, Session: &str) -> Locks::SessionGuard<'_> {
        self.Commands.Lock(Session).await
    }
    pub(crate) fn WakeInputs(&self) {
        self.InputWake.notify_one();
    }
    pub(crate) fn InputSignal(&self) -> Arc<tokio::sync::Notify> {
        self.InputWake.clone()
    }
    pub(crate) fn AgentSignal(&self) -> Arc<tokio::sync::Notify> {
        self.AgentWake.clone()
    }
}
