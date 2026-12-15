use crate::*;
pub(crate) mod Folders;
mod PhoneHandoff;
pub(crate) mod Shells;
pub(crate) mod Transfers;
pub(crate) mod Worktrees;

pub struct WorkspaceService {
    PhoneChanges: Option<Arc<Jobs::Phones::Changes>>,
    Store: Store,
    Identity: Arc<IdentityService>,
    Configuration: Arc<ConfigurationService>,
    Sessions: Arc<SessionService>,
    Config: Arc<HostConfig>,
    HostId: String,
    Shutdown: CancellationToken,
    Bridges: Transfers::Bridges,
    /// One gate for quota checks, staging and receipts across both listeners.
    TransferGate: Mutex<()>,
    pub(crate) Folders: Folders::Devices,
    Worktrees: Option<Arc<Worktrees::Worktrees>>,
}

impl WorkspaceService {
    pub fn Workspaces(&self) -> Vec<String> {
        self.Config.Workspaces.keys().cloned().collect()
    }

    pub(super) fn New(
        Resources: &Resources,
        Identity: Arc<IdentityService>,
        Configuration: Arc<ConfigurationService>,
        Sessions: Arc<SessionService>,
        Folders: Folders::Devices,
        Worktrees: Option<Arc<Worktrees::Worktrees>>,
        PhoneChanges: Option<Arc<Jobs::Phones::Changes>>,
    ) -> Self {
        Self {
            Store: Resources.Store.clone(),
            PhoneChanges,
            Identity,
            Configuration,
            Sessions,
            Config: Resources.Config.clone(),
            HostId: Resources.HostId.clone(),
            Shutdown: Resources.Shutdown.clone(),
            Bridges: Default::default(),
            TransferGate: Mutex::new(()),
            Folders,
            Worktrees,
        }
    }
    pub(crate) fn ManagesWorktrees(&self) -> bool {
        self.Worktrees.is_some()
    }
}
