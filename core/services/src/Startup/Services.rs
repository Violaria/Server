//! The service graph is constructed synchronously, before recovery has access to it.
use super::*;

pub(super) fn Compose(
    Resources: Resources,
    DataLock: std::fs::File,
    Dependencies: Dependencies,
    Executors: Executors,
    SandboxEnrollment: Option<ArmillaryServerPorts::Sandboxes::Enrollment>,
    SandboxRecovery: Vec<SandboxRecovery>,
    ProvidedMemoryIndex: Option<
        Arc<dyn ArmillaryServerPorts::MemoryIndexContracts::MemoryIndexEngine>,
    >,
) -> Arc<ServerCore> {
    let Store = &Resources.Store;
    let Shutdown = &Resources.Shutdown;
    let Dependencies {
        Sources,
        Identity,
        Folders,
        Worktrees,
        Accounting,
        Inference,
        Credentials,
        Mcp,
        Notes,
    } = Dependencies;
    let Configuration = Arc::new(ConfigurationService::New(
        Store.clone(),
        Identity.clone(),
        Resources.HostId.clone(),
        Resources.Config.DataDir.clone(),
        Sources.clone(),
    ));
    let Configuration::Sources {
        Driver,
        Tools,
        Capabilities,
        Research,
        Hooks,
        Workflows,
        ..
    } = Sources;
    let Runtime = Runtime {
        Model: Inference.clone(),
        Tools: Tools.clone(),
        Hooks: Hooks::ScopedHooks::Runs(Hooks.clone()),
    };
    let Sessions = Arc::new(SessionService::New(
        Store.clone(),
        Identity.clone(),
        Configuration.clone(),
        Shutdown.clone(),
    ));
    let Approvals = ApprovalService::New(Store.clone(), Identity.clone(), Tools.Jobs.clone());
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
        Tools.Jobs.as_ref().map(|Jobs| Jobs.PhoneChanges.clone()),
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
    let JobApi = JobService::New(
        &Resources,
        Identity.clone(),
        Configuration.clone(),
        Sessions.clone(),
        Tools.Jobs.clone(),
        Workflows,
    );
    let Tooling = ToolService::New(
        Store.clone(),
        Identity.clone(),
        Research,
        Hooks,
        Tools,
        Capabilities,
        Mcp,
    );
    Arc::new(ServerCore {
        SandboxBindings: SandboxRecovery,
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
        Config: (*Resources.Config).clone(),
        Store: Resources.Store,
        HostId: Resources.HostId,
        Runtime,
        Executors,
        RecoveryWake: Arc::default(),
        Voices: Default::default(),
        Tasks: Resources.Tasks,
        _StopOnDrop: Shutdown.clone().drop_guard(),
        Shutdown: Resources.Shutdown,
        Triggers: Default::default(),
        _DataLock: DataLock,
    })
}
