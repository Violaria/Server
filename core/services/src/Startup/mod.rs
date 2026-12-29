//! Construction is private so every caller enters through the same recovery path.
use crate::*;
use ArmillaryServerPorts::Orchestration::{BackgroundServices, Executors};
mod Directory;
mod Execution;
mod Services;
use Directory::DataDirectory;
pub use Directory::ReadHostId;
use Execution::Dependencies;

/// A link never owns its target. Only startup can bind it.
pub(crate) struct ServiceLink<T>(std::sync::OnceLock<std::sync::Weak<T>>);

impl<T> ServiceLink<T> {
    fn New() -> Arc<Self> {
        Arc::new(Self(std::sync::OnceLock::new()))
    }

    pub(crate) fn Resolve(&self) -> Option<Arc<T>> {
        self.0.get().and_then(std::sync::Weak::upgrade)
    }
}

struct Links {
    Host: Arc<ServiceLink<ServerCore>>,
    Memory: Arc<ServiceLink<MemoryService>>,
}

impl Links {
    fn New() -> Self {
        Self {
            Host: ServiceLink::New(),
            Memory: ServiceLink::New(),
        }
    }

    // Only this consuming method can initialize the two fresh cells.
    fn Bind(self, Host: &Arc<ServerCore>) {
        self.Memory
            .0
            .set(Arc::downgrade(&Host.Memory))
            .expect("fresh memory link");
        self.Host
            .0
            .set(Arc::downgrade(Host))
            .expect("fresh Host link");
    }
}

impl ServerCore {
    /// Opens the one Host of a data directory with the caller's extensions.
    pub async fn Open(Config: HostConfig, Extensions: HostExtensions) -> Result<Arc<Self>> {
        let Pending = Pending::Assemble(Config, Extensions).await?;
        Ok(Pending.Recover().await?.Start())
    }
}

struct Pending {
    Host: Arc<ServerCore>,
    Background: BackgroundServices,
}

impl Pending {
    async fn Assemble(Config: HostConfig, Extensions: HostExtensions) -> Result<Self> {
        let HostExtensions {
            SandboxEnrollment,
            SandboxRecovery,
            Executors,
            mut Background,
            SearchProviders,
            ModelDrivers,
            CapabilityDrivers,
            WorkflowNodes,
            MemoryIndex: ProvidedMemoryIndex,
        } = Extensions;
        Config.Validate()?;
        let Research = Arc::new(Research::Research::New(&Config, SearchProviders)?);
        let Directory = DataDirectory::Open(&Config.DataDir).await?;
        if let Some(Timers) = &Config.SessionCron {
            Executors.Schedule.SessionCrons(
                &mut Background,
                WakeTimers::Period(Config.Intervals.SessionCronMs),
                Arc::new(Crons::SessionCrons(
                    Directory.Store.clone(),
                    Timers.AllowedRecipes.clone(),
                )),
            )?;
        }
        let HostId = Directory::PersistentId(&Config.DataDir).await?;
        let Links = Links::New();
        let Inputs = Execution::Inputs {
            Research,
            ModelDrivers,
            CapabilityDrivers,
            WorkflowNodes,
        };
        let Resources = Resources {
            Store: Directory.Store,
            Config: Arc::new(Config),
            HostId,
            Tasks: TaskTracker::new(),
            Shutdown: CancellationToken::new(),
        };
        let Dependencies = Dependencies::Build(
            &Resources,
            Inputs,
            Executors.Workflows.clone(),
            SandboxEnrollment.as_ref(),
            &Links,
        )
        .await?;
        let Host = Services::Compose(
            Resources,
            Directory.Lock,
            Dependencies,
            Executors,
            SandboxEnrollment,
            SandboxRecovery,
            ProvidedMemoryIndex,
        );
        Links.Bind(&Host);
        Host.Memory
            .RegisterMaintenance(Host.Executors.Schedule.as_ref(), &mut Background)
            .await?;
        Ok(Self { Host, Background })
    }

    async fn Recover(self) -> Result<Recovered> {
        let Self { Host, Background } = self;
        Host.Store
            .Recover()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Recovery"))?;
        Sandboxes::Recover(&Host, Host.SandboxBindings.clone())
            .await
            .map_err(|Error| Error.Param("StartupPhase", "SandboxRecovery"))?;
        Host.Workspace
            .RecoverWorktrees()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Worktrees"))?;
        if let Some(Jobs) = Host.Jobs.Manager() {
            Jobs.RecoverBindings().await?;
        }
        Host.RecoverAnonymousSessions()
            .await
            .map_err(|Error| Error.Param("StartupPhase", "AnonymousSessions"))?;
        Ok(Recovered { Host, Background })
    }
}

struct Recovered {
    Host: Arc<ServerCore>,
    Background: BackgroundServices,
}

impl Recovered {
    fn Start(self) -> Arc<ServerCore> {
        let Self { Host, Background } = self;
        Host.StartAnonymousSweep();
        if let Some(Jobs) = Host.Jobs.Manager() {
            Jobs.StartWakeups(WakeTimers::Period(Host.Config.Intervals.WorkflowWakeMs));
        }
        Host.StartAgentDispatch();
        Host.StartRemoteRecovery();
        Host.Gateway.StartRemoteCleanup();
        Host.StartInputDispatch();
        Background::Start(Background, &Host.Tasks, &Host.Shutdown);
        Host.Memory.StartMemoryQueries();
        Host.Memory.StartNotes();
        Host.Memory.StartPages();
        Host.Memory.StartRepos();
        Host.Gateway.StartProbes();
        Host.Gateway.StartExchangeRefresh();
        Host.Memory.StartContributionExpiry();
        Host.Gateway.ResumeModelCalls();
        Sandboxes::Watch(&Host);
        Host
    }
}
