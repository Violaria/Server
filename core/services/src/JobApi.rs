use crate::*;
pub(crate) mod ExecutionEntry;

pub struct JobService {
    Store: Store,
    Manager: Option<Arc<JobManager>>,
    Workflows: Arc<Workflows::Workflows>,
    Shutdown: CancellationToken,
    Identity: Arc<IdentityService>,
    Configuration: Arc<ConfigurationService>,
    Sessions: Arc<SessionService>,
}

impl JobService {
    pub async fn Jobs(
        &self,
        Caller: &Caller,
        Session: &str,
        Before: Option<u64>,
    ) -> Result<JobList> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Jobs(Session, Before).await
    }
    pub async fn Job(&self, Caller: &Caller, Session: &str, Id: &str) -> Result<JobView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Job(Session, Id).await
    }
    pub async fn JobOutput(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        After: u64,
    ) -> Result<JobOutputPage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.JobOutput(Session, Id, After).await
    }
    pub async fn CancelJob(&self, Caller: &Caller, Session: &str, Id: &str) -> Result<JobView> {
        self.Identity.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            if let Some(Jobs) = &self.Manager {
                Jobs.Cancel(Session, Id).await
            } else {
                self.Store.RequestJobCancel(Session, Id).await
            }
        })
        .await
    }
    pub async fn ObserveJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        After: u64,
    ) -> Result<JobObservation> {
        if !Caller.HasScope(&Scope::SessionsRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Session read scope is required",
            ));
        }
        self.Identity.Reach(Caller, Session).await?;
        self.Manager
            .as_ref()
            .ok_or_else(|| Fault::New("Job.Disabled", "Jobs are not configured"))?
            .Observe(Session, Id, &After.to_string())
            .await
    }
    pub async fn InteractJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        Request: &JobInteractionRequest,
    ) -> Result<JobInteractionReceipt> {
        if !Caller.HasScope(&Scope::JobsInteract) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Job interaction scope is required",
            ));
        }
        self.Identity.Reach(Caller, Session).await?;
        let Jobs = self
            .Manager
            .as_ref()
            .ok_or_else(|| Fault::New("Job.Disabled", "Jobs are not configured"))?;
        let Preview = Jobs.PrepareInteraction(Session, Id, Request).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            Jobs.InteractPrepared(
                Session,
                Id,
                &format!("operator:{}", Caller.Owner()),
                Request,
                &Preview,
            )
            .await
        })
        .await
    }
    pub async fn WorkflowActivities(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Path: &str,
        After: u64,
    ) -> Result<WorkflowActivityPage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store
            .WorkflowActivities(Session, Job, Path, After)
            .await
    }
    pub fn WorkflowNodes(&self) -> WorkflowNodeList {
        self.Workflows.Registry.Manifests()
    }
    pub async fn CheckWorkflow(
        &self,
        Caller: &Caller,
        Request: &WorkflowCheckRequest,
    ) -> Result<WorkflowCheckResult> {
        if !Caller.HasScope(&Scope::ConfigurationRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Configuration read scope is required",
            ));
        }
        crate::Api::ValidateInput("WorkflowCheckRequest", Request)?;
        let Registry = &self.Workflows.Registry;
        if let Some(Session) = &Request.SessionId {
            if !Caller.HasScope(&Scope::SessionsRead) {
                return Err(Fault::New(
                    "Auth.ScopeMissing",
                    "Session read scope is required",
                ));
            }
            self.Identity.Reach(Caller, Session).await?;
            let Snapshot = self.Store.SessionSnapshot(Session).await?;
            Registry.Plan(&Request.Definition, &Snapshot)?;
        } else {
            Registry.Validate(&Request.Definition, None)?;
        }
        let Nodes = Request
            .Definition
            .Nodes
            .iter()
            .map(|Node| Ok((Node.Id.clone(), Registry.Resolve(Node)?)))
            .collect::<Result<_>>()?;
        Ok(WorkflowCheckResult { Nodes })
    }
    pub async fn SignalWorkflow(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Request: &WorkflowSignalRequest,
    ) -> Result<WorkflowWait> {
        self.Identity.Reach(Caller, Session).await?;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.SignalWorkflow(Session, Job, Request).await
        })
        .await
    }
    pub async fn ResumeWorkflow(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
    ) -> Result<JobView> {
        self.Identity.Reach(Caller, Session).await?;
        let _Command = self.Sessions.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Manager
                .as_ref()
                .ok_or_else(|| Fault::New("Workflow.Disabled", "Workflow Jobs are not configured"))?
                .Resume(Session, Id)
                .await
        })
        .await
    }
    /// Probe an instance on an operator's request.

    pub(super) fn New(
        Resources: &Resources,
        Identity: Arc<IdentityService>,
        Configuration: Arc<ConfigurationService>,
        Sessions: Arc<SessionService>,
        Manager: Option<Arc<JobManager>>,
        Workflows: Arc<Workflows::Workflows>,
    ) -> Self {
        Self {
            Store: Resources.Store.clone(),
            Manager,
            Workflows,
            Shutdown: Resources.Shutdown.clone(),
            Identity,
            Configuration,
            Sessions,
        }
    }
    pub(crate) fn Manager(&self) -> Option<&Arc<JobManager>> {
        self.Manager.as_ref()
    }
}
