//! Session-owned scheduling; executor adapters never own detached tasks.
use crate::*;
use ArmillaryServerPorts::JobRegistration::{DeviceOperation, WorkflowPlanner};
use ArmillaryServerPorts::{Digest, EventSink, JobExecutor, JobOutput, JobPreview, ToolSpec};
use ArmillaryServerPorts::{ExecutionClass, JobAdmissionPolicy};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
pub(crate) mod Allowance;
mod Interactions;
pub(crate) mod Phones;
mod Screens;
use JobAdmissionPolicy::{Admission, Decision, Grant, Limits};
pub use Phones::PhoneReadoutGrant;

const ExecutorSettlementSeconds: u64 = 3;
/// How often a Job waiting for a workspace held outside the Jobs of this Host
/// (a foreground tool or another process) tries again.
const AdmissionRetry: Duration = Duration::from_secs(1);

fn ExecutionSeconds(Plan: &JobPlan, Binding: Option<&JobBinding>) -> u64 {
    match Binding {
        Some(Binding) => Binding
            .ExpiresAt
            .saturating_sub(chrono::Utc::now().timestamp_millis().max(0) as u64)
            .div_ceil(1000),
        None => Plan.TimeoutSeconds,
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobConfig {
    pub MaxConcurrent: usize,
    pub MaxActivePerSession: u64,
    /// Running Jobs per Session; at most `maxConcurrent`, which is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub MaxRunningPerSession: Option<usize>,
    /// Running Jobs per Principal; at most `maxConcurrent`, which is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub MaxRunningPerPrincipal: Option<usize>,
    pub Descriptions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub CapabilityDescription: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub WorkflowDescription: Option<String>,
    /// What StartJob says about remote commands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub DeviceDescription: Option<String>,
    /// What StartJob says about transfers between devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub TransferDescription: Option<String>,
    /// The description of ListDevices; without one Sessions have no such tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ListDevicesDescription: Option<String>,
    /// Phone inventory is opt-in even when remote commands are enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ListPhonesDescription: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub PhoneReadouts: Vec<PhoneReadoutGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Terminal: Option<ArmillaryTools::Pty::TerminalConfig>,
}
impl JobConfig {
    fn Validate(&self) -> Result<Limits> {
        let Limits = Limits::FromConfig(
            self.MaxConcurrent,
            self.MaxActivePerSession,
            self.MaxRunningPerSession,
            self.MaxRunningPerPrincipal,
        )?;
        if self.PhoneReadouts.iter().any(|Grant| !Grant.Valid())
            || self.Descriptions.len() != 3
            || self.Terminal.as_ref().is_some_and(|Terminal| {
                Terminal.InteractionDescription.trim().is_empty()
                    || Terminal.InteractionDescription.len() > crate::Limits::DescriptionBytes
            })
            || self
                .CapabilityDescription
                .as_ref()
                .is_some_and(|Description| {
                    Description.trim().is_empty()
                        || Description.len() > crate::Limits::DescriptionBytes
                })
            || [
                &self.DeviceDescription,
                &self.TransferDescription,
                &self.ListDevicesDescription,
                &self.ListPhonesDescription,
            ]
            .into_iter()
            .flatten()
            .any(|Description| {
                Description.trim().is_empty() || Description.len() > crate::Limits::DescriptionBytes
            })
            || self
                .WorkflowDescription
                .as_ref()
                .is_some_and(|Description| {
                    Description.trim().is_empty()
                        || Description.len() > crate::Limits::DescriptionBytes
                })
            || ["StartJob", "GetJob", "CancelJob"].iter().any(|Name| {
                self.Descriptions
                    .get(*Name)
                    .is_none_or(|Description| Description.trim().is_empty())
            })
        {
            return Err(Fault::New(
                "Job.Config",
                "Jobs require explicit StartJob/GetJob/CancelJob descriptions and valid adapter descriptions",
            ));
        }
        Ok(Limits)
    }
}
struct Registered {
    Class: ExecutionClass,
    Device: Option<DeviceOperation>,
    Executor: Arc<dyn JobExecutor>,
    Validator: jsonschema::Validator,
}
/// Select a direct workflow entry only when its planner has been registered.
/// Other workflow executors can still be addressed by kind through StartJob.
pub(super) fn WorkflowExecutor(
    Manager: Option<&JobManager>,
) -> Result<(&str, &dyn WorkflowPlanner)> {
    let Planner = Manager.and_then(|Manager| {
        let Kind = Manager.DirectWorkflow.as_deref()?;
        let Entry = Manager.Registry.get(Kind)?;
        Some((Kind, Entry.Executor.WorkflowPlanner()?))
    });
    Planner.ok_or_else(|| {
        Fault::New(
            "Workflow.SubmissionRejected",
            "No workflow planner is registered",
        )
    })
}

pub struct JobManager {
    Phones: Phones::Manager,
    Screens: Screens::Manager,
    Clock: Allowance::Clock,
    pub(crate) PhoneChanges: Arc<Phones::Changes>,
    Identity: Option<Arc<IdentityService>>,
    Store: Store,
    Config: JobConfig,
    Registry: BTreeMap<String, Registered>,
    DirectWorkflow: Option<String>,
    Admission: Arc<Admission>,
    Permits: Mutex<BTreeMap<String, (Grant, Option<ArmillaryServerPorts::JobResourceHold>)>>,
    Controls: Mutex<BTreeMap<String, Arc<Control>>>,
    Gate: Mutex<()>,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
    /// Wakes the adoption retry for unresolved bound Jobs.
    Readopt: tokio::sync::Notify,
}
/// Between two adoption attempts for unresolved bound Jobs.
const ReadoptionPeriod: Duration = Duration::from_secs(10);
impl JobManager {
    /// Wakes parked workflows. Timers and deadlines are read every `every`; a
    /// delivered signal is a step change and wakes its workflow at once.
    pub fn StartWakeups(self: &Arc<Self>, Every: Duration) {
        let Manager = self.clone();
        self.Tasks.spawn(async move {
            let mut Steps = match Manager.Store.Subscribe(Topic::WorkflowSteps).await {
                Ok(Steps) => Steps,
                Err(Error) => {
                    eprintln!("Workflow wakeup scan failed: {}", Error.Code);
                    return;
                }
            };
            let mut Ticks = tokio::time::interval(Every);
            Ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;
                    _=Manager.Shutdown.cancelled()=>break,
                    _=Ticks.tick()=>{}
                    _=Steps.Changed()=>{}
                }
                if let Err(Error) = Manager.WakeDue().await {
                    eprintln!("Workflow wakeup scan failed: {}", Error.Code);
                }
            }
        });
    }
    async fn WakeDue(self: &Arc<Self>) -> Result<()> {
        let _Gate = self.Gate.lock().await;
        if self.Shutdown.is_cancelled() {
            return Ok(());
        }
        for Row in self.Store.DueWorkflows().await? {
            // Each workflow is decided alone: one unreadable record leaves the
            // others due, and is reported again by the next scan.
            let Woken = match &Row.Record {
                Ok(Summary) => self.Wake(Summary).await,
                Err(Error) => Err(Error.clone()),
            };
            if let Err(Error) = Woken {
                eprintln!("Workflow {} wakeup failed: {}", Row.Key, Error.Code);
            }
        }
        Ok(())
    }
    async fn Wake(self: &Arc<Self>, Summary: &JobSummary) -> Result<()> {
        if self.Controls.lock().await.contains_key(&Summary.Id) {
            return Ok(());
        }
        let Job = self.Store.Job(&Summary.SessionId, &Summary.Id).await?;
        let Owner = self.Store.Session(&Summary.SessionId).await?;
        let Context = SessionContext {
            WorktreeId: Owner.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Summary.SessionId.clone(),
            RunId: Summary.RunId.clone(),
            WorkspaceId: Owner.WorkspaceId,
            Snapshot: self.Store.RunSnapshot(&Summary.RunId).await?,
            Control: Arc::new(Control::default()),
        };
        let Checked = async {
            self.Store
                .WorkflowSecondsRemaining(
                    &Summary.SessionId,
                    &Summary.Id,
                    Job.Preview.Job.TimeoutSeconds,
                )
                .await?;
            let Entry = self.Registered(&Job.Preview.Job.Kind, &Job.Preview.Job.Input)?;
            if Entry
                .Executor
                .Prepare(&Context, &Job.Preview.Job.Input)
                .await?
                != Job.Preview.Job
            {
                return Err(Fault::New(
                    "Workflow.PlanChanged",
                    "Approved workflow dependencies changed",
                ));
            }
            Ok(())
        }
        .await;
        match Checked {
            Ok(()) => {}
            // A storage fault decides nothing about the wait: it stays parked.
            Err(Error) if crate::Supervision::StorageFault(&Error) => return Err(Error),
            Err(Error) => {
                self.Store
                    .FinishJob(
                        &Summary.SessionId,
                        &Summary.Id,
                        JobState::Failed,
                        None,
                        Some(&Error),
                    )
                    .await?;
                return Ok(());
            }
        }
        match self
            .Store
            .QueueWorkflowWakeup(&Summary.SessionId, &Summary.Id)
            .await
        {
            Ok(Queued) => {
                self.Schedule(Context, Queued, ExecutionClass::Workflow)
                    .await
            }
            Err(Error) if Error.Code == "Workflow.WakeupState" => {}
            Err(Error) => return Err(Error),
        }
        Ok(())
    }
    pub fn New(
        Store: Store,
        Config: JobConfig,
        Executors: Vec<Arc<dyn JobExecutor>>,
    ) -> Result<Arc<Self>> {
        Self::WithIdentity(Store, Config, Executors, None)
    }
    fn WithIdentity(
        Store: Store,
        Config: JobConfig,
        Executors: Vec<Arc<dyn JobExecutor>>,
        Devices: Option<crate::Folders::Devices>,
    ) -> Result<Arc<Self>> {
        let Limits = Config.Validate()?;
        let mut Registry = BTreeMap::new();
        let mut DirectWorkflow = None;
        for Executor in Executors {
            let Spec = Executor.Specification();
            let Class = Executor.RegisteredClass();
            if Executor.WorkflowPlanner().is_some() {
                if Class != ExecutionClass::Workflow {
                    return Err(Fault::New(
                        "Job.Executor",
                        "A workflow planner requires the Workflow class",
                    ));
                }
                if DirectWorkflow.replace(Spec.Kind.clone()).is_some() {
                    return Err(Fault::New(
                        "Job.ExecutorDuplicate",
                        "Multiple direct workflow planners",
                    ));
                }
            }
            if Spec.Kind.is_empty()
                || Spec.Kind.len() > 128
                || Spec.ImplementationDigest.is_empty()
                || Spec.ImplementationDigest.len() > 256
            {
                return Err(Fault::New("Job.Executor", "Invalid executor identity"));
            }
            let Validator = jsonschema::validator_for(&Spec.InputSchema)
                .map_err(|Error| Fault::New("Job.ExecutorSchema", Error.to_string()))?;
            if Registry
                .insert(
                    Spec.Kind,
                    Registered {
                        Class,
                        Device: Executor.DeviceOperation(),
                        Executor,
                        Validator,
                    },
                )
                .is_some()
            {
                return Err(Fault::New("Job.ExecutorDuplicate", "Duplicate job kind"));
            }
        }
        if Registry.is_empty() {
            return Err(Fault::New(
                "Job.ExecutorMissing",
                "Jobs require at least one executor",
            ));
        }
        Ok(Arc::new(Self {
            Phones: Phones::Manager::New(Store.clone()),
            Store,
            Identity: Devices.as_ref().map(|Value| Value.Identity.clone()),
            Screens: Screens::Manager::New(Devices),
            Clock: Default::default(),
            PhoneChanges: Arc::default(),
            Admission: Admission::New(Limits),
            Permits: Mutex::new(BTreeMap::new()),
            Config,
            Registry,
            DirectWorkflow,
            Controls: Mutex::new(BTreeMap::new()),
            Gate: Mutex::new(()),
            Tasks: TaskTracker::new(),
            Shutdown: CancellationToken::new(),
            Readopt: tokio::sync::Notify::new(),
        }))
    }
    fn Registered(&self, Kind: &str, Input: &Value) -> Result<&Registered> {
        let Entry = self
            .Registry
            .get(Kind)
            .ok_or_else(|| Fault::New("Job.Kind", "Job kind is not registered"))?;
        if ArmillaryServerPorts::StableJson::ToVec(Input)
            .expect("JSON")
            .len()
            > crate::Limits::JobInputBytes
        {
            return Err(Fault::New(
                "Job.InputLimit",
                format!(
                    "Job input exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::JobInputBytes)
                ),
            ));
        }
        Entry
            .Validator
            .validate(Input)
            .map_err(|Error| Fault::New("Job.Input", Error.to_string()))?;
        Ok(Entry)
    }
    async fn CheckSandboxJob(&self, Context: &SessionContext, Entry: &Registered) -> Result<()> {
        let Some(Identity) = self.Identity.as_ref() else {
            return if self.Store.SandboxBound(&Context.SessionId).await? {
                Err(ArmillaryServerPorts::Sandboxes::Unconfirmed())
            } else {
                Ok(())
            };
        };
        if Identity
            .CheckSandboxSnapshot(&Context.SessionId, &Context.Snapshot)
            .await?
        {
            if Entry.Executor.SpecificationFor(&Context.Snapshot).is_none() {
                return Err(ArmillaryServerPorts::Sandboxes::Unconfirmed());
            }
            self.Store.RunDispatchCaller(&Context.RunId).await?;
        }
        Ok(())
    }
    pub async fn Prepare(
        &self,
        Context: &SessionContext,
        Request: &JobSubmitRequest,
    ) -> Result<ToolPreview> {
        let Entry = self.Registered(&Request.Kind, &Request.Input)?;
        self.CheckSandboxJob(Context, Entry).await?;
        let Plan = Entry.Executor.Prepare(Context, &Request.Input).await?;
        let Spec = Entry.Executor.Specification();
        if Plan.Kind != Request.Kind
            || Plan.Input != Request.Input
            || Plan.ExecutorDigest != Spec.ImplementationDigest
        {
            return Err(Fault::New(
                "Job.Plan",
                "Executor returned a different identity or input",
            ));
        }
        let Preview = JobPreview(Plan);
        ArmillaryServerPorts::ValidatePreview(&Preview)?;
        Ok(Preview)
    }
    pub async fn Submit(
        self: &Arc<Self>,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
    ) -> Result<ToolResult> {
        let Manager = self.clone();
        let Context = Context.clone();
        let Call = Call.clone();
        let Preview = Preview.clone();
        self.Tasks
            .spawn(async move { Manager.SubmitOwned(&Context, &Call, &Preview).await })
            .await
            .map_err(|Error| Fault::New("Job.AcceptanceTask", Error.to_string()))?
    }
    async fn SubmitOwned(
        self: &Arc<Self>,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
    ) -> Result<ToolResult> {
        let _Gate = self.Gate.lock().await;
        if self.Shutdown.is_cancelled() || Context.Control.Cancel.is_cancelled() {
            return Err(Fault::New("Job.Stopping", "Job owner is stopping"));
        }
        let Request: JobSubmitRequest = serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Job.Input", Error.to_string()))?;
        let ToolPreview::Job(Prepared) = Preview else {
            return Err(Fault::New(
                "Job.Preview",
                "StartJob requires an approved job preview",
            ));
        };
        ArmillaryServerPorts::ValidatePreview(Preview)?;
        let Entry = self.Registered(&Request.Kind, &Request.Input)?;
        self.CheckSandboxJob(Context, Entry).await?;
        if Prepared.Job.Kind != Request.Kind
            || Prepared.Job.Input != Request.Input
            || Prepared.Job.ExecutorDigest != Entry.Executor.Specification().ImplementationDigest
        {
            return Err(Fault::New(
                "Job.PreviewChanged",
                "Job identity differs from approved input",
            ));
        }
        let (Job, Result, Accepted) = self
            .Store
            .AcceptRegisteredJob(
                Context,
                Call,
                Prepared,
                self.Config.MaxActivePerSession,
                Entry.Class,
            )
            .await?;
        if Accepted {
            self.Schedule(Context.clone(), Job, Entry.Class).await;
        }
        Ok(Result)
    }
    async fn Schedule(
        self: &Arc<Self>,
        mut Context: SessionContext,
        Job: JobView,
        Class: ExecutionClass,
    ) {
        let Control = Arc::new(Control::default());
        self.Controls
            .lock()
            .await
            .insert(Job.Summary.Id.clone(), Control.clone());
        Context.Control = Control;
        let Worker = self.clone();
        let Manager = self.clone();
        let (OwnedContext, OwnedJob) = (Context.clone(), Job.clone());
        crate::Supervision::Supervise(
            &self.Tasks,
            async move { Worker.Execute(&OwnedContext, &OwnedJob, Class).await },
            move |Exit| async move {
                Manager
                    .SettleJob(&Context, &Job, Class, Exit.and_then(|Result| Result))
                    .await;
            },
        );
    }
    /// The Job task has ended. An execution that ended without recording its own
    /// outcome, by fault, deadline or panic, is settled here before the Job
    /// releases its control.
    async fn SettleJob(
        &self,
        Context: &SessionContext,
        Job: &JobView,
        Class: ExecutionClass,
        Result: Result<()>,
    ) {
        let Id = &Job.Summary.Id;
        if let Err(Error) = Result {
            let Workflow = Class == ExecutionClass::Workflow;
            if Workflow
                && let Err(Storage) =
                    crate::Workflows::InterruptRunningSteps(&self.Store, &Context.SessionId, Id)
                        .await
            {
                eprintln!("Workflow {Id} steps could not be settled: {}", Storage.Code);
            }
            let State = if Job.Preview.Job.SideEffect == SideEffect::Reconcile && !Workflow {
                JobState::ReconcileRequired
            } else {
                JobState::Interrupted
            };
            if let Err(Storage) = self
                .Store
                .FinishJob(&Context.SessionId, Id, State, None, Some(&Error))
                .await
            {
                eprintln!("Job {Id} could not be settled: {}", Storage.Code);
            }
        }
        if let Err(Error) = self.ReleaseFinishedPermit(Id).await {
            eprintln!("Job {Id} admission could not be settled: {}", Error.Code);
        }
        self.Controls.lock().await.remove(Id);
        crate::Supervision::Settled(
            "Settling the Session",
            self.Store.SettleSession(&Context.SessionId).await,
        );
    }
    pub(super) async fn ReleaseFinishedPermit(&self, Id: &str) -> Result<()> {
        if !self.Store.HoldsJobPermit(Id).await? {
            self.Permits.lock().await.remove(Id);
        }
        Ok(())
    }
    pub async fn Resume(self: &Arc<Self>, Session: &str, Id: &str) -> Result<JobView> {
        let _Gate = self.Gate.lock().await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New(
                "Workflow.Busy",
                "Workflow owner is stopping or already executing",
            ));
        }
        let Job = self.Store.Job(Session, Id).await?;
        if Job.WorkflowSteps.is_none()
            || !matches!(Job.Summary.State, JobState::Interrupted | JobState::Failed)
            || Job.Summary.CancelRequested
        {
            return Err(Fault::New(
                "Workflow.ResumeState",
                "Only uncancelled interrupted or failed workflows can resume",
            ));
        }
        let View = self.Store.Session(Session).await?;
        let Context = SessionContext {
            WorktreeId: View.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Session.into(),
            RunId: Job.Summary.RunId.clone(),
            WorkspaceId: View.WorkspaceId,
            Snapshot: self.Store.RunSnapshot(&Job.Summary.RunId).await?,
            Control: Arc::new(Control::default()),
        };
        let Entry = self.Registered(&Job.Preview.Job.Kind, &Job.Preview.Job.Input)?;
        if Entry
            .Executor
            .Prepare(&Context, &Job.Preview.Job.Input)
            .await?
            != Job.Preview.Job
        {
            return Err(Fault::New(
                "Workflow.PlanChanged",
                "Approved workflow dependencies changed",
            ));
        }
        self.Store
            .WorkflowSecondsRemaining(Session, Id, Job.Preview.Job.TimeoutSeconds)
            .await?;
        let Limits: BTreeMap<String, u64> = Job
            .Preview
            .Job
            .Prepared
            .pointer("/Composition/StepLimits")
            .ok_or_else(|| Fault::New("Workflow.Plan", "Prepared plan has no step limits"))
            .and_then(|Value| {
                serde_json::from_value(Value.clone())
                    .map_err(|Error| Fault::New("Workflow.Plan", Error.to_string()))
            })?;
        for (Path, Step) in crate::Workflows::LatestSteps(&self.Store, Session, Id).await? {
            let Limit = Limits
                .get(&Path)
                .ok_or_else(|| Fault::New("Workflow.Checkpoint", "Unknown checkpoint path"))?;
            if !matches!(
                Step.State,
                WorkflowStepState::Completed
                    | WorkflowStepState::Skipped
                    | WorkflowStepState::Waiting
            ) && Step.Attempt >= *Limit
            {
                return Err(
                    Fault::New("Workflow.Attempts", "Step attempt budget exhausted")
                        .Param("Node", Path),
                );
            }
        }
        // Durable state/attempt errors take precedence over the brief supervisor
        // cleanup interval after a result commits. Never schedule while it still owns a control.
        if self.Controls.lock().await.contains_key(Id) {
            return Err(Fault::New("Workflow.Busy", "Workflow is already executing"));
        }
        let Queued = self
            .Store
            .QueueWorkflowResume(Session, Id, self.Config.MaxActivePerSession)
            .await?;
        self.Schedule(Context, Queued.clone(), ExecutionClass::Workflow)
            .await;
        Ok(Queued)
    }
    /// A recovered Job is admitted before queued ones; it waits only while a
    /// foreground tool holds its workspace, and at most until its deadline.
    async fn RecoverGrant(
        &self,
        Request: &JobAdmissionPolicy::Request,
        Seconds: u64,
    ) -> Result<Grant> {
        let Wait = async {
            loop {
                if let Some(Grant) = self.Admission.Recover(Request)? {
                    return Ok(Grant);
                }
                tokio::select! {
                    _ = tokio::time::sleep(AdmissionRetry) => {}
                    _ = self.Shutdown.cancelled() => {
                        return Err(Fault::New("Job.Stopping", "Scheduler closed"));
                    }
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(Seconds), Wait)
            .await
            .map_err(|_| {
                Fault::New(
                    "Job.Timeout",
                    "Recovered execution could not obtain its workspace before its deadline",
                )
            })?
    }
    /// Publishes why a queued Job waits when the reason changed; `since` is the
    /// time this reason was first seen.
    async fn Report(
        &self,
        Session: &str,
        Id: &str,
        Wait: JobAdmissionPolicy::Wait,
        Reported: &mut Option<JobAdmission>,
    ) -> Result<()> {
        if Reported.as_ref().is_some_and(|Last| {
            Last.WaitingFor == Wait.WaitingFor
                && Last.Holder == Wait.Holder
                && Last.HolderJobId == Wait.HolderJobId
        }) {
            return Ok(());
        }
        let Reason = JobAdmission {
            WaitingFor: Wait.WaitingFor,
            Since: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            Holder: Wait.Holder,
            HolderJobId: Wait.HolderJobId,
        };
        self.Store
            .SetJobAdmission(Session, Id, Some(&Reason))
            .await?;
        *Reported = Some(Reason);
        Ok(())
    }
    /// Whether the Job's executor reads `error` as the end of its execution.
    fn Ended(&self, Job: &JobView, Error: &Fault) -> bool {
        self.Registry
            .get(&Job.Preview.Job.Kind)
            .is_some_and(|Entry| Entry.Executor.Ended(Error))
    }
    async fn RegisteredForJob(&self, Job: &JobView) -> Result<&Registered> {
        let Entry = self.Registered(&Job.Preview.Job.Kind, &Job.Preview.Job.Input)?;
        let Class = self
            .Store
            .JobClass(&Job.Summary.SessionId, &Job.Summary.Id)
            .await?;
        if Entry.Class != Class {
            return Err(Fault::New(
                "Job.PreviewChanged",
                "Registered executor class differs from the accepted Job",
            ));
        }
        Ok(Entry)
    }
    async fn AwaitAdmission(
        &self,
        Context: &SessionContext,
        Job: &JobView,
        Entry: &Registered,
        Class: ExecutionClass,
    ) -> Result<bool> {
        let Id = &Job.Summary.Id;
        // Whether a queued Job may start is read from its Session, its Run (whose
        // transitions append Session events) and its own record. Subscribed
        // before the first read: a change in between completes the wait.
        let mut OwnerChanges = self
            .Store
            .Subscribe(Topic::Session(Context.SessionId.clone()))
            .await?;
        let mut JobChanges = self.Store.Subscribe(Topic::Jobs).await?;
        let Request = JobAdmissionPolicy::Request {
            Job: Id.clone(),
            Session: Context.SessionId.clone(),
            Principal: self.Store.SessionPrincipal(&Context.SessionId).await?,
            Workspace: Entry.Executor.WorkspaceGate(Context)?,
        };
        let Resource = Entry.Executor.Resource(&Job.Preview.Job)?;
        let mut Ticket = None;
        let mut AdmissionChanges = self.Admission.Subscribe();
        let mut Reported: Option<JobAdmission> = None;
        loop {
            let mut Retry = false;
            let HostStopping = self.Shutdown.is_cancelled()
                || Context
                    .Control
                    .Stopping
                    .load(std::sync::atomic::Ordering::SeqCst);
            match QueuedExit(
                Class == ExecutionClass::Workflow,
                HostStopping,
                Context.Control.Cancel.is_cancelled(),
            ) {
                Some(QueuedExit::Interrupt) => {
                    self.Store
                        .FinishJob(
                            &Context.SessionId,
                            Id,
                            JobState::Interrupted,
                            None,
                            Some(&Fault::New("Workflow.Interrupted", "Host is stopping")),
                        )
                        .await?;
                    return Ok(false);
                }
                Some(QueuedExit::Cancel) => {
                    self.Store.RequestJobCancel(&Context.SessionId, Id).await?;
                    return Ok(false);
                }
                None => {}
            }
            if self.Store.Job(&Context.SessionId, Id).await?.Summary.State != JobState::Queued {
                return Ok(false);
            }
            let Owner = self.Store.Session(&Context.SessionId).await?;
            let Run = self.Store.Run(&Context.RunId).await?;
            if matches!(Owner.State, SessionState::Closing | SessionState::Closed)
                || !(matches!(
                    Run.State,
                    RunState::Running | RunState::AwaitingPermission | RunState::Completed
                ) || (Class == ExecutionClass::Workflow && Run.State == RunState::Interrupted))
            {
                self.Store.RequestJobCancel(&Context.SessionId, Id).await?;
                return Ok(false);
            }
            let mut BusyGroup = None;
            if Owner.State == SessionState::Active {
                let Hold = match &Resource {
                    Some(Resource) => Resource.TryHold(Id).await?,
                    None => None,
                };
                if let Some(Resource) = &Resource
                    && Hold.is_none()
                {
                    // Keep a Job waiting on a GPU out of the host/workspace queue.
                    Ticket.take();
                    BusyGroup = Some(
                        Resource
                            .Scheduler
                            .Group(&Resource.Group, Resource.Capacity)
                            .await?,
                    );
                    self.Report(
                        &Context.SessionId,
                        Id,
                        JobAdmissionPolicy::Wait::Capacity(),
                        &mut Reported,
                    )
                    .await?;
                } else {
                    let Queued = Ticket.get_or_insert_with(|| self.Admission.Enqueue(&Request));
                    match Queued.Attempt()? {
                        Decision::Granted(Grant) => {
                            if self
                                .Store
                                .StartJobWithPermit(
                                    &Context.SessionId,
                                    Id,
                                    Resource.as_ref().map(|R| (R.Group.as_str(), R.Capacity)),
                                )
                                .await?
                            {
                                self.Permits.lock().await.insert(Id.clone(), (Grant, Hold));
                                break;
                            }
                            Ticket.take();
                        }
                        Decision::Waiting(Wait) => {
                            Retry = Wait.Retry;
                            self.Report(&Context.SessionId, Id, Wait, &mut Reported)
                                .await?;
                        }
                    }
                }
            }
            tokio::select! {
                _ = OwnerChanges.Changed() => {}
                _ = JobChanges.Changed() => {}
                _ = AdmissionChanges.changed(), if BusyGroup.is_none() => {}
                Result = async { BusyGroup.as_ref().expect("waiting group").acquire().await }, if BusyGroup.is_some() => {
                    drop(Result.map_err(|_| Fault::New("Driver.Closed", "Job resource group is closed"))?);
                }
                _ = tokio::time::sleep(AdmissionRetry), if Retry => {}
                _ = Context.Control.Cancel.cancelled() => {}
                _ = self.Shutdown.cancelled() => {}
            }
        }
        Ok(true)
    }
    async fn Execute(
        &self,
        Context: &SessionContext,
        Job: &JobView,
        Class: ExecutionClass,
    ) -> Result<()> {
        let Id = &Job.Summary.Id;
        let Binding = self.Store.JobBinding(&Context.SessionId, Id).await?;
        let Recovering = Binding.is_some();
        let Entry = self.Registered(&Job.Preview.Job.Kind, &Job.Preview.Job.Input)?;
        if Entry.Class != Class {
            return Err(Fault::New(
                "Job.PreviewChanged",
                "Registered executor class differs from the accepted Job",
            ));
        }
        if Recovering {
            if !self.Permits.lock().await.contains_key(Id) {
                return Err(Fault::New(
                    "Job.Admission",
                    "Recovered Job has no restored admission",
                ));
            }
        } else if !self.AwaitAdmission(Context, Job, Entry, Class).await? {
            return Ok(());
        }
        self.CheckSandboxJob(Context, Entry).await?;
        let Output = Arc::new(Recorder {
            Store: self.Store.clone(),
            Session: Context.SessionId.clone(),
            Id: Id.clone(),
        });
        // Adapters must respond to cancellation and enforce the approved deadline. The
        // supervisor also bounds arbitrary executors; dropping their future never means
        // rollback, and the settlement of this task records what the drop left behind.
        let mut JobContext = ArmillaryServerPorts::JobContext {
            Session: Context.clone(),
            JobId: Id.clone(),
            CallId: Job.Summary.CallId.clone(),
            Binding,
            Recovering,
        };
        if !Recovering
            && let Some(Binding) = Entry.Executor.Bind(&JobContext, &Job.Preview.Job).await?
        {
            self.Store.BindJob(&Context.SessionId, Id, &Binding).await?;
            JobContext.Binding = Some(Binding);
        }
        let Seconds = ExecutionSeconds(&Job.Preview.Job, JobContext.Binding.as_ref());
        if Recovering {
            let Owner = self.Store.Session(&Context.SessionId).await?;
            let Run = self.Store.Run(&Context.RunId).await?;
            if Job.Summary.CancelRequested
                || matches!(Owner.State, SessionState::Closing | SessionState::Closed)
                || matches!(Run.State, RunState::Failed | RunState::Cancelled)
            {
                Context.Control.Cancel.cancel();
            }
        }
        let Result = tokio::time::timeout(
            Duration::from_secs(Seconds + ExecutorSettlementSeconds),
            Entry
                .Executor
                .Execute(&JobContext, &Job.Preview.Job, Output),
        )
        .await
        .map_err(|_| {
            Fault::New(
                "Job.Timeout",
                "Job executor did not settle within its deadline",
            )
        })?;
        match Result {
            Err(Error)
                if Error.Code == "Workflow.Waiting"
                    && Class == ExecutionClass::Workflow
                    && !Context.Control.Cancel.is_cancelled() =>
            {
                self.Store.ParkWorkflow(&Context.SessionId, Id).await?;
            }
            Ok(Outcome) => {
                let State = if Outcome.IsError {
                    if Context.Control.Cancel.is_cancelled()
                        && (Outcome.Receipt.is_none()
                            || Outcome.Content["Error"]["Code"] == "Run.Cancelled")
                    {
                        JobState::Cancelled
                    } else {
                        JobState::Failed
                    }
                } else {
                    JobState::Completed
                };
                self.Store
                    .FinishJob(&Context.SessionId, Id, State, Some(&Outcome), None)
                    .await?;
            }
            Err(Error) => {
                let State = if Job.Preview.Job.SideEffect == SideEffect::Reconcile
                    && Class != ExecutionClass::Workflow
                {
                    JobState::ReconcileRequired
                } else if Class == ExecutionClass::Workflow
                    && Context
                        .Control
                        .Stopping
                        .load(std::sync::atomic::Ordering::SeqCst)
                {
                    JobState::Interrupted
                } else if Context.Control.Cancel.is_cancelled() {
                    JobState::Cancelled
                } else {
                    JobState::Failed
                };
                self.Store
                    .FinishJob(&Context.SessionId, Id, State, None, Some(&Error))
                    .await?;
            }
        }
        Ok(())
    }
    pub async fn Cancel(&self, Session: &str, Id: &str) -> Result<JobView> {
        let Job = self.Store.RequestJobCancel(Session, Id).await?;
        let Control = self.Controls.lock().await.get(Id).cloned();
        if let Some(Control) = Control {
            Control.Cancel.cancel();
        } else if matches!(
            Job.Summary.State,
            JobState::Running | JobState::ReconcileRequired
        ) && self.Store.JobBinding(Session, Id).await?.is_some()
        {
            match self.StopBound(Session, Id).await {
                Ok(()) => {}
                Err(Error) if self.Ended(&Job, &Error) => {}
                Err(Error) => return Err(Error),
            }
            // Adoption follows the stopped execution and records its end.
            if Job.Summary.State == JobState::ReconcileRequired {
                self.Readopt.notify_one();
            }
        }
        Ok(Job)
    }
    pub async fn CancelOwned(&self, Session: Option<&str>, Run: Option<&str>) -> Result<()> {
        for Job in self.Store.ActiveJobs(Session, Run).await? {
            self.Cancel(&Job.SessionId, &Job.Id).await?;
        }
        for Job in self.Store.BoundJobs().await? {
            if Session.is_none_or(|Session| Session == Job.SessionId)
                && Run.is_none_or(|Run| Run == Job.RunId)
            {
                self.Cancel(&Job.SessionId, &Job.Id).await?;
            }
        }
        Ok(())
    }
    pub async fn Stop(&self) {
        {
            let _Gate = self.Gate.lock().await;
            self.Shutdown.cancel();
            self.Tasks.close();
        }
        if let Ok(Jobs) = self.Store.ActiveJobs(None, None).await {
            for Job in Jobs {
                let Class = match self.Store.JobClass(&Job.SessionId, &Job.Id).await {
                    Ok(Class) => Class,
                    Err(Error) => {
                        eprintln!(
                            "Cannot determine shutdown policy for Job {}: {}",
                            Job.Id, Error.Code
                        );
                        if let Some(Control) = self.Controls.lock().await.get(&Job.Id) {
                            Control.Interrupt();
                        }
                        continue;
                    }
                };
                if Class == ExecutionClass::Workflow
                    || self
                        .Registry
                        .get(&Job.Kind)
                        .is_some_and(|Entry| Entry.Executor.Recoverable())
                {
                    if let Some(Control) = self.Controls.lock().await.get(&Job.Id) {
                        Control.Interrupt();
                    }
                } else {
                    crate::Supervision::Settled(
                        "Cancelling a Job at shutdown",
                        self.Cancel(&Job.SessionId, &Job.Id).await,
                    );
                }
            }
        }
        if tokio::time::timeout(Duration::from_secs(5), self.Tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Job shutdown deadline reached; startup will classify unfinished work");
        }
    }
    /// The input schema of Job kind `kind` in a Session.
    fn KindSchema(&self, Snapshot: &SessionSnapshot, Kind: &str) -> Option<Value> {
        self.Registry
            .get(Kind)?
            .Executor
            .SpecificationFor(Snapshot)
            .map(|Spec| Spec.InputSchema)
    }
    /// Returns the Job when its state or output changes, when `milliseconds`
    /// elapse, or when the waiting `caller` is cancelled.
    pub async fn WaitJob(
        &self,
        Session: &str,
        Id: &str,
        Milliseconds: u64,
        Caller: &CancellationToken,
    ) -> Result<JobView> {
        let End = tokio::time::Instant::now() + Duration::from_millis(Milliseconds);
        // Subscribed before the first read: a change in between completes the wait.
        let mut Changes = self.Store.Subscribe(Topic::Jobs).await?;
        let First = self.Store.Job(Session, Id).await?;
        let Settled = |View: &JobView| {
            !matches!(
                View.Summary.State,
                JobState::Queued | JobState::Running | JobState::Waiting
            )
        };
        if Settled(&First) || Milliseconds == 0 {
            return Ok(First);
        }
        loop {
            tokio::select! {
                _ = Changes.Changed() => {}
                _ = tokio::time::sleep_until(End) => {}
                _ = Caller.cancelled() => {}
                _ = self.Shutdown.cancelled() => {}
            }
            let View = self.Store.Job(Session, Id).await?;
            if View.Summary.State != First.Summary.State
                || View.Summary.OutputCursor != First.Summary.OutputCursor
                || tokio::time::Instant::now() >= End
                || Caller.is_cancelled()
                || self.Shutdown.is_cancelled()
            {
                return Ok(View);
            }
        }
    }
    fn Specifications(&self, Snapshot: Option<&SessionSnapshot>) -> Vec<ToolSpec> {
        let Specs: Vec<_> = self
            .Registry
            .values()
            .filter_map(|Entry| match Snapshot {
                Some(Snapshot) => Entry.Executor.SpecificationFor(Snapshot),
                None => Some(Entry.Executor.Specification()),
            })
            .collect();
        if Specs.is_empty() {
            return vec![];
        }
        let Entries = Specs
            .iter()
            .map(|Spec| (Spec.Kind.clone(), Spec.InputSchema.clone()))
            .collect();
        let Input = ArmillaryServerPorts::TaggedInputSchema("Kind", "Input", &Entries);
        // Capability-specific prose changes only Sessions that expose that executor.
        let mut Config = self.Config.clone();
        if !Specs.iter().any(|Spec| {
            self.Registry
                .get(&Spec.Kind)
                .is_some_and(|Entry| Entry.Class == ExecutionClass::Capability)
        }) {
            Config.CapabilityDescription = None;
        }
        if !Specs.iter().any(|Spec| {
            self.Registry
                .get(&Spec.Kind)
                .is_some_and(|Entry| Entry.Class == ExecutionClass::Workflow)
        }) {
            Config.WorkflowDescription = None;
        }
        let Executors: Vec<_> = Specs
            .iter()
            .map(|Spec| json!({"Kind":Spec.Kind,"Digest":Spec.ImplementationDigest}))
            .collect();
        // Enabling phone inventory must not invalidate existing job snapshots.
        let PhoneDescription = Config.ListPhonesDescription.take();
        let Identity = json!({"Version":"armillaryJobs","Config":Config,"Executors":Executors});
        let ImplementationDigest =
            Digest(&ArmillaryServerPorts::StableJson::ToVec(&Identity).expect("JSON"));
        let JobReference = json!({
            "type":"object",
            "properties":{"JobId":{"type":"string","minLength":1,"maxLength":128}},
            "required":["JobId"],
            "additionalProperties":false
        });
        // The base text, then the guidance of each executor kind, in executor order.
        let mut Guidance = vec![&Config.Descriptions["StartJob"]];
        for Spec in &Specs {
            let Text = self
                .Registry
                .get(&Spec.Kind)
                .and_then(|Entry| match Entry.Class {
                    ExecutionClass::Capability => Config.CapabilityDescription.as_ref(),
                    ExecutionClass::Workflow => Config.WorkflowDescription.as_ref(),
                    ExecutionClass::Task => match Entry.Device {
                        Some(DeviceOperation::Command) => Config.DeviceDescription.as_ref(),
                        Some(DeviceOperation::Transfer) => Config.TransferDescription.as_ref(),
                        None => None,
                    },
                });
            if let Some(Text) = Text
                && !Guidance.contains(&Text)
            {
                Guidance.push(Text);
            }
        }
        let StartDescription = Guidance
            .iter()
            .map(|Text| Text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let mut Observation = JobReference.clone();
        Observation["properties"]["WaitMs"] = json!({"type":"integer","minimum":0,"maximum":crate::Limits::JobWaitMs,"description":"Milliseconds to wait for the Job's state or output to change before returning."});
        let mut Tools: Vec<_> = ["StartJob", "GetJob", "CancelJob"]
            .into_iter()
            .map(|Name| {
                let Start = Name == "StartJob";
                ToolSpec {
                    Freeform: None,
                    Name: Name.into(),
                    Description: if Start {
                        StartDescription.clone()
                    } else {
                        Config.Descriptions[Name].clone()
                    },
                    InputSchema: match Name {
                        "StartJob" => Input.clone(),
                        "GetJob" => Observation.clone(),
                        _ => JobReference.clone(),
                    },
                    OutputSchema: json!({"type":"object"}),
                    SideEffect: if Name == "GetJob" {
                        SideEffect::None
                    } else {
                        SideEffect::Idempotent
                    },
                    ImplementationDigest: ImplementationDigest.clone(),
                    Attributes: match Name {
                        "StartJob" => ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
                            "Job.Start",
                            "Permission.JobApproval",
                            ArmillaryProtocol::ToolScope::Main,
                        ),
                        "GetJob" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                            "Job.Get",
                            ArmillaryProtocol::ToolApprovalKind::Never,
                            ArmillaryProtocol::ToolScope::Main,
                        ),
                        _ => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                            "Job.Cancel",
                            ArmillaryProtocol::ToolApprovalKind::Effect,
                            ArmillaryProtocol::ToolScope::Main,
                        ),
                    },
                }
            })
            .collect();
        if let Some(Terminal) = &Config.Terminal {
            Tools.push(
                self.InteractionSpec(&Terminal.InteractionDescription, &ImplementationDigest),
            );
        }
        if self.Screens.Available() {
            Tools.extend(Screens::Specs());
        }
        if PhoneDescription.is_some() {
            Tools.extend(Phones::Specs(&Phones::Descriptions()));
        }
        if let Some(Description) = &PhoneDescription {
            Tools.push(ToolSpec {
                Freeform: None,
                Name: ListPhones.into(),
                Description: Description.clone(),
                InputSchema: json!({"type":"object","properties":{},"additionalProperties":false}),
                OutputSchema: json!({"type":"object"}),
                SideEffect: SideEffect::None,
                ImplementationDigest: ArmillaryServerPorts::StableJson::Digest(&(
                    "Phone.List",
                    Description,
                )),
                Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Phone.List",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                ),
            });
        }
        if let Some(Description) = &Config.ListDevicesDescription
            && Specs.iter().any(|Spec| {
                self.Registry
                    .get(&Spec.Kind)
                    .is_some_and(|Entry| Entry.Device == Some(DeviceOperation::Command))
            })
        {
            Tools.push(ToolSpec {
                Freeform: None,
                Name: ListDevices.into(),
                Description: Description.clone(),
                InputSchema: json!({"type":"object","properties":{},"additionalProperties":false}),
                OutputSchema: json!({"type":"object"}),
                SideEffect: SideEffect::None,
                ImplementationDigest: ImplementationDigest.clone(),
                Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Device.List",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                ),
            });
        }
        Tools
    }
    async fn PhoneList(&self, Context: &SessionContext) -> Result<Value> {
        let Phones: Vec<_> = self
            .AuthorizedPhones(Context, ListPhones, Phones::Interest::List, false, None)
            .await?
            .into_iter()
            .map(|(_, Phone, _, _)| Phone)
            .collect();
        Ok(json!({"Phones":Phones}))
    }
    async fn AuthorizedPhones(
        &self,
        Context: &SessionContext,
        Tool: &str,
        Interest: Phones::Interest<'_>,
        Visual: bool,
        Required: Option<&ArmillaryProtocol::PhoneAction>,
    ) -> Result<Vec<(String, PhoneView, Option<u64>, String)>> {
        use crate::DeviceGrants::DeviceGrants;
        let Recipe = &Context.Snapshot.Recipe;
        let Frozen = DeviceGrants::Of(Recipe);
        if !Recipe
            .Permissions
            .AllowedTools
            .iter()
            .any(|Name| Name == Tool)
            || !Frozen.HasPhones()
            || self.Store.SandboxBound(&Context.SessionId).await?
        {
            return Ok(vec![]);
        }
        let Head = self.Store.LatestConfig("Recipes", &Recipe.Id).await?;
        let Current: ArmillaryProtocol::AgentRecipe = serde_json::from_value(
            self.Store
                .Config("Recipes", &Head.Id, Head.Revision)
                .await?,
        )
        .map_err(|_| Fault::New("Config.Invalid", "Invalid phone grants"))?;
        if !Current
            .Permissions
            .AllowedTools
            .iter()
            .any(|Name| Name == Tool)
        {
            return Ok(vec![]);
        }
        if Current
            .Permissions
            .RequireApproval
            .iter()
            .any(|N| N == Tool)
            && !Recipe.Permissions.RequireApproval.iter().any(|N| N == Tool)
        {
            return Err(Fault::New(
                "Phone.Denied",
                "Current permissions require new approval. Start a new session.",
            ));
        }
        if let Some(Name) = Required.map(Phones::PermissionTool).transpose()?
            && [Recipe, &Current].iter().any(|R| {
                let P = &R.Permissions;
                !P.AllowedTools.iter().any(|N| N == Name)
                    || (P.RequireApproval.iter().any(|N| N == Name)
                        && !P.RequireApproval.iter().any(|N| N == Tool))
            })
        {
            return Err(Fault::New(
                "Phone.Denied",
                format!("Missing current recipe permission for {Name}"),
            ));
        }
        // The recipe grants a binding by ID. Republishing that binding or its
        // instance does not change a running session's frozen destination.
        // Grants for individual image recipients still pin exact revisions.
        if Visual && !CapabilityRouting::ScreenLocator::Granted(&Context.Snapshot, &Current) {
            return Err(Fault::New(
                "Phone.Denied",
                "Current recipe does not authorize the session vision binding.",
            ));
        }
        let Live = DeviceGrants::Of(&Current);
        let Caller = self.Store.RunDispatchCaller(&Context.RunId).await?;
        if !Caller.HasScope(&Scope::PhonesUse) {
            return Ok(vec![]);
        }
        let Phones = self
            .Store
            .PhoneResources(Caller.Owner())
            .await?
            .into_iter()
            .filter(|R| {
                Caller.Allows(
                    ArmillaryServerPorts::Principals::Resource::Phones,
                    &R.Phone.PhoneId,
                )
            })
            .filter_map(|R| {
                let View = Frozen.Phone(&R, &Live)?;
                if Interest.Includes(&View) {
                    self.PhoneChanges
                        .Follow(Context, Caller.Owner(), Tool, &R, &View);
                }
                Some((
                    R.Device,
                    View,
                    (!R.Legacy).then_some(R.BindingRevision),
                    Caller.Owner().to_owned(),
                ))
            })
            .collect();
        Ok(Phones)
    }
    /// The devices of a Session's principal, as a model reads them: what
    /// each has and which programs it may run.
    async fn DeviceList(&self, Context: &SessionContext) -> Result<Value> {
        let Managed = match &self.Identity {
            Some(Identity) => {
                Identity
                    .CheckSandboxSnapshot(&Context.SessionId, &Context.Snapshot)
                    .await?
            }
            None if self.Store.SandboxBound(&Context.SessionId).await? => {
                return Err(ArmillaryServerPorts::Sandboxes::Unconfirmed());
            }
            None => false,
        };
        let Devices = self.Store.SessionDevices(&Context.SessionId).await?;
        let Grants = crate::DeviceGrants::DeviceGrants::Of(&Context.Snapshot.Recipe);
        let Listed: Vec<Value> = Devices
            .iter()
            .filter(|Device| Grants.Sees(&Device.Id))
            .map(|Device| {
                let Granted: Vec<String> = [
                    ArmillaryProtocol::DeviceAbility::Commands,
                    ArmillaryProtocol::DeviceAbility::Transfer,
                    ArmillaryProtocol::DeviceAbility::Shell,
                ]
                .into_iter()
                .filter(|Ability| (!Managed || *Ability != ArmillaryProtocol::DeviceAbility::Transfer) && Grants.Allows(&Device.Id, Ability))
                .map(|Ability| format!("{Ability:?}"))
                .collect();
                let Capabilities = Device.Capabilities.as_ref();
                json!({
                    "Device": format!("#{}", Device.Number),
                    "Name": Device.Name,
                    "Online": Device.Online,
                    "Membership": Device.Membership,
                    "Platform": Device.Platform,
                    "Cpus": Capabilities.and_then(|Capabilities| Capabilities.Cpus),
                    "MemoryBytes": Capabilities.and_then(|Capabilities| Capabilities.MemoryBytes),
                    "Gpus": Capabilities.map(|Capabilities| &Capabilities.Gpus),
                    "Programs": Device.Programs.iter().filter(|Program| Program.Allowed).map(|Program| &Program.Name).collect::<Vec<_>>(),
                    "Folders": Device.Folders.iter().map(|Folder| &Folder.Path).collect::<Vec<_>>(),
                    "RunningJobs": Device.Jobs,
                    "ShellAccess": Capabilities.and_then(|Capabilities| Capabilities.ShellAccess) == Some(true),
                    "Granted": Granted,
                })
            })
            .collect();
        Ok(json!({"Devices": Listed}))
    }
}
/// What ends the wait of a queued Job.
#[derive(Debug, PartialEq)]
enum QueuedExit {
    /// The Job stays resumable after the Host restarts.
    Interrupt,
    /// The Job is withdrawn for good.
    Cancel,
}
/// A stopping Host interrupts a queued workflow, whichever stop signal the
/// queue observes first; only its owner's cancellation withdraws it. Other
/// Jobs have no resume and are withdrawn in both cases.
fn QueuedExit(Workflow: bool, HostStopping: bool, Cancelled: bool) -> Option<QueuedExit> {
    if Workflow && HostStopping {
        Some(QueuedExit::Interrupt)
    } else if HostStopping || Cancelled {
        Some(QueuedExit::Cancel)
    } else {
        None
    }
}
struct Recorder {
    Store: Store,
    Session: String,
    Id: String,
}
#[async_trait]
impl JobOutput for Recorder {
    async fn Append(&self, Stream: &str, Text: &str, Truncated: bool) -> Result<()> {
        self.Store
            .AppendJobOutput(&self.Session, &self.Id, Stream, Text, Truncated)
            .await
    }
}

/// The tool that lists the devices remote commands run on.
const ListDevices: &str = "ListDevices";
const ListPhones: &str = "ListPhones";
pub(crate) struct JobTools {
    pub Inner: Arc<CapabilityRouting::CapabilityTools>,
    pub Jobs: Option<Arc<JobManager>>,
}
impl std::ops::Deref for JobTools {
    type Target = CapabilityRouting::CapabilityTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
/// Whether a Recipe allows the tool that submits Jobs.
pub(crate) fn SubmissionAllowed(Permissions: &PermissionPolicy) -> bool {
    Permissions
        .AllowedTools
        .iter()
        .any(|Name| Name == "StartJob")
}
#[async_trait]
impl ToolHost for JobTools {
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        let (Kind, _) = WorkflowExecutor(self.Jobs.as_deref())?;
        Ok(ToolCall {
            Id: Id.into(),
            Name: "StartJob".into(),
            Arguments: json!({"Kind":Kind,"Input":crate::ExecutionEntry::WorkflowInput(Workflow)}),
        })
    }
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.Describe();
        if let Some(Jobs) = &self.Jobs {
            Tools.extend(Jobs.Specifications(None));
        }
        Tools
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.DescribeFor(Snapshot);
        if let Some(Jobs) = &self.Jobs {
            Tools.extend(Jobs.Specifications(Some(Snapshot)));
        }
        Tools
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if let Some(Jobs) = &self.Jobs
            && let Some(Spec) = Jobs
                .Specifications(Some(&Context.Snapshot))
                .into_iter()
                .find(|Spec| Spec.Name == Call.Name)
        {
            let Validate = |Schema: &Value, Value: &Value| {
                self.Inner
                    .Capabilities
                    .Validator(Schema)?
                    .validate(Value)
                    .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
            };
            Validate(&Spec.InputSchema, &Call.Arguments)?;
            // The tool schema lists each kind's input once; the input must match its own kind's.
            if Call.Name == "StartJob"
                && let Some(Kind) = Call.Arguments["Kind"].as_str()
                && let Some(Schema) = Jobs.KindSchema(&Context.Snapshot, Kind)
            {
                Validate(&Schema, &Call.Arguments["Input"])?;
            }
            return Ok(Spec);
        }
        self.Inner.ValidateFor(Context, Call)
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if let Some(Jobs) = &self.Jobs
            && let Some(Spec) = Jobs
                .Specifications(None)
                .into_iter()
                .find(|Spec| Spec.Name == Call.Name)
        {
            self.Inner
                .Capabilities
                .Schemas
                .Compiled(&Spec.InputSchema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?
                .validate(&Call.Arguments)
                .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
            return Ok(Spec);
        }
        self.Inner.Validate(Call)
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if Call.Name == "InteractJob"
            && let Some(Jobs) = &self.Jobs
        {
            self.ValidateFor(Context, Call)?;
            let (Id, Request) = Interactions::Arguments(Call)?;
            return Jobs
                .PrepareInteraction(&Context.SessionId, &Id, &Request)
                .await
                .map(Some);
        }
        if Call.Name == "StartJob"
            && let Some(Jobs) = &self.Jobs
        {
            self.ValidateFor(Context, Call)?;
            let Request = serde_json::from_value(Call.Arguments.clone())
                .map_err(|Error| Fault::New("Job.Input", Error.to_string()))?;
            return Jobs.Prepare(Context, &Request).await.map(Some);
        }
        if let Some(Jobs) = &self.Jobs
            && Jobs.Config.ListPhonesDescription.is_some()
            && Phones::Known(&Call.Name)
        {
            self.ValidateFor(Context, Call)?;
            if Call.Name == "PhoneObserve" {
                return Ok(None);
            }
            let Request = if Call.Name == "ScreenStep" {
                Jobs.StepPreview(Context, Call).await?
            } else {
                Jobs.CheckPhone(Context, Call, None).await?.1
            };
            return Ok(Phones::Preview(&Request, Call));
        }
        if (matches!(Call.Name.as_str(), ListDevices | ListPhones) || Screens::Known(&Call.Name))
            && self.Jobs.is_some()
        {
            self.ValidateFor(Context, Call)?;
            return Ok(None);
        }
        self.Inner.Prepare(Context, Call).await
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if Call.Name == "InteractJob"
            && let Some(Jobs) = &self.Jobs
        {
            self.ValidateFor(Context, Call)?;
            let Preview = Preview.ok_or_else(|| {
                Fault::New("Job.Preview", "Interaction requires prepared approval")
            })?;
            return Jobs.InteractTool(Context, Call, Preview).await;
        }
        if Call.Name == "StartJob"
            && let Some(Jobs) = &self.Jobs
        {
            self.ValidateFor(Context, Call)?;
            let Preview = Preview.ok_or_else(|| {
                Fault::New("Job.Preview", "StartJob requires an approved job preview")
            })?;
            return match Jobs.Submit(Context, Call, Preview).await {
                Ok(Result) => Ok(Result),
                Err(Error) => Ok(ToolResult(Call, Err(Error))),
            };
        }
        if let Some(Jobs) = &self.Jobs
            && Jobs.Config.ListPhonesDescription.is_some()
            && Phones::Known(&Call.Name)
        {
            self.ValidateFor(Context, Call)?;
            let Work = Jobs.PhoneTool(Context, Call, Preview, &self.Capabilities, Events);
            return Box::pin(Jobs.WithinAllowance(Context, Call, Work)).await;
        }
        if let Some(Jobs) = &self.Jobs
            && Screens::Known(&Call.Name)
        {
            self.ValidateFor(Context, Call)?;
            return Box::pin(Jobs.ScreenCall(Context, Call, &self.Capabilities)).await;
        }
        if matches!(
            Call.Name.as_str(),
            "GetJob" | "CancelJob" | ListDevices | ListPhones
        ) && self.Jobs.is_some()
        {
            if Preview.is_some() {
                return Err(Fault::New(
                    "Tool.InvalidPreview",
                    "Job management does not accept a preview",
                ));
            }
            return self.Invoke(Context, Call, Events).await;
        }
        self.Inner
            .InvokePrepared(Context, Call, Preview, Events)
            .await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if let Some(Jobs) = &self.Jobs {
            if matches!(Call.Name.as_str(), "StartJob" | "InteractJob") {
                return Err(Fault::New(
                    "Job.Preview",
                    "StartJob requires prepared invocation",
                ));
            }
            if Jobs.Config.ListPhonesDescription.is_some() && Phones::Known(&Call.Name) {
                self.ValidateFor(Context, Call)?;
                return Err(Fault::New(
                    "Tool.InvalidPreview",
                    "Phone calls require preparation",
                ));
            }
            if Screens::Known(&Call.Name) {
                self.ValidateFor(Context, Call)?;
                return Box::pin(Jobs.ScreenCall(Context, Call, &self.Capabilities)).await;
            }
            if Call.Name == ListPhones {
                self.ValidateFor(Context, Call)?;
                return Ok(ToolResult(Call, Jobs.PhoneList(Context).await));
            }
            if Call.Name == ListDevices {
                self.ValidateFor(Context, Call)?;
                return Ok(ToolResult(Call, Jobs.DeviceList(Context).await));
            }
            if matches!(Call.Name.as_str(), "GetJob" | "CancelJob") {
                self.ValidateFor(Context, Call)?;
                let Id = Call.Arguments["JobId"].as_str().expect("Validated ID");
                let Result = if Call.Name == "GetJob" {
                    let Wait = match Call.Arguments["WaitMs"].as_u64() {
                        Some(Explicit) => Explicit,
                        // Without a wait interval the caller polls once.
                        None => 0,
                    };
                    Jobs.WaitJob(&Context.SessionId, Id, Wait, &Context.Control.Cancel)
                        .await
                } else {
                    Jobs.Cancel(&Context.SessionId, Id).await
                };
                let Observation = if Call.Name == "GetJob"
                    && Result
                        .as_ref()
                        .is_ok_and(|View| View.Summary.State == JobState::Running)
                    && Jobs
                        .Store
                        .JobBinding(&Context.SessionId, Id)
                        .await?
                        .is_some()
                {
                    Some(match Jobs.Observe(&Context.SessionId, Id, "0").await {
                        Ok(Observation) => {
                            json!({"Text":Observation.Text,"Truncated":Observation.Truncated})
                        }
                        Err(Error) => json!({"Error":Error}),
                    })
                } else {
                    None
                };
                // A finished Job's images go with its result, so a model that reads images sees them.
                let Images: Vec<_> = Result
                    .as_ref()
                    .ok()
                    .and_then(|View| View.Outcome.as_ref())
                    .map_or_else(Default::default, |Outcome| {
                        Outcome
                            .Artifacts
                            .iter()
                            .filter(|Artifact| Artifact.MediaType.starts_with("image/"))
                            .cloned()
                            .collect()
                    });
                let mut Finished = ToolResult(Call, Result.map(|View| {
                    if View.WorkflowSteps.is_some() {
                        // Full step values belong to the user-facing Job view. Keep the
                        // model observation bounded; large capability output is an artifact.
                        let Steps:Vec<_>=View.WorkflowSteps.as_ref().into_iter().flatten().map(|Step|json!({"NodeId":Step.NodeId,"StepPath":Step.StepPath,"Attempt":Step.Attempt,"State":Step.State,"Error":Step.Error})).collect();
                        json!({"Summary":View.Summary,"Steps":Steps,"Outcome":View.Outcome,"Error":View.Error})
                    } else {
                        let mut Value = json!(View);
                        if let Some(Observation) = Observation { Value["Observation"] = Observation; }
                        Value
                    }
                }));
                Finished.Artifacts = Images;
                return Ok(Finished);
            }
        }
        self.Inner.Invoke(Context, Call, Events).await
    }
}
fn ToolResult(Call: &ToolCall, Result: Result<Value>) -> ToolResult {
    let IsError = Result.is_err();
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: match Result {
            Ok(Value) => Value,
            Err(Error) => json!(Error),
        },
        IsError,
        Artifacts: vec![],
        Receipt: None,
    }
}

async fn TerminalExecutor(
    Config: &HostConfig,
    Tools: Arc<Tools>,
) -> Result<Option<ArmillaryTools::Pty::TerminalJobExecutor>> {
    let Some(Terminal) = Config.Jobs.as_ref().and_then(|Jobs| Jobs.Terminal.clone()) else {
        return Ok(None);
    };
    let Execution = Config.Execution.clone().ok_or_else(|| {
        Fault::New(
            "Pty.Config",
            "Terminal Jobs require execution configuration",
        )
    })?;
    let Root = Config.DataDir.join("terminals");
    Ok(Some(
        tokio::task::spawn_blocking(move || {
            ArmillaryTools::Pty::TerminalJobExecutor::New(Tools, Execution, &Terminal, Root)
        })
        .await
        .map_err(|Error| Fault::New("Pty.Config", Error.to_string()))??,
    ))
}

pub(crate) async fn Assemble(
    Config: &HostConfig,
    Tools: &Arc<Tools>,
    Store: &Store,
    Capabilities: &Arc<Capabilities>,
    Workflows: &Arc<Workflows::Workflows>,
    Devices: &crate::Folders::Devices,
    Comfy: &Arc<ArmillaryDrivers::ComfyUi::ComfyUi>,
) -> Result<Option<Arc<JobManager>>> {
    let RemoteExecutors: Vec<Arc<dyn JobExecutor>> = vec![
        Arc::new(crate::DeviceJobs::RemoteCommand::New(
            Devices.clone(),
            Store.clone(),
        )),
        Arc::new(crate::Transfers::Transfer::New(
            Devices.clone(),
            Store.clone(),
        )),
        Arc::new(crate::Shells::ShellJobs::New(
            Devices.clone(),
            Store.clone(),
            Config.ShellsPerSession,
        )),
    ];
    let ConfigExecution = Config.Execution.is_some();
    let ConfigCapabilities = Config.CapabilityDescription.is_some();
    let TerminalExecutor = TerminalExecutor(Config, Tools.clone()).await?;
    Config
        .Jobs
        .clone()
        .map(|Config| {
            let mut Executors = RemoteExecutors;
            if ConfigExecution {
                Executors.push(Arc::new(ArmillaryTools::CommandJobExecutor::New(
                    Tools.clone(),
                )?));
            }
            if let Some(Executor) = TerminalExecutor {
                Executors.push(Arc::new(Executor));
            }
            if ConfigCapabilities {
                Executors.push(Arc::new(CapabilityJobs::CapabilityJob(
                    Capabilities.clone(),
                )));
                Executors.push(Arc::new(RenderJobs::RenderJob {
                    Capabilities: Capabilities.clone(),
                    Driver: Comfy.clone(),
                    Store: Store.clone(),
                }));
            }
            if Config.WorkflowDescription.is_some() {
                Executors.push(Arc::new(Workflows::WorkflowJob(Workflows.clone())));
            }
            JobManager::WithIdentity(Store.clone(), Config, Executors, Some(Devices.clone()))
        })
        .transpose()
}

#[cfg(test)]
mod RegistrationTests;
#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AStoppingHostInterruptsAQueuedWorkflowBeforeItsControlIsSignalled() {
        // Shutdown is visible to the queue before the control is interrupted.
        assert_eq!(QueuedExit(true, true, false), Some(QueuedExit::Interrupt));
        assert_eq!(QueuedExit(true, true, true), Some(QueuedExit::Interrupt));
        assert_eq!(QueuedExit(true, false, true), Some(QueuedExit::Cancel));
        assert_eq!(QueuedExit(false, true, false), Some(QueuedExit::Cancel));
        assert_eq!(QueuedExit(false, false, true), Some(QueuedExit::Cancel));
        assert_eq!(QueuedExit(true, false, false), None);
    }
}
