//! The controller freezes the node preview before approval and checkpoints before dispatch.
use crate::*;
use ArmillaryCore::{JobContext, JobExecutor, JobExecutorSpec, JobOutput};
use ArmillaryDrivers::ExecutionTransport::{ExecutionTransport, ValidOrigin};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

const QueryInterval: Duration = Duration::from_secs(1);
const RenewInterval: Duration = Duration::from_secs(5);

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionTargetConfig {
    pub NodeId: String,
    pub Origin: String,
    pub SecretRef: String,
    pub Workspaces: BTreeMap<String, String>,
    pub Programs: Vec<String>,
    #[serde(default)]
    pub Interpreters: Vec<String>,
}
impl ExecutionTargetConfig {
    pub(crate) fn Validate(&self, Config: &HostConfig) -> bool {
        use crate::ExecutionNode::Identifier;
        Identifier(&self.NodeId)
            && ValidOrigin(&self.Origin)
            && Config.Secrets.contains_key(&self.SecretRef)
            && !self.Workspaces.is_empty()
            && self
                .Workspaces
                .iter()
                .all(|(Local, Remote)| Config.Workspaces.contains_key(Local) && Identifier(Remote))
            && self
                .Programs
                .iter()
                .chain(&self.Interpreters)
                .all(|Program| Identifier(Program))
            && self
                .Interpreters
                .iter()
                .all(|Program| !self.Programs.contains(Program))
    }
}

pub(crate) struct RemoteJob {
    Transport: ExecutionTransport,
    Targets: BTreeMap<String, ExecutionTargetConfig>,
    Interpreter: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    Target: ExecutionTargetConfig,
    Draft: ExecutionDraft,
    Preview: ExecutionPreparation,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bound {
    Ticket: ExecutionTicket,
    Target: ExecutionTargetConfig,
}

fn Identity() -> Fault {
    Fault::New(
        "Execution.Identity",
        "Remote execution identity differs from the approved Job",
    )
}

impl RemoteJob {
    pub(crate) fn New(
        Transport: Arc<HttpTransport>,
        Targets: &BTreeMap<String, ExecutionTargetConfig>,
        Interpreter: bool,
    ) -> Self {
        Self {
            Transport: ExecutionTransport(Transport),
            Targets: Targets.clone(),
            Interpreter,
        }
    }

    fn Grants<'a>(&'a self, Target: &'a ExecutionTargetConfig) -> &'a [String] {
        if self.Interpreter {
            &Target.Interpreters
        } else {
            &Target.Programs
        }
    }

    fn Current(
        &self,
        Context: &SessionContext,
        Input: &Value,
    ) -> Result<(ExecutionDraft, &ExecutionTargetConfig)> {
        ArmillaryProtocol::ValidateDocument("RemoteCommandInput", Input)
            .map_err(|_| Fault::New("Execution.Input", "Invalid remote command input"))?;
        let Command: RemoteCommandInput =
            serde_json::from_value(Input.clone()).map_err(|_| Identity())?;
        let Target = self
            .Targets
            .get(&Command.Target)
            .filter(|Target| self.Grants(Target).contains(&Command.Program))
            .ok_or_else(|| Fault::New("Execution.Denied", "Target or program is not granted"))?;
        let Workspace = Target.Workspaces.get(&Context.WorkspaceId).ok_or_else(|| {
            Fault::New(
                "Execution.Denied",
                "Session workspace has no mapping on this target",
            )
        })?;
        if Context.WorktreeId.is_some() {
            return Err(Fault::New(
                "Execution.Denied",
                "A Session worktree has no remote workspace mapping",
            ));
        }
        Ok((
            ExecutionDraft {
                NodeId: Target.NodeId.clone(),
                WorkspaceId: Workspace.clone(),
                Command,
            },
            Target,
        ))
    }

    fn Details(Context: &JobContext) -> Result<Bound> {
        let Bound = Context.Binding.as_ref().ok_or_else(Identity)?;
        let Data: Bound = serde_json::from_value(Bound.Value.clone()).map_err(|_| Identity())?;
        if Data.Ticket.Id != Context.JobId || Data.Ticket.Draft.NodeId != Data.Target.NodeId {
            return Err(Identity());
        }
        Ok(Data)
    }

    fn Verify(Data: &Bound, View: ExecutionView) -> Result<ExecutionView> {
        if View.Id != Data.Ticket.Id
            || View.NodeId != Data.Ticket.Draft.NodeId
            || View.WorkspaceId != Data.Ticket.Draft.WorkspaceId
            || View.PreviewDigest != Data.Ticket.PreviewDigest
        {
            return Err(Identity());
        }
        Ok(View)
    }

    async fn Get(&self, Data: &Bound) -> Result<ExecutionView> {
        Self::Verify(
            Data,
            self.Transport
                .Get(&Data.Target.Origin, &Data.Target.SecretRef, &Data.Ticket.Id)
                .await?,
        )
    }

    fn Outcome(View: ExecutionView) -> Result<JobOutcome> {
        match View.State {
            ExecutionState::Completed | ExecutionState::Failed => View
                .Outcome
                .filter(|Outcome| Outcome.Artifacts.is_empty() && Outcome.Receipt.is_none())
                .ok_or_else(Identity),
            ExecutionState::Cancelled => Ok(Failure("Run.Cancelled")),
            ExecutionState::Expired => Ok(Failure("Execution.Expired")),
            _ => Err(Fault::New(
                "Execution.Unresolved",
                "Node could not confirm the execution outcome",
            )),
        }
    }

    async fn Wait(
        &self,
        Context: &JobContext,
        Data: &Bound,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let mut LastState = None;
        let mut RenewAt = tokio::time::Instant::now();
        let mut StopSent = false;
        loop {
            if Context
                .Control
                .Stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::New(
                    "Execution.Interrupted",
                    "Controller stopped while observing execution",
                ));
            }
            if Context.Control.Cancel.is_cancelled() && !StopSent {
                if let Ok(View) = self
                    .Transport
                    .Cancel(&Data.Target.Origin, &Data.Target.SecretRef, &Data.Ticket.Id)
                    .await
                {
                    Self::Verify(Data, View)?;
                    StopSent = true;
                }
            } else if !Context.Control.Cancel.is_cancelled()
                && tokio::time::Instant::now() >= RenewAt
            {
                if let Ok(View) = self
                    .Transport
                    .Renew(&Data.Target.Origin, &Data.Target.SecretRef, &Data.Ticket.Id)
                    .await
                {
                    Self::Verify(Data, View)?;
                }
                RenewAt = tokio::time::Instant::now() + RenewInterval;
            }
            match self.Get(Data).await {
                Ok(View) => {
                    if LastState.as_ref() != Some(&View.State) {
                        Output
                            .Append(
                                "Stdout",
                                &format!("{} {:?}", View.NodeId, View.State),
                                false,
                            )
                            .await?;
                        LastState = Some(View.State.clone());
                    }
                    if !crate::ExecutionNode::Active(&View.State) {
                        return Self::Outcome(View);
                    }
                }
                Err(Error)
                    if matches!(
                        Error.Code.as_str(),
                        "Execution.Unavailable" | "Execution.NotFound" | "Execution.Response"
                    ) =>
                {
                    // A known identity can be queried again. Admission is never re-sent.
                }
                Err(Error) => return Err(Error),
            }
            tokio::time::sleep(QueryInterval).await;
        }
    }
}

fn Failure(Code: &str) -> JobOutcome {
    JobOutcome {
        Content: json!({"Code": Code}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}

#[async_trait]
impl JobExecutor for RemoteJob {
    fn Specification(&self) -> JobExecutorSpec {
        let Kind = if self.Interpreter {
            "RemoteInterpreter"
        } else {
            "RemoteCommand"
        };
        let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("Protocol schemas");
        let mut InputSchema = Schema["$defs"]["RemoteCommandInput"].clone();
        InputSchema["properties"]["Target"]["enum"] = json!(
            self.Targets
                .iter()
                .filter(|(_, Target)| !self.Grants(Target).is_empty())
                .map(|(Id, _)| Id)
                .collect::<Vec<_>>()
        );
        JobExecutorSpec {
            Kind: Kind.into(),
            InputSchema,
            ImplementationDigest: ArmillaryCore::Digest(Kind.as_bytes()),
        }
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        let (Draft, Target) = self.Current(Context, Input)?;
        crate::ExecutionNode::Checked("ExecutionDraft", &Draft)?;
        let Preview = self
            .Transport
            .Prepare(&Target.Origin, &Target.SecretRef, &Draft)
            .await?;
        let Command = &Preview.Preview.Command;
        let CwdMatches = match Draft.Command.Cwd.as_deref() {
            Some(Cwd) => Command.Cwd == Cwd,
            None => Command.Cwd == ".",
        };
        if Preview.NodeId != Draft.NodeId
            || Command.WorkspaceId != Draft.WorkspaceId
            || Command.ProgramId != Draft.Command.Program
            || Command.Arguments != Draft.Command.Arguments
            || !CwdMatches
            || Draft
                .Command
                .TimeoutSeconds
                .is_some_and(|Timeout| Timeout != Command.TimeoutSeconds)
        {
            return Err(Identity());
        }
        ArmillaryCore::ValidatePreview(&ToolPreview::Command(Preview.Preview.clone()))?;
        let Specification = self.Specification();
        Ok(JobPlan {
            Kind: Specification.Kind,
            ExecutorDigest: Specification.ImplementationDigest,
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            TimeoutSeconds: Command.TimeoutSeconds,
            OutputLimitBytes: Command.OutputLimitBytes,
            Prepared: json!(Prepared {
                Target: Target.clone(),
                Draft,
                Preview
            }),
        })
    }

    fn Recoverable(&self) -> bool {
        true
    }

    async fn Bind(&self, Context: &JobContext, Plan: &JobPlan) -> Result<Option<JobBinding>> {
        let Approved: Prepared =
            serde_json::from_value(Plan.Prepared.clone()).map_err(|_| Identity())?;
        let (Draft, Target) = self.Current(Context, &Plan.Input)?;
        if Draft != Approved.Draft || Target != &Approved.Target {
            return Err(Identity());
        }
        let Ticket = ExecutionTicket {
            Id: Context.JobId.clone(),
            Draft,
            PreviewDigest: Approved.Preview.Preview.Digest,
        };
        Ok(Some(JobBinding {
            ExecutorDigest: Plan.ExecutorDigest.clone(),
            ExpiresAt: crate::ExecutionNode::Now() + Plan.TimeoutSeconds * 1000,
            Value: json!(Bound {
                Ticket,
                Target: Target.clone()
            }),
        }))
    }

    async fn Observe(&self, Context: &JobContext, _After: &str) -> Result<JobObservation> {
        let View = self.Get(&Self::Details(Context)?).await?;
        Ok(JobObservation {
            Text: format!("{:?}", View.State),
            Value: json!({"Id":View.Id,"NodeId":View.NodeId,"State":View.State}),
            Truncated: false,
        })
    }

    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        let Data = Self::Details(Context)?;
        Self::Verify(
            &Data,
            self.Transport
                .Cancel(&Data.Target.Origin, &Data.Target.SecretRef, &Data.Ticket.Id)
                .await?,
        )?;
        Ok(())
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        _Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Data = Self::Details(Context)?;
        if !Context.Recovering {
            if Context.Control.Cancel.is_cancelled() {
                return Ok(Failure("Run.Cancelled"));
            }
            match self
                .Transport
                .Submit(&Data.Target.Origin, &Data.Target.SecretRef, &Data.Ticket)
                .await
            {
                Ok(_) => {}
                Err(Error) if Error.Code == "Execution.Rejected" => {
                    return Ok(Failure(&Error.Code));
                }
                Err(Error)
                    if matches!(
                        Error.Code.as_str(),
                        "Execution.Unavailable" | "Execution.Response"
                    ) => {}
                Err(Error) => return Err(Error),
            }
        }
        self.Wait(Context, &Data, Output).await
    }
}

pub(crate) fn Configured(
    Config: &HostConfig,
    Transport: &Arc<HttpTransport>,
) -> Vec<Arc<dyn JobExecutor>> {
    let mut Executors: Vec<Arc<dyn JobExecutor>> = vec![];
    let Targets = &Config.ExecutionTargets;
    if Targets.values().any(|Target| !Target.Programs.is_empty()) {
        Executors.push(Arc::new(RemoteJob::New(Transport.clone(), Targets, false)));
    }
    if Targets
        .values()
        .any(|Target| !Target.Interpreters.is_empty())
    {
        Executors.push(Arc::new(RemoteJob::New(Transport.clone(), Targets, true)));
    }
    Executors
}
