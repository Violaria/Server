//! Terminal adapter: a durable binding is attached once, never launched during recovery.
use super::*;
use crate::Tools;
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, SessionContext, ToolHost,
};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{process::Stdio, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalConfig {
    pub Holder: Executable,
    pub InteractionDescription: String,
    /// Start holders through the supervisor in the terminals root, outside this
    /// Host's process lifetime. The executor digest does not depend on it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub Supervised: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    Directory: PathBuf,
    Launch: PtyLaunchConfig,
}

pub struct TerminalJobExecutor {
    Tools: Arc<Tools>,
    Execution: ExecutionConfig,
    Holder: Executable,
    Root: PathBuf,
    Spec: JobExecutorSpec,
    Setsid: Executable,
    Supervised: bool,
}

impl TerminalJobExecutor {
    pub fn New(
        Tools: Arc<Tools>,
        Execution: ExecutionConfig,
        Config: &TerminalConfig,
        Root: PathBuf,
    ) -> Result<Self> {
        if !Config.Holder.Path.is_absolute()
            || !Root.is_absolute()
            || Config.InteractionDescription.trim().is_empty()
        {
            return Err(Fault("Pty.Config"));
        }
        Verify(&Config.Holder)?;
        let HolderPath = Config
            .Holder
            .Path
            .canonicalize()
            .map_err(|_| Fault("Pty.Config"))?;
        let Parent = Root
            .parent()
            .ok_or_else(|| Fault("Pty.Config"))?
            .canonicalize()
            .map_err(|_| Fault("Pty.Config"))?;
        for Workspace in Tools.Workspaces.values() {
            let Workspace = Workspace
                .Path
                .canonicalize()
                .map_err(|_| Fault("Pty.Config"))?;
            if HolderPath.starts_with(&Workspace) || Parent.starts_with(&Workspace) {
                return Err(Fault("Pty.Endpoint"));
            }
        }
        let Setsid = Executable {
            Path: "/usr/bin/setsid".into(),
            Sha256: Digest(&std::fs::read("/usr/bin/setsid").map_err(|_| Fault("Pty.Config"))?),
        };
        let Command = Tools
            .Execution
            .as_ref()
            .ok_or_else(|| Fault("Pty.Config"))?
            .Describe();
        let Schema: Value = serde_json::from_str(ArmillaryProtocol::ProtocolSchema)
            .map_err(|_| Fault("Pty.Config"))?;
        let Spec = JobExecutorSpec {
            Kind: "Terminal".into(),
            InputSchema: json!({"type":"object","properties":{"Command":Command.InputSchema,"Size":Schema["$defs"]["PtySize"]},"required":["Command","Size"],"additionalProperties":false}),
            ImplementationDigest: Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!({"Version":"Terminal","Executor":Command.ImplementationDigest,"Holder":Config.Holder,"Setsid":Setsid})).map_err(|_| Fault("Pty.Config"))?),
        };
        Ok(Self {
            Tools,
            Execution,
            Holder: Config.Holder.clone(),
            Root,
            Spec,
            Setsid,
            Supervised: Config.Supervised,
        })
    }

    fn Call(Input: &Value) -> ToolCall {
        ToolCall {
            Id: "JobTerminal".into(),
            Name: "Exec".into(),
            Arguments: Input["Command"].clone(),
        }
    }

    fn Binding(&self, Context: &JobContext) -> Result<Binding> {
        let Bound = Context
            .Binding
            .as_ref()
            .ok_or_else(|| Fault("Job.BindingMissing"))?;
        let mut Binding: Binding =
            serde_json::from_value(Bound.Value.clone()).map_err(|_| Fault("Pty.Config"))?;
        Binding.Launch = PtyLaunchConfig::Decode(
            &serde_json::to_vec(&Bound.Value["Launch"]).map_err(|_| Fault("Pty.Config"))?,
        )?;
        let Ticket = Binding
            .Launch
            .Ticket
            .as_ref()
            .ok_or_else(|| Fault("Pty.Config"))?;
        if Bound.ExecutorDigest != self.Spec.ImplementationDigest
            || Bound.ExpiresAt != Ticket.ExpiresAt
            || Binding.Directory != self.Root.join(&Context.JobId)
            || Binding.Launch.SessionId != Context.SessionId
            || Binding.Launch.JobId != Context.JobId
            || Binding.Launch.WorkspaceId != Context.WorkspaceId
        {
            return Err(Fault("Pty.Identity"));
        }
        Ok(Binding)
    }

    fn Client(&self, Context: &JobContext) -> Result<PtyClient> {
        let Binding = self.Binding(Context)?;
        Ok(PtyClient::New(
            &Binding.Directory,
            Binding.Launch.Identity()?,
        ))
    }

    /// Start the bound holder: through the supervisor when configured, otherwise
    /// as a child that outlives this Host process.
    async fn Launch(&self, Binding: &Binding) -> Result<Option<tokio::process::Child>> {
        let Executable = self.Holder.clone();
        let Root = self.Root.clone();
        tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::{DirBuilderExt, MetadataExt};
            Verify(&Executable)?;
            match std::fs::DirBuilder::new().mode(0o700).create(&Root) {
                Ok(()) => {}
                Err(Error) if Error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(Fault("Pty.Endpoint")),
            }
            let Metadata = std::fs::symlink_metadata(Root).map_err(|_| Fault("Pty.Endpoint"))?;
            if !Metadata.is_dir()
                || Metadata.mode() & 0o777 != 0o700
                || Metadata.uid() != rustix::process::getuid().as_raw()
            {
                return Err(Fault("Pty.Endpoint"));
            }
            Ok(())
        })
        .await
        .map_err(|_| Fault("Pty.Task"))??;
        if self.Supervised {
            super::Supervisor::Request(
                &self.Root,
                &self.Holder.Sha256,
                &Binding.Launch.JobId,
                &Binding.Launch,
            )
            .await?;
            return Ok(None);
        }
        let Bytes = serde_json::to_vec(&Binding.Launch).map_err(|_| Fault("Pty.Config"))?;
        if Bytes.len() > LimitPtyFrameBytes as usize {
            return Err(Fault("Pty.Frame"));
        }
        // The holder must not inherit a descriptor passed to another sandbox.
        let mut Child = crate::Worktree::Exclusively(|| {
            tokio::process::Command::new(&self.Holder.Path)
                .arg("--directory")
                .arg(&Binding.Directory)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|_| Fault("Pty.Spawn"))
        })?;
        let mut Input = Child.stdin.take().ok_or_else(|| Fault("Pty.Spawn"))?;
        let mut Output = Child.stdout.take().ok_or_else(|| Fault("Pty.Spawn"))?;
        tokio::time::timeout(super::HolderStartup, async {
            Input
                .write_all(&Bytes)
                .await
                .map_err(|_| Fault("Pty.Transport"))?;
            drop(Input);
            let mut Ready = [0; 6];
            Output
                .read_exact(&mut Ready)
                .await
                .map_err(|_| Fault("Pty.Spawn"))?;
            if &Ready != b"ready\n" {
                return Err(Fault("Pty.Spawn"));
            }
            Ok(())
        })
        .await
        .map_err(|_| Fault("Pty.Timeout"))??;
        Ok(Some(Child))
    }
}

#[async_trait]
impl JobExecutor for TerminalJobExecutor {
    fn Specification(&self) -> JobExecutorSpec {
        self.Spec.clone()
    }
    /// A folder Session works on the operator's device, where Jobs do not run.
    fn SpecificationFor(&self, Snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        Snapshot.Folder.is_none().then(|| self.Specification())
    }
    fn Recoverable(&self) -> bool {
        true
    }
    fn WorkspaceGate(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryServerPorts::WorkspaceGate>>> {
        self.Tools.JobWorkspace(Context)
    }
    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        self.Client(Context)?
            .Request(PtyOperation::Stop(PtyStop {
                Kind: "Stop".into(),
            }))
            .await?;
        Ok(())
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        let Preview = self
            .Tools
            .Prepare(Context, &Self::Call(Input))
            .await?
            .ok_or_else(|| Fault("Pty.Config"))?;
        let ToolPreview::Command(Command) = &Preview else {
            return Err(Fault("Pty.Config"));
        };
        Ok(JobPlan {
            Kind: self.Spec.Kind.clone(),
            ExecutorDigest: self.Spec.ImplementationDigest.clone(),
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            TimeoutSeconds: Command.Command.TimeoutSeconds,
            OutputLimitBytes: Command.Command.OutputLimitBytes,
            Prepared: json!(Preview),
        })
    }

    async fn Bind(&self, Context: &JobContext, Plan: &JobPlan) -> Result<Option<JobBinding>> {
        let Workspace = self.Tools.Workspace(Context)?;
        let WorkspaceId = Context.WorkspaceId.clone();
        let SessionId = Context.SessionId.clone();
        let JobId = Context.JobId.clone();
        let Execution = self.Execution.clone();
        let Call = Self::Call(&Plan.Input);
        let Size =
            serde_json::from_value(Plan.Input["Size"].clone()).map_err(|_| Fault("Pty.Size"))?;
        let mut Launch = tokio::task::spawn_blocking(move || {
            PtyLaunchConfig::Prepare(
                Workspace,
                WorkspaceId,
                SessionId,
                JobId,
                Execution,
                Call,
                Size,
            )
        })
        .await
        .map_err(|_| Fault("Pty.Task"))??;
        if json!(Launch.Preview) != Plan.Prepared || Launch.Setsid.Sha256 != self.Setsid.Sha256 {
            return Err(Fault("Pty.PreviewChanged"));
        }
        let Ticket = Launch.Ticket()?;
        Ok(Some(JobBinding {
            ExecutorDigest: Plan.ExecutorDigest.clone(),
            ExpiresAt: Ticket.ExpiresAt,
            Value: json!(Binding {
                Directory: self.Root.join(&Context.JobId),
                Launch
            }),
        }))
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        _Plan: &JobPlan,
        _Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Binding = self.Binding(Context)?;
        if Context
            .Control
            .Stopping
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Fault("Job.Detached"));
        }
        if !Context.Recovering && Context.Control.Cancel.is_cancelled() {
            return Ok(JobOutcome {
                Content: json!({"Code":"Run.Cancelled"}),
                IsError: true,
                Artifacts: vec![],
                Receipt: None,
            });
        }
        let _Holder = if Context.Recovering {
            None
        } else {
            self.Launch(&Binding).await?
        };
        let Client = self.Client(Context)?;
        let mut After = "0".to_owned();
        let mut Stopped = false;
        loop {
            if Context
                .Control
                .Stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault("Job.Detached"));
            }
            if Context.Control.Cancel.is_cancelled() && !Stopped {
                Client
                    .Request(PtyOperation::Stop(PtyStop {
                        Kind: "Stop".into(),
                    }))
                    .await?;
                Stopped = true;
            }
            let View = Client
                .Request(Read(&After, LimitPtyViewMilliseconds))
                .await?;
            After = View.NextCursor.clone();
            if View.State != PtyState::Running {
                let View = Client.Request(Read("0", 0)).await?;
                if View.FaultCode.as_deref() == Some("Pty.InputUnknown") {
                    return Err(Fault("Pty.InputUnknown"));
                }
                let Bytes = STANDARD
                    .decode(&View.Data)
                    .map_err(|_| Fault("Pty.Output"))?;
                let Text = SafeText(&Bytes);
                return Ok(JobOutcome {
                    Content: json!({"State":View.State,"ExitCode":View.ExitCode,"Signal":View.Signal,"FaultCode":View.FaultCode,"Text":Text,"Truncated":View.Gap,"ExternalStatus":View.ExternalStatus}),
                    IsError: View.State != PtyState::Exited || View.ExitCode != Some(0),
                    Artifacts: vec![],
                    Receipt: None,
                });
            }
        }
    }

    async fn Observe(&self, Context: &JobContext, After: &str) -> Result<JobObservation> {
        let View = self.Client(Context)?.Request(Read(After, 0)).await?;
        let Bytes = STANDARD
            .decode(&View.Data)
            .map_err(|_| Fault("Pty.Output"))?;
        let mut Text = SafeText(&Bytes);
        let Omitted = Text.len() > LimitJobObservationTextBytes as usize;
        if Omitted {
            Text = Text.split_off(
                Text.ceil_char_boundary(Text.len() - LimitJobObservationTextBytes as usize),
            );
        }
        Ok(JobObservation {
            Truncated: Omitted || View.Gap,
            Value: json!(View),
            Text,
        })
    }

    fn ValidateInteraction(&self, Operation: &Value) -> Result<()> {
        ArmillaryProtocol::ValidateDocument("TerminalInteraction", Operation)
            .map_err(|_| Fault("Pty.Request"))?;
        if Operation["Kind"] == "Input" {
            let Bytes = STANDARD
                .decode(
                    Operation["Data"]
                        .as_str()
                        .ok_or_else(|| Fault("Pty.Request"))?,
                )
                .map_err(|_| Fault("Pty.Request"))?;
            if Bytes.is_empty() || Bytes.len() > LimitPtyInputBytes as usize {
                return Err(Fault("Pty.InputLimit"));
            }
        }
        Ok(())
    }

    async fn Interact(
        &self,
        Context: &JobContext,
        Request: &JobInteractionRequest,
    ) -> Result<Value> {
        self.ValidateInteraction(&Request.Operation)?;
        let mut Value = Request.Operation.clone();
        Value["Sequence"] = json!(Request.Sequence);
        let Operation = serde_json::from_value(Value).map_err(|_| Fault("Pty.Request"))?;
        Ok(json!(self.Client(Context)?.Request(Operation).await?))
    }
}

fn Verify(Executable: &Executable) -> Result<()> {
    if Digest(&std::fs::read(&Executable.Path).map_err(|_| Fault("Pty.Config"))?)
        != Executable.Sha256
    {
        return Err(Fault("Pty.Config"));
    }
    Ok(())
}

fn Read(After: &str, WaitMilliseconds: u64) -> PtyOperation {
    PtyOperation::Read(PtyRead {
        Kind: "Read".into(),
        After: After.into(),
        WaitMilliseconds,
    })
}

fn SafeText(Bytes: &[u8]) -> String {
    String::from_utf8_lossy(Bytes)
        .chars()
        .flat_map(|Character| {
            if Character.is_control() && Character != '\n' && Character != '\t' {
                Character.escape_default().collect::<Vec<_>>()
            } else {
                vec![Character]
            }
        })
        .collect()
}
