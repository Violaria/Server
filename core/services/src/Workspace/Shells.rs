//! Shells: interactive terminals on devices. The device holds each shell and
//! its output; the Host passes operations to it, for the Job kind `Shell` of
//! a Session and for operators.
use super::*;
use crate::DeviceJobs::{Answer, Chosen, Remote};
use crate::Folders::Devices;
use ArmillaryProtocol::{
    DeviceAbility, DeviceCall, DeviceCallKind, DeviceMembership, DeviceShellInput, DeviceShellList,
    DeviceShellListing, DeviceShellOpen, DeviceShellOperation, DeviceShellRead, DeviceShellResize,
    DeviceShellStart, DeviceShellStop, DeviceShellView, DeviceView, PtySize, PtyState,
    ShellJobInput, TerminalInteraction, ToolCall,
};
use ArmillaryServerPorts::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, PermissionRules::NamesDevice,
};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// The Job kind, and the name of the calls devices run for shells.
const Kind: &str = "Shell";
/// The longest a shell Job may run, in hours.
const Hours: u64 = 24 * 7;
/// The output a finished shell Job keeps.
const Tail: u64 = 64 << 10;
/// How long one read waits on the device for output.
const Wait: u64 = 2000;
/// Between two attempts to reach a device that went away.
const Retry: Duration = Duration::from_secs(2);
/// The size of a shell that names none.
const Size: PtySize = PtySize {
    Rows: 40,
    Columns: 120,
};

fn Identity() -> Fault {
    Fault::New(
        "Execution.Identity",
        "The shell differs from the approved Job",
    )
}
fn Unexpected() -> Fault {
    Fault::New(
        "Tool.InvalidResult",
        "The device answered with something else than a shell",
    )
}
fn Open(Start: &DeviceShellStart) -> DeviceShellOperation {
    DeviceShellOperation::Open(DeviceShellOpen {
        Kind: "Open".into(),
        Program: Start.Program.clone(),
        Cwd: Start.Cwd.clone(),
        Size: Start.Size.clone(),
    })
}
fn Read(After: &str, WaitMilliseconds: u64) -> DeviceShellOperation {
    DeviceShellOperation::Read(DeviceShellRead {
        Kind: "Read".into(),
        After: After.into(),
        WaitMilliseconds,
    })
}
fn Stop() -> DeviceShellOperation {
    DeviceShellOperation::Stop(DeviceShellStop {
        Kind: "Stop".into(),
    })
}

/// Passes one operation to a shell of a device, which must be online.
async fn Operate(
    Devices: &Devices,
    Session: Option<&str>,
    Cancel: &CancellationToken,
    Device: &str,
    Shell: &str,
    Operation: &DeviceShellOperation,
) -> Result<ArmillaryProtocol::DeviceReply> {
    let Call = DeviceCall {
        Project: None,
        Id: ArmillaryServerPorts::Id(),
        Kind: DeviceCallKind::Shell,
        Path: None,
        Call: Some(ToolCall {
            Id: Shell.into(),
            Name: Kind.into(),
            Arguments: json!({"Shell": Shell, "Operation": Operation}),
        }),
        Preview: None,
    };
    Answer(match Session {
        Some(Id) => Devices.RunFor(Id, Cancel, Device, Call).await?,
        None => Devices.Run(Cancel, Device, Call).await,
    })
}
async fn Shown(
    Devices: &Devices,
    Cancel: &CancellationToken,
    Device: &str,
    Shell: &str,
    Operation: &DeviceShellOperation,
) -> Result<DeviceShellView> {
    Operate(Devices, None, Cancel, Device, Shell, Operation)
        .await?
        .Shell
        .ok_or_else(Unexpected)
}

/// Output as text without the control characters of the terminal.
fn Text(Data: &str) -> Result<String> {
    let Bytes = STANDARD.decode(Data).map_err(|_| Unexpected())?;
    let Stripped = Strip(&Bytes);
    Ok(String::from_utf8_lossy(&Stripped)
        .chars()
        .filter(|Character| !Character.is_control() || matches!(Character, '\n' | '\t'))
        .collect())
}
/// Removes escape sequences: CSI, OSC and two-byte escapes.
fn Strip(Bytes: &[u8]) -> Vec<u8> {
    let mut Out = Vec::with_capacity(Bytes.len());
    let mut Index = 0;
    while Index < Bytes.len() {
        match Bytes[Index] {
            0x1b if Bytes.get(Index + 1) == Some(&b'[') => {
                Index += 2;
                while Index < Bytes.len() && !(0x40..=0x7e).contains(&Bytes[Index]) {
                    Index += 1;
                }
                Index += 1;
            }
            0x1b if Bytes.get(Index + 1) == Some(&b']') => {
                Index += 2;
                while Index < Bytes.len() && Bytes[Index] != 0x07 {
                    if Bytes[Index] == 0x1b && Bytes.get(Index + 1) == Some(&b'\\') {
                        Index += 1;
                        break;
                    }
                    Index += 1;
                }
                Index += 1;
            }
            0x1b => Index += 2,
            b'\r' if Bytes.get(Index + 1) == Some(&b'\n') => Index += 1,
            Byte => {
                Out.push(Byte);
                Index += 1;
            }
        }
    }
    Out
}

/// What the approved Job holds.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    Device: Chosen,
    Program: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    Cwd: Option<String>,
    Size: PtySize,
    Isolation: String,
}

pub(crate) struct ShellJobs {
    Devices: Devices,
    Store: Store,
    PerSession: u32,
}
impl ShellJobs {
    pub(crate) fn New(Devices: Devices, Store: Store, PerSession: u32) -> Self {
        Self {
            Devices,
            Store,
            PerSession,
        }
    }
    fn Details(Context: &JobContext) -> Result<Prepared> {
        let Bound = Context.Binding.as_ref().ok_or_else(Identity)?;
        serde_json::from_value(Bound.Value.clone()).map_err(|_| Identity())
    }
    async fn Shown(
        &self,
        Context: &JobContext,
        Cancel: &CancellationToken,
        Device: &str,
        Shell: &str,
        Operation: &DeviceShellOperation,
    ) -> Result<DeviceShellView> {
        Operate(
            &self.Devices,
            Some(&Context.SessionId),
            Cancel,
            Device,
            Shell,
            Operation,
        )
        .await?
        .Shell
        .ok_or_else(Unexpected)
    }
}

/// The device a shell opens on: the one the pattern names, that the Recipe
/// grants shells and whose operator allows them.
fn Choose<'a>(
    Devices: &'a [DeviceView],
    Pattern: &str,
    Recipe: &ArmillaryProtocol::AgentRecipe,
) -> Result<&'a DeviceView> {
    let Named: Vec<&DeviceView> = Devices
        .iter()
        .filter(|View| Pattern != "*" && NamesDevice(Pattern, &Remote(View)))
        .collect();
    let [Device] = Named[..] else {
        return Err(Fault::New(
            "Device.NotFound",
            "The pattern names no single device of the Session's principal",
        )
        .Param("Device", Pattern));
    };
    crate::DeviceGrants::DeviceGrants::Of(Recipe).Require(Device, DeviceAbility::Shell)?;
    if Device.Membership != DeviceMembership::Active || !Device.Online {
        return Err(Fault::New("Workspace.Offline", "The device is offline"));
    }
    if Device
        .Capabilities
        .as_ref()
        .and_then(|Capabilities| Capabilities.ShellAccess)
        != Some(true)
    {
        return Err(Fault::New(
            "Shell.Disabled",
            "The device's operator does not allow shells",
        ));
    }
    Ok(Device)
}

/// The input schema with the definitions it refers to written out.
fn InputSchema() -> Value {
    let Schema =
        serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("Protocol schemas");
    let mut Input = Schema["$defs"]["ShellJobInput"].clone();
    Input["properties"]["Size"] = Schema["$defs"]["PtySize"].clone();
    Input
}

#[async_trait]
impl JobExecutor for ShellJobs {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: Kind.into(),
            InputSchema: InputSchema(),
            ImplementationDigest: ArmillaryServerPorts::Digest(Kind.as_bytes()),
        }
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        ArmillaryProtocol::ValidateDocument("ShellJobInput", Input)
            .map_err(|_| Fault::New("Execution.Input", "Invalid shell input"))?;
        let mut Request: ShellJobInput =
            serde_json::from_value(Input.clone()).map_err(|_| Identity())?;
        let Devices = self.Store.SessionDevices(&Context.SessionId).await?;
        let Device = Choose(&Devices, &Request.Device, &Context.Snapshot.Recipe)?;
        if let Some(Binding) = self
            .Devices
            .Identity
            .DispatchBinding(&Context.SessionId)
            .await?
        {
            let Place = Context
                .Snapshot
                .Folder
                .as_ref()
                .filter(|F| F.Id == Binding.Identity.FolderId && F.DeviceId == Device.Id)
                .ok_or_else(Identity)?;
            if Request.Cwd.as_ref().is_some_and(|Cwd| Cwd != &Place.Path) {
                return Err(Identity());
            }
            Request.Cwd = Some(Place.Path.clone());
        }
        let Running = self
            .Store
            .ActiveJobs(Some(&Context.SessionId), None)
            .await?
            .iter()
            .filter(|Job| Job.Kind == Kind)
            .count();
        if Running >= self.PerSession as usize {
            return Err(
                Fault::New("Shell.Limit", "The Session runs as many shells as it may")
                    .Param("Limit", self.PerSession),
            );
        }
        let Program = Request
            .Program
            .clone()
            .or_else(|| {
                Device
                    .Capabilities
                    .as_ref()
                    .and_then(|Capabilities| Capabilities.Shell.clone())
            })
            .ok_or_else(|| Fault::New("Execution.Input", "The device reports no shell"))?;
        let Specification = self.Specification();
        Ok(JobPlan {
            Kind: Specification.Kind,
            ExecutorDigest: Specification.ImplementationDigest,
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            TimeoutSeconds: Hours * 3600,
            OutputLimitBytes: Tail,
            Prepared: json!(Prepared {
                Device: Chosen::Of(Device),
                Program,
                Cwd: Request.Cwd,
                Size: Request.Size.unwrap_or(Size),
                Isolation: "None".into(),
            }),
        })
    }

    fn Recoverable(&self) -> bool {
        true
    }

    /// The device is online and holds no shell for the Job.
    fn Ended(&self, Error: &Fault) -> bool {
        Error.Code == "Shell.NotFound"
    }

    async fn Bind(&self, _Context: &JobContext, Plan: &JobPlan) -> Result<Option<JobBinding>> {
        let Approved: Prepared =
            serde_json::from_value(Plan.Prepared.clone()).map_err(|_| Identity())?;
        Ok(Some(JobBinding {
            ExecutorDigest: Plan.ExecutorDigest.clone(),
            ExpiresAt: chrono::Utc::now().timestamp_millis().max(0) as u64
                + Plan.TimeoutSeconds * 1000,
            Value: json!(Approved),
        }))
    }

    async fn Observe(&self, Context: &JobContext, After: &str) -> Result<JobObservation> {
        let Data = Self::Details(Context)?;
        let View = self
            .Shown(
                Context,
                &CancellationToken::new(),
                &Data.Device.Id,
                &Context.JobId,
                &Read(After, 0),
            )
            .await?;
        let mut Shown = Text(&View.Data)?;
        let Omitted = Shown.len() > ArmillaryProtocol::LimitJobObservationTextBytes as usize;
        if Omitted {
            Shown = Shown.split_off(Shown.ceil_char_boundary(
                Shown.len() - ArmillaryProtocol::LimitJobObservationTextBytes as usize,
            ));
        }
        Ok(JobObservation {
            Truncated: Omitted || View.Gap,
            Value: json!(View),
            Text: Shown,
        })
    }

    fn ValidateInteraction(&self, Operation: &Value) -> Result<()> {
        ArmillaryProtocol::ValidateDocument("TerminalInteraction", Operation)
            .map_err(|_| Fault::New("Pty.Request", "Invalid terminal interaction"))
    }

    async fn Interact(
        &self,
        Context: &JobContext,
        Request: &JobInteractionRequest,
    ) -> Result<Value> {
        self.ValidateInteraction(&Request.Operation)?;
        let Data = Self::Details(Context)?;
        let Key = format!("Job:{}", Request.Sequence);
        let Operation = match serde_json::from_value(Request.Operation.clone())
            .map_err(|_| Fault::New("Pty.Request", "Invalid terminal interaction"))?
        {
            TerminalInteraction::Input(Input) => DeviceShellOperation::Input(DeviceShellInput {
                Kind: "Input".into(),
                Key,
                Data: Input.Data,
            }),
            TerminalInteraction::Resize(Resize) => {
                DeviceShellOperation::Resize(DeviceShellResize {
                    Kind: "Resize".into(),
                    Key,
                    Size: Resize.Size,
                })
            }
        };
        let View = self
            .Shown(
                Context,
                &CancellationToken::new(),
                &Data.Device.Id,
                &Context.JobId,
                &Operation,
            )
            .await?;
        Ok(json!({"State": View.State, "Applied": View.Applied, "NextCursor": View.NextCursor}))
    }

    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        let Data = Self::Details(Context)?;
        self.Shown(
            Context,
            &CancellationToken::new(),
            &Data.Device.Id,
            &Context.JobId,
            &Stop(),
        )
        .await
        .map(|_| ())
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        _Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Data = Self::Details(Context)?;
        let Device = Data.Device.Id.clone();
        let Cancel = &Context.Control.Cancel;
        let Failure = |Code: &str| JobOutcome {
            Content: json!({"Code": Code}),
            IsError: true,
            Artifacts: vec![],
            Receipt: None,
        };
        if !Context.Recovering {
            if Cancel.is_cancelled() {
                return Ok(Failure("Run.Cancelled"));
            }
            let Start = DeviceShellStart {
                Program: Some(Data.Program.clone()),
                Cwd: Data.Cwd.clone(),
                Size: Data.Size.clone(),
            };
            match self
                .Shown(Context, Cancel, &Device, &Context.JobId, &Open(&Start))
                .await
            {
                Ok(_) => {}
                Err(Error) if Error.Code == "Run.Cancelled" => {
                    return Ok(Failure("Run.Cancelled"));
                }
                Err(Error) => return Ok(Failure(&Error.Code)),
            }
            Output
                .Append(
                    "Stdout",
                    &format!(
                        "#{} {}: {}\n",
                        Data.Device.Number, Data.Device.Name, Data.Program
                    ),
                    false,
                )
                .await?;
        }
        // Follows the shell until it ends, through lost connections.
        let Quiet = CancellationToken::new();
        let mut After = "0".to_owned();
        let mut Stopped = false;
        let View = loop {
            if Context
                .Control
                .Stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::New("Job.Detached", "The Host is stopping"));
            }
            if Cancel.is_cancelled() && !Stopped {
                Stopped = self
                    .Shown(Context, &Quiet, &Device, &Context.JobId, &Stop())
                    .await
                    .is_ok();
            }
            match self
                .Shown(
                    Context,
                    &Quiet,
                    &Device,
                    &Context.JobId,
                    &Read(&After, Wait),
                )
                .await
            {
                Ok(View) if View.State == PtyState::Running => After = View.NextCursor,
                Ok(View) => break View,
                Err(Error) if Error.Code.starts_with("Sandbox.") => return Err(Error),
                Err(Error) if Error.Code == "Shell.NotFound" => {
                    return Ok(Failure("Shell.Lost"));
                }
                Err(_) => {
                    tokio::select! {
                        () = tokio::time::sleep(Retry) => {}
                        () = Cancel.cancelled(), if !Stopped => {}
                    }
                }
            }
        };
        let Next: u64 = View.NextCursor.parse().map_err(|_| Unexpected())?;
        let First: u64 = View.FirstCursor.parse().map_err(|_| Unexpected())?;
        let From = Next.saturating_sub(Tail).max(First);
        let Last = self
            .Shown(
                Context,
                &Quiet,
                &Device,
                &Context.JobId,
                &Read(&From.to_string(), 0),
            )
            .await
            .unwrap_or(View);
        Ok(JobOutcome {
            Content: json!({
                "State": Last.State,
                "ExitCode": Last.ExitCode,
                "Text": Text(&Last.Data)?,
                "Truncated": Last.Gap || From > First,
            }),
            IsError: Last.State != PtyState::Exited || Last.ExitCode != Some(0),
            Artifacts: vec![],
            Receipt: None,
        })
    }
}

impl WorkspaceService {
    /// A device of the caller's principal, for an operator.
    async fn ShellDevice(&self, Caller: &Caller, Device: &str) -> Result<DeviceView> {
        if self.Store.SandboxDevice(Device).await? {
            return Err(Fault::New("Device.NotFound", "No such device"));
        }
        self.Store
            .Devices(Caller.Owner())
            .await?
            .into_iter()
            .find(|View| View.Id == Device)
            .ok_or_else(|| Fault::New("Device.NotFound", "No such device"))
    }
    pub async fn OpenShell(
        &self,
        Caller: &Caller,
        Device: &str,
        Start: &DeviceShellStart,
    ) -> Result<DeviceShellView> {
        let View = self.ShellDevice(Caller, Device).await?;
        if View
            .Capabilities
            .as_ref()
            .and_then(|Capabilities| Capabilities.ShellAccess)
            != Some(true)
        {
            return Err(Fault::New(
                "Shell.Disabled",
                "The device's operator does not allow shells",
            ));
        }
        Shown(
            &self.Folders,
            &CancellationToken::new(),
            &View.Id,
            &ArmillaryServerPorts::Id(),
            &Open(Start),
        )
        .await
    }
    pub async fn ListShells(&self, Caller: &Caller, Device: &str) -> Result<DeviceShellList> {
        let View = self.ShellDevice(Caller, Device).await?;
        let Listing = DeviceShellOperation::List(DeviceShellListing {
            Kind: "List".into(),
        });
        Operate(
            &self.Folders,
            None,
            &CancellationToken::new(),
            &View.Id,
            "*",
            &Listing,
        )
        .await?
        .Shells
        .ok_or_else(Unexpected)
    }
    pub async fn OperateShell(
        &self,
        Caller: &Caller,
        Device: &str,
        Shell: &str,
        Operation: &DeviceShellOperation,
    ) -> Result<DeviceShellView> {
        if matches!(
            Operation,
            DeviceShellOperation::Open(_) | DeviceShellOperation::List(_)
        ) {
            return Err(Fault::New(
                "Request.Invalid",
                "OperateShell reads, writes, resizes or stops a shell",
            ));
        }
        let View = self.ShellDevice(Caller, Device).await?;
        Shown(
            &self.Folders,
            &CancellationToken::new(),
            &View.Id,
            Shell,
            Operation,
        )
        .await
    }
}
