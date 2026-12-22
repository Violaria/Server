//! Remote commands: Jobs that run a registered program on a device of the
//! Session's principal, chosen by name or by what the command needs.
use crate::Folders::{Devices, Outcome};
use crate::*;
use ArmillaryProtocol::{
    DeviceCall, DeviceCallKind, DeviceMembership, DeviceNeeds, DeviceReply, DeviceView,
    RemoteCommandInput, ToolCall, ToolPreview,
};
use ArmillaryServerPorts::JobRegistration::DeviceOperation;
use ArmillaryServerPorts::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput,
    PermissionRules::{NamesDevice, RemoteDevice},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// The Job kind.
const Kind: &str = "RemoteCommand";
/// How long an approved command waits for its device to come online.
const Return: Duration = Duration::from_secs(60);
/// Between two looks for a device that is offline.
const Poll: Duration = Duration::from_secs(2);

/// What the approved Job holds: the device, the folder and the command preview.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    Device: Chosen,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    Folder: Option<String>,
    Preview: ToolPreview,
}
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Chosen {
    pub(crate) Id: String,
    pub(crate) Number: u64,
    pub(crate) Name: String,
}
impl Chosen {
    pub(crate) fn Of(View: &DeviceView) -> Self {
        Self {
            Id: View.Id.clone(),
            Number: View.Number,
            Name: View.Name.clone(),
        }
    }
}

pub(crate) struct RemoteCommand {
    Devices: Devices,
    Store: Store,
}
impl RemoteCommand {
    pub(crate) fn New(Devices: Devices, Store: Store) -> Self {
        Self { Devices, Store }
    }
}

fn Identity() -> Fault {
    Fault::New(
        "Execution.Identity",
        "The remote command differs from the approved Job",
    )
}
fn Failure(Code: &str) -> JobOutcome {
    JobOutcome {
        Content: json!({"Code": Code}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}
/// The call a device runs for the command.
fn Call(Command: &RemoteCommandInput) -> ToolCall {
    let mut Arguments = json!({"Program": Command.Program, "Arguments": Command.Arguments});
    if let Some(Cwd) = &Command.Cwd {
        Arguments["Cwd"] = json!(Cwd);
    }
    if let Some(Timeout) = Command.TimeoutSeconds {
        Arguments["TimeoutSeconds"] = json!(Timeout);
    }
    ToolCall {
        Id: "remote".into(),
        Name: Kind.into(),
        Arguments,
    }
}
pub(crate) fn Answer(Outcome: Outcome) -> Result<DeviceReply> {
    match Outcome {
        Outcome::Reply(Reply) => match Reply.Fault {
            Some(Fault) => Err(Fault::New(&Fault.Code, Fault.Message)),
            None => Ok(*Reply),
        },
        Outcome::Offline | Outcome::Lost => Err(Fault::New(
            "Workspace.Offline",
            "The device is offline; its commands are not available",
        )),
        Outcome::Cancelled => Err(Fault::Cancelled()),
    }
}

/// Why a device cannot run a command; empty when it can.
pub(crate) fn Lacks(
    Device: &DeviceView,
    Program: &str,
    Needs: Option<&DeviceNeeds>,
) -> Vec<&'static str> {
    let mut Reasons = vec![];
    if Device.Membership != DeviceMembership::Active {
        Reasons.push("Membership");
    }
    if !Device.Online {
        Reasons.push("Offline");
    }
    if !Device
        .Programs
        .iter()
        .any(|Entry| Entry.Name == Program && Entry.Allowed)
    {
        Reasons.push("Program");
    }
    let Capabilities = Device.Capabilities.as_ref();
    let Gpus = Capabilities.map_or(&[][..], |Capabilities| &Capabilities.Gpus[..]);
    if let Some(Needs) = Needs {
        if Needs.Gpu == Some(true) && Gpus.is_empty() {
            Reasons.push("Gpu");
        }
        if Needs.MinMemoryBytes.is_some_and(|Least| {
            Capabilities
                .and_then(|Capabilities| Capabilities.MemoryBytes)
                .is_none_or(|Memory| Memory < Least)
        }) {
            Reasons.push("Memory");
        }
        if Needs.MinGpuMemoryBytes.is_some_and(|Least| {
            !Gpus
                .iter()
                .any(|Gpu| Gpu.MemoryBytes.is_some_and(|Memory| Memory >= Least))
        }) {
            Reasons.push("GpuMemory");
        }
        if Needs
            .Platform
            .as_ref()
            .is_some_and(|Platform| *Platform != Device.Platform)
        {
            Reasons.push("Platform");
        }
    }
    Reasons
}

impl RemoteCommand {
    /// The device that runs the command: the one named, else among those that
    /// meet its needs, else the device of the Session's folder.
    async fn Choose(
        &self,
        Context: &SessionContext,
        Command: &RemoteCommandInput,
    ) -> Result<DeviceView> {
        if Command.Device.is_some() && Command.Needs.is_some() {
            return Err(Fault::New(
                "Request.Invalid",
                "A remote command names a device or what it needs, not both",
            ));
        }
        let Devices = self.Store.SessionDevices(&Context.SessionId).await?;
        let Named: Vec<&DeviceView> = match (&Command.Device, &Command.Needs) {
            (Some(Pattern), _) => Devices
                .iter()
                .filter(|View| Pattern != "*" && NamesDevice(Pattern, &Remote(View)))
                .collect(),
            (None, Some(_)) => Devices.iter().collect(),
            (None, None) => {
                let Folder = self.Store.Folder(&Context.WorkspaceId).await?;
                Devices
                    .iter()
                    .filter(|View| {
                        Folder
                            .as_ref()
                            .is_some_and(|Folder| Folder.DeviceId == View.Id)
                    })
                    .collect()
            }
        };
        let Grants = crate::DeviceGrants::DeviceGrants::Of(&Context.Snapshot.Recipe);
        if Command.Device.is_some()
            && let Some(Refused) = Named
                .iter()
                .find(|View| !Grants.Allows(&View.Id, &ArmillaryProtocol::DeviceAbility::Commands))
        {
            return Err(Grants
                .Require(Refused, ArmillaryProtocol::DeviceAbility::Commands)
                .expect_err("Not granted"));
        }
        let Lacking: Vec<(&DeviceView, Vec<&str>)> = Named
            .iter()
            .map(|View| {
                let mut Reasons = Lacks(View, &Command.Program, Command.Needs.as_ref());
                if !Grants.Allows(&View.Id, &ArmillaryProtocol::DeviceAbility::Commands) {
                    Reasons.push("NotGranted");
                }
                (*View, Reasons)
            })
            .collect();
        Lacking
            .iter()
            .filter(|(_, Reasons)| Reasons.is_empty())
            .map(|(View, _)| *View)
            .min_by_key(|View| (View.Jobs, View.Number))
            .cloned()
            .ok_or_else(|| {
                let Reasons: Vec<String> = Lacking
                    .iter()
                    .map(|(View, Reasons)| {
                        format!("#{} {}: {}", View.Number, View.Name, Reasons.join(", "))
                    })
                    .collect();
                Fault::New(
                    "Device.NoneAvailable",
                    "No device of the Session's principal can run this command",
                )
                .Param("Reasons", Reasons)
            })
    }

    fn Details(Context: &JobContext) -> Result<Prepared> {
        let Bound = Context.Binding.as_ref().ok_or_else(Identity)?;
        serde_json::from_value(Bound.Value.clone()).map_err(|_| Identity())
    }

    async fn Send(
        &self,
        Session: &str,
        Cancel: &CancellationToken,
        Device: &str,
        Call: DeviceCall,
    ) -> Result<Outcome> {
        if self.Store.SandboxBound(Session).await? {
            return self.Devices.RunFor(Session, Cancel, Device, Call).await;
        }
        if self.Store.SandboxDevice(Device).await? {
            return Err(Identity());
        }
        Ok(Send(&self.Devices, Cancel, Device, Call).await)
    }
}

/// Sends `call` once the device is online, or fails when it does not come
/// back in time.
pub(crate) async fn Send(
    Devices: &Devices,
    Cancel: &CancellationToken,
    Device: &str,
    Call: DeviceCall,
) -> Outcome {
    let Since = tokio::time::Instant::now();
    while !Devices.Reached(Device) && Since.elapsed() < Return {
        tokio::select! {
            () = tokio::time::sleep(Poll) => {}
            () = Cancel.cancelled() => return Outcome::Cancelled,
        }
    }
    Devices.Run(Cancel, Device, Call).await
}

pub(crate) fn Remote(View: &DeviceView) -> RemoteDevice {
    RemoteDevice {
        Id: View.Id.clone(),
        Number: View.Number,
        Name: View.Name.clone(),
    }
}

/// The input schema with the definitions it refers to written out.
fn InputSchema() -> Value {
    let Schema =
        serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("Protocol schemas");
    let Definitions = &Schema["$defs"];
    let mut Input = Definitions["RemoteCommandInput"].clone();
    let mut Needs = Definitions["DeviceNeeds"].clone();
    Needs["properties"]["Platform"] = Definitions["DevicePlatform"].clone();
    Input["properties"]["Needs"] = Needs;
    Input
}

#[async_trait]
impl JobExecutor for RemoteCommand {
    fn DeviceOperation(&self) -> Option<DeviceOperation> {
        Some(DeviceOperation::Command)
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: Kind.into(),
            InputSchema: InputSchema(),
            ImplementationDigest: ArmillaryServerPorts::Digest(Kind.as_bytes()),
        }
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        ArmillaryProtocol::ValidateDocument("RemoteCommandInput", Input)
            .map_err(|_| Fault::New("Execution.Input", "Invalid remote command input"))?;
        let mut Command: RemoteCommandInput =
            serde_json::from_value(Input.clone()).map_err(|_| Identity())?;
        if let Some(Binding) = self.Store.SandboxSession(&Context.SessionId).await? {
            let Folder = Context
                .Snapshot
                .Folder
                .as_ref()
                .filter(|F| {
                    F.Id == Binding.Identity.FolderId && F.DeviceId == Binding.Identity.DeviceId
                })
                .ok_or_else(Identity)?;
            if Command
                .Folder
                .as_ref()
                .is_some_and(|Path| Path != &Folder.Path)
            {
                return Err(Identity());
            }
            Command.Folder = Some(Folder.Path.clone());
        }
        let Device = self.Choose(Context, &Command).await?;
        if let Some(Path) = &Command.Folder {
            crate::Workspace::Folders::Writable(&Device, Path)?;
        }
        let Request = DeviceCall {
            Project: None,
            Id: ArmillaryServerPorts::Id(),
            Kind: DeviceCallKind::Prepare,
            Path: Command.Folder.clone(),
            Call: Some(Call(&Command)),
            Preview: None,
        };
        let Reply = Answer(
            self.Send(
                &Context.SessionId,
                &Context.Control.Cancel,
                &Device.Id,
                Request,
            )
            .await?,
        )?;
        let Some(ToolPreview::Command(Preview)) = Reply.Preview else {
            return Err(Fault::New(
                "Tool.InvalidResult",
                "The device answered with something else than a command preview",
            ));
        };
        let Shown = &Preview.Command;
        if Shown.ProgramId != Command.Program || Shown.Arguments != Command.Arguments {
            return Err(Identity());
        }
        if !Device.Programs.iter().any(|Program| {
            Program.Allowed
                && Program.Name == Shown.ProgramId
                && Program.Sha256 == Shown.ProgramSha256
        }) {
            return Err(Fault::New(
                "Execution.Changed",
                "The program of the device changed since it was allowed",
            ));
        }
        let Preview = ToolPreview::Command(Preview);
        ArmillaryServerPorts::ValidatePreview(&Preview)?;
        let (TimeoutSeconds, OutputLimitBytes) = match &Preview {
            ToolPreview::Command(Preview) => (
                Preview.Command.TimeoutSeconds,
                Preview.Command.OutputLimitBytes,
            ),
            _ => unreachable!(),
        };
        let Specification = self.Specification();
        Ok(JobPlan {
            Kind: Specification.Kind,
            ExecutorDigest: Specification.ImplementationDigest,
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            TimeoutSeconds,
            OutputLimitBytes,
            Prepared: json!(Prepared {
                Device: Chosen::Of(&Device),
                Folder: Command.Folder,
                Preview,
            }),
        })
    }

    fn Recoverable(&self) -> bool {
        true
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

    async fn Observe(&self, Context: &JobContext, _After: &str) -> Result<JobObservation> {
        let Data = Self::Details(Context)?;
        // The call is a question of its own about the Job the call names.
        let Request = DeviceCall {
            Project: None,
            Id: ArmillaryServerPorts::Id(),
            Kind: DeviceCallKind::Observe,
            Path: None,
            Call: Some(ToolCall {
                Id: Context.JobId.clone(),
                Name: Kind.into(),
                Arguments: json!({}),
            }),
            Preview: None,
        };
        let Cancel = CancellationToken::new();
        let Reply = Answer(
            self.Devices
                .RunFor(
                    &Context.Session.SessionId,
                    &Cancel,
                    &Data.Device.Id,
                    Request,
                )
                .await?,
        )?;
        let Running = Reply.Running == Some(true);
        Ok(JobObservation {
            Text: format!(
                "#{} {}: {}",
                Data.Device.Number,
                Data.Device.Name,
                if Running { "Running" } else { "Finished" }
            ),
            Value: json!({"Device": Data.Device.Id, "Running": Running}),
            Truncated: false,
        })
    }

    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        let Data = Self::Details(Context)?;
        self.Devices
            .CancelFor(&Context.SessionId, &Data.Device.Id, &Context.JobId)
            .await
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Data = Self::Details(Context)?;
        let Command: RemoteCommandInput =
            serde_json::from_value(Plan.Input.clone()).map_err(|_| Identity())?;
        if Context.Control.Cancel.is_cancelled() {
            return Ok(Failure("Run.Cancelled"));
        }
        Output
            .Append(
                "Stdout",
                &format!("#{} {}\n", Data.Device.Number, Data.Device.Name),
                false,
            )
            .await?;
        // The device runs a Job once: a repeated call, after a restart of the
        // Host or a lost connection, is answered with the recorded outcome.
        let Request = DeviceCall {
            Project: None,
            Id: Context.JobId.clone(),
            Kind: DeviceCallKind::Run,
            Path: Data.Folder.clone(),
            Call: Some(Call(&Command)),
            Preview: Some(Data.Preview.clone()),
        };
        match self
            .Send(
                &Context.Session.SessionId,
                &Context.Control.Cancel,
                &Data.Device.Id,
                Request,
            )
            .await?
        {
            Outcome::Reply(Reply) => match *Reply {
                DeviceReply {
                    Result: Some(Result),
                    ..
                } => Ok(JobOutcome {
                    Content: Result.Content,
                    IsError: Result.IsError,
                    Artifacts: vec![],
                    Receipt: None,
                }),
                DeviceReply {
                    Fault: Some(Fault), ..
                } if Fault.Unknown == Some(true) => Err(Fault::New(&Fault.Code, Fault.Message)),
                DeviceReply {
                    Fault: Some(Fault), ..
                } => Ok(Failure(&Fault.Code)),
                _ => Err(Identity()),
            },
            Outcome::Offline if !Context.Recovering => Ok(Failure("Workspace.Offline")),
            Outcome::Offline | Outcome::Lost => Err(Fault::New(
                "Execution.Unresolved",
                "The device went away; whether the command ran is not known",
            )),
            Outcome::Cancelled => Ok(Failure("Run.Cancelled")),
        }
    }
}
