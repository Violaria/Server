//! Transfers: Jobs that copy a file or a folder from one device of the
//! Session's principal to another: directly at an address of the source,
//! bridged by the Host, or in chunks the Host stages.
use crate::DeviceJobs::{Answer, Chosen, Send};
use crate::Folders::{Devices, Outcome};
use crate::*;
use ArmillaryCore::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, PermissionRules::NamesDevice,
};
use ArmillaryProtocol::{
    DeviceCall, DeviceCallKind, DeviceMembership, DeviceReply, DeviceView, TransferChunk,
    TransferChunkReceipt, TransferEnd, TransferInput, TransferList, TransferManifest, TransferMode,
    TransferProgress, TransferReplace, TransferReport, TransferSide, TransferState, TransferView,
};
use ArmillaryStore::TransferRecord;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio_util::sync::CancellationToken;

/// The Job kind, and the name of the calls devices run for it.
const Kind: &str = "Transfer";
/// The size of every chunk but the last of a file.
pub(crate) const ChunkBytes: u64 = 8 << 20;
/// How long a transfer may take, in hours.
const Hours: u32 = 24;
/// Between two looks for a device that is offline.
const Poll: Duration = Duration::from_secs(2);
/// Between two sweeps of what ended transfers left on the Host.
const Sweep: Duration = Duration::from_secs(3600);
/// Between two heartbeats to a device waiting at the bridge.
const Heartbeat: Duration = Duration::from_secs(20);
/// How long the destination waits at the bridge for the source.
const BridgeWait: Duration = Duration::from_secs(15);

/// A connection a device upgraded to meet the other end of a transfer.
pub trait BridgeIo:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::marker::Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::marker::Send> BridgeIo for T {}
pub type BridgeStream = Box<dyn BridgeIo>;

/// The end of a transfer a device takes at the bridge.
pub struct BridgeSide {
    Id: String,
    Source: bool,
}
/// A device waiting at the bridge, and how to hand it the other end.
struct Waiting {
    Source: bool,
    Turn: u64,
    Give: tokio::sync::oneshot::Sender<BridgeStream>,
}
fn Bridges() -> &'static std::sync::Mutex<HashMap<String, Waiting>> {
    static Held: std::sync::OnceLock<std::sync::Mutex<HashMap<String, Waiting>>> =
        std::sync::OnceLock::new();
    Held.get_or_init(Default::default)
}

/// One end of an approved transfer: the device and the resolved path.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct End {
    Device: Chosen,
    Path: String,
}
/// What the approved Job holds.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    From: End,
    To: End,
    Manifest: TransferManifest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    Replace: Option<TransferReplace>,
}

fn Identity() -> Fault {
    Fault::New(
        "Execution.Identity",
        "The transfer differs from the approved Job",
    )
}
fn Failure(Code: &str, Message: &str) -> JobOutcome {
    JobOutcome {
        Content: json!({"Code": Code, "Message": Message}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}
fn Missing() -> Fault {
    Fault::New("Transfer.NotFound", "No such transfer")
}
/// The chunks a file of `bytes` has; an empty file has one.
pub(crate) fn Chunks(Bytes: u64) -> u64 {
    Bytes.div_ceil(ChunkBytes).max(1)
}
/// The size of a chunk of a file of `bytes`.
fn ChunkSize(Bytes: u64, Index: u64) -> u64 {
    Bytes.saturating_sub(Index * ChunkBytes).min(ChunkBytes)
}
/// Where the Host stages the chunks of a transfer.
fn Staging(Store: &Store, Id: &str) -> PathBuf {
    Store.DataDir.join("transfers").join(Id)
}
fn Staged(Store: &Store, Id: &str, File: u64, Index: u64) -> PathBuf {
    Staging(Store, Id).join(format!("{File}-{Index}"))
}
/// The call a device runs for its end of a transfer.
fn Call(Id: String, Kind_: DeviceCallKind, Arguments: Value) -> DeviceCall {
    DeviceCall {
        Id,
        Kind: Kind_,
        Path: None,
        Call: Some(ArmillaryProtocol::ToolCall {
            Id: "transfer".into(),
            Name: Kind.into(),
            Arguments,
        }),
        Preview: None,
    }
}

pub(crate) struct Transfer {
    Devices: Devices,
    Store: Store,
}
impl Transfer {
    pub(crate) fn New(Devices: Devices, Store: Store) -> Self {
        let Swept = Store.clone();
        tokio::spawn(async move {
            loop {
                if let Err(Error) = Sweep_(&Swept).await {
                    eprintln!("transfers.sweep: {}", Error.Code);
                }
                tokio::time::sleep(Sweep).await;
            }
        });
        Self { Devices, Store }
    }
    async fn Principal(&self, Session: &str) -> Result<String> {
        Ok(self
            .Store
            .SessionPrincipal(Session)
            .await?
            .unwrap_or_else(|| ArmillaryCore::Principals::Caller::LocalOwner.Owner().into()))
    }
    fn Details(Context: &JobContext) -> Result<Prepared> {
        let Bound = Context.Binding.as_ref().ok_or_else(Identity)?;
        serde_json::from_value(Bound.Value.clone()).map_err(|_| Identity())
    }
    /// Sends a call to a device until it answers: a device that is offline is
    /// waited for until the transfer expires or is cancelled.
    async fn Persist(
        &self,
        Cancel: &CancellationToken,
        Transfer: &str,
        Device: &str,
        Request: DeviceCall,
    ) -> std::result::Result<DeviceReply, &'static str> {
        loop {
            if self.Store.TransferExpired(Transfer).await.unwrap_or(false) {
                return Err("Transfer.Expired");
            }
            if !self.Devices.Reached(Device) {
                tokio::select! {
                    () = tokio::time::sleep(Poll) => continue,
                    () = Cancel.cancelled() => return Err("Run.Cancelled"),
                }
            }
            match self.Devices.Run(Cancel, Device, Request.clone()).await {
                Outcome::Reply(Reply) => return Ok(Reply),
                Outcome::Cancelled => return Err("Run.Cancelled"),
                Outcome::Offline | Outcome::Lost => {}
            }
            if Cancel.is_cancelled() {
                return Err("Run.Cancelled");
            }
        }
    }
}

/// The device a transfer end names among those of the principal.
fn Pick<'a>(Devices: &'a [DeviceView], End: &TransferEnd) -> Result<&'a DeviceView> {
    let Named: Vec<&DeviceView> = Devices
        .iter()
        .filter(|View| {
            End.Device != "*" && NamesDevice(&End.Device, &crate::DeviceJobs::Remote(View))
        })
        .collect();
    let [Device] = Named[..] else {
        return Err(Fault::New(
            "Device.NoneAvailable",
            format!(
                "No single device of the Session's principal is named {}",
                End.Device
            ),
        )
        .Param("Reasons", vec![format!("{}: Name", End.Device)]));
    };
    if Device.Membership != DeviceMembership::Active {
        return Err(Fault::New(
            "Device.NoneAvailable",
            format!(
                "The device #{} {} is not a member",
                Device.Number, Device.Name
            ),
        )
        .Param(
            "Reasons",
            vec![format!("#{} {}: Membership", Device.Number, Device.Name)],
        ));
    }
    Ok(Device)
}
fn Side(Reply: DeviceReply) -> Result<TransferSide> {
    Reply.Transfer.ok_or_else(|| {
        Fault::New(
            "Tool.InvalidResult",
            "The device answered with something else than its end of a transfer",
        )
    })
}

/// Ends the transfers past their deadline and removes what ended ones staged.
async fn Sweep_(Store: &Store) -> Result<()> {
    Store.ExpireTransfers().await?;
    for Id in Store.EndedTransfers().await? {
        let Path = Staging(Store, &Id);
        if tokio::fs::try_exists(&Path).await.unwrap_or(false) {
            let _ = tokio::fs::remove_dir_all(&Path).await;
        }
    }
    Ok(())
}

fn InputSchema() -> Value {
    let Schema =
        serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("Protocol schemas");
    let Definitions = &Schema["$defs"];
    let mut Input = Definitions["TransferInput"].clone();
    Input["properties"]["From"] = Definitions["TransferEnd"].clone();
    Input["properties"]["To"] = Definitions["TransferEnd"].clone();
    Input["properties"]["Replace"] = Definitions["TransferReplace"].clone();
    Input
}

#[async_trait]
impl JobExecutor for Transfer {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: Kind.into(),
            InputSchema: InputSchema(),
            ImplementationDigest: ArmillaryCore::Digest(Kind.as_bytes()),
        }
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        ArmillaryProtocol::ValidateDocument("TransferInput", Input)
            .map_err(|_| Fault::New("Execution.Input", "Invalid transfer input"))?;
        let Request: TransferInput =
            serde_json::from_value(Input.clone()).map_err(|_| Identity())?;
        let Principal = self.Principal(&Context.SessionId).await?;
        let Devices = self.Store.Devices(&Principal).await?;
        let Source = Pick(&Devices, &Request.From)?;
        let Target = Pick(&Devices, &Request.To)?;
        let Grants = crate::DeviceGrants::DeviceGrants::Of(&Context.Snapshot.Recipe);
        Grants.Require(Source, ArmillaryProtocol::DeviceAbility::Transfer)?;
        Grants.Require(Target, ArmillaryProtocol::DeviceAbility::Transfer)?;
        let Cancel = &Context.Control.Cancel;
        let Sent = Side(Answer(
            Send(
                &self.Devices,
                Cancel,
                &Source.Id,
                Call(
                    Id(),
                    DeviceCallKind::Prepare,
                    json!({"Role": "Send", "Path": Request.From.Path, "Job": Request.From.Job}),
                ),
            )
            .await,
        )?)?;
        let Manifest = Sent.Manifest.ok_or_else(|| {
            Fault::New(
                "Tool.InvalidResult",
                "The source answered without a manifest",
            )
        })?;
        let Received = Side(Answer(
            Send(
                &self.Devices,
                Cancel,
                &Target.Id,
                Call(
                    Id(),
                    DeviceCallKind::Prepare,
                    json!({
                        "Role": "Receive",
                        "Path": Request.To.Path,
                        "Job": Request.To.Job,
                        "Name": Manifest.Name,
                        "Directory": Manifest.Directory,
                        "Replace": Request.Replace,
                    }),
                ),
            )
            .await,
        )?)?;
        let Specification = self.Specification();
        Ok(JobPlan {
            Kind: Specification.Kind,
            ExecutorDigest: Specification.ImplementationDigest,
            SideEffect: SideEffect::Idempotent,
            Input: Input.clone(),
            TimeoutSeconds: u64::from(Hours) * 3600,
            OutputLimitBytes: 65536,
            Prepared: json!(Prepared {
                From: End {
                    Device: Chosen::Of(Source),
                    Path: Sent.Path,
                },
                To: End {
                    Device: Chosen::Of(Target),
                    Path: Received.Path,
                },
                Manifest,
                Replace: Request.Replace,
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
        let View = self
            .Store
            .TransferView(&Context.JobId)
            .await?
            .ok_or_else(Missing)?;
        Ok(JobObservation {
            Text: format!(
                "{:?} {:?}: {} of {} bytes delivered",
                View.State, View.Mode, View.DeliveredBytes, View.Bytes
            ),
            Value: json!(View),
            Truncated: false,
        })
    }

    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        let Data = Self::Details(Context)?;
        for (Device, Role) in [(&Data.From.Device, "Send"), (&Data.To.Device, "Receive")] {
            self.Devices.Tell(
                &Device.Id,
                &DeviceCall {
                    Id: format!("{}-{Role}", Context.JobId),
                    Kind: DeviceCallKind::Cancel,
                    Path: None,
                    Call: None,
                    Preview: None,
                },
            );
        }
        self.Store
            .FinishTransfer(&Context.JobId, TransferState::Cancelled)
            .await?;
        let _ = tokio::fs::remove_dir_all(Staging(&self.Store, &Context.JobId)).await;
        Ok(())
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        _Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Data = Self::Details(Context)?;
        let Id = Context.JobId.clone();
        if Context.Control.Cancel.is_cancelled() {
            self.Store
                .FinishTransfer(&Id, TransferState::Cancelled)
                .await?;
            return Ok(Failure("Run.Cancelled", "The transfer was cancelled"));
        }
        let Principal = self.Principal(&Context.Session.SessionId).await?;
        // Every transfer tries a direct connection first: a ticket names it to
        // the source, and the key, which only the two devices learn, proves the
        // source and seals the chunks.
        let Ticket = format!("{}{}", Id_(), Id_());
        let Key = ArmillaryCore::Digest(format!("{}{}{}{}", Id_(), Id_(), Id_(), Id_()).as_bytes());
        self.Store
            .CreateTransfer(
                &TransferRecord {
                    Id: Id.clone(),
                    SessionId: Context.Session.SessionId.clone(),
                    Principal,
                    SourceDevice: Data.From.Device.Id.clone(),
                    SourcePath: Data.From.Path.clone(),
                    TargetDevice: Data.To.Device.Id.clone(),
                    TargetPath: Data.To.Path.clone(),
                    Manifest: Data.Manifest.clone(),
                    Mode: TransferMode::Direct,
                    Endpoint: None,
                    Ticket: Some(Ticket),
                    Key: Some(Key),
                    Offer: None,
                    State: TransferState::Running,
                },
                Hours,
            )
            .await?;
        // A transfer that resumes keeps the mode and ticket it had.
        let Record = self.Store.Transfer(&Id).await?.ok_or_else(Missing)?;
        match Record.State {
            TransferState::Running => {}
            // The Host stopped after the transfer ended and before the Job did.
            TransferState::Completed => {
                return Ok(JobOutcome {
                    Content: json!({"Path": Data.To.Path, "Files": Data.Manifest.Files.len(), "Bytes": Data.Manifest.Bytes}),
                    IsError: false,
                    Artifacts: vec![],
                    Receipt: None,
                });
            }
            _ => return Ok(Failure("Transfer.Ended", "The transfer has ended")),
        }
        Output
            .Append(
                "Stdout",
                &format!(
                    "#{} {}:{} -> #{} {}:{}\n",
                    Data.From.Device.Number,
                    Data.From.Device.Name,
                    Data.From.Path,
                    Data.To.Device.Number,
                    Data.To.Device.Name,
                    Data.To.Path
                ),
                false,
            )
            .await?;
        // A transfer that went through the Host keeps doing so.
        let Direct = match (&Record.Mode, &Record.Ticket, &Record.Key) {
            (TransferMode::Direct, Some(Ticket), Some(Key)) => {
                Some(json!({"Ticket": Ticket, "Key": Key}))
            }
            _ => None,
        };
        let Sending = Call(
            format!("{Id}-Send"),
            DeviceCallKind::Run,
            json!({
                "Role": "Send",
                "Transfer": Id,
                "Path": Data.From.Path,
                "Manifest": Data.Manifest,
                "Direct": Direct,
            }),
        );
        let Receiving = Call(
            format!("{Id}-Receive"),
            DeviceCallKind::Run,
            json!({
                "Role": "Receive",
                "Transfer": Id,
                "Path": Data.To.Path,
                "Manifest": Data.Manifest,
                "Replace": Data.Replace,
                "Direct": Direct,
            }),
        );
        let Cancel = &Context.Control.Cancel;
        let Source = Cancel.child_token();
        let SourceRun = self.Persist(&Source, &Id, &Data.From.Device.Id, Sending);
        let TargetRun = self.Persist(Cancel, &Id, &Data.To.Device.Id, Receiving);
        tokio::pin!(SourceRun);
        tokio::pin!(TargetRun);
        let mut SourceDone = false;
        let Ended = loop {
            tokio::select! {
                Reply = &mut TargetRun => break Reply,
                Reply = &mut SourceRun, if !SourceDone => {
                    SourceDone = true;
                    match Reply {
                        // The source sent everything; the destination goes on.
                        Ok(DeviceReply { Result: Some(Result), .. }) if !Result.IsError => {}
                        Ok(DeviceReply { Fault: Some(Fault), .. }) => {
                            break Ok(DeviceReply {
                                Fault: Some(Fault),
                                Preview: None,
                                Result: None,
                                Context: None,
                                Running: None,
                                Transfer: None,
                                Shell: None,
                                Shells: None,
                            });
                        }
                        Ok(Reply) => break Ok(Reply),
                        Err(Code) => break Err(Code),
                    }
                }
            }
        };
        // Whatever the destination came to, the source stops.
        Source.cancel();
        if !SourceDone {
            let _ = tokio::time::timeout(Duration::from_secs(15), &mut SourceRun).await;
        }
        let (State, Outcome) = match Ended {
            Ok(DeviceReply {
                Result: Some(Result),
                ..
            }) if !Result.IsError => (
                TransferState::Completed,
                JobOutcome {
                    Content: Result.Content,
                    IsError: false,
                    Artifacts: vec![],
                    Receipt: None,
                },
            ),
            Ok(DeviceReply {
                Fault: Some(Fault), ..
            }) => (TransferState::Failed, Failure(&Fault.Code, &Fault.Message)),
            Ok(DeviceReply {
                Result: Some(Result),
                ..
            }) => (
                TransferState::Failed,
                JobOutcome {
                    Content: Result.Content,
                    IsError: true,
                    Artifacts: vec![],
                    Receipt: None,
                },
            ),
            Ok(_) => return Err(Identity()),
            Err("Run.Cancelled") => (
                TransferState::Cancelled,
                Failure("Run.Cancelled", "The transfer was cancelled"),
            ),
            Err(Code) => (
                TransferState::Expired,
                Failure(Code, "The transfer did not finish within 24 hours"),
            ),
        };
        self.Store.FinishTransfer(&Id, State).await?;
        let _ = tokio::fs::remove_dir_all(Staging(&self.Store, &Id)).await;
        Ok(Outcome)
    }
}

fn Id_() -> String {
    Id().replace('-', "")
}

impl Host {
    /// A transfer of the caller's principal.
    async fn OwnTransfer(&self, Caller: &Caller, Id: &str) -> Result<TransferRecord> {
        self.Store
            .Transfer(Id)
            .await?
            .filter(|Transfer| Transfer.Principal == Caller.Owner())
            .ok_or_else(Missing)
    }
    /// A transfer the caller's device takes part in.
    async fn DeviceTransfer(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
    ) -> Result<TransferRecord> {
        self.OwnDevice(Caller, Device).await?;
        self.Store
            .Transfer(Id)
            .await?
            .filter(|Transfer| Transfer.SourceDevice == Device || Transfer.TargetDevice == Device)
            .ok_or_else(Missing)
    }
    fn Source(Transfer: &TransferRecord, Device: &str) -> Result<()> {
        if Transfer.SourceDevice == Device {
            Ok(())
        } else {
            Err(Fault::New(
                "Transfer.NotFound",
                "This device is not the transfer's source",
            ))
        }
    }
    fn Target(Transfer: &TransferRecord, Device: &str) -> Result<()> {
        if Transfer.TargetDevice == Device {
            Ok(())
        } else {
            Err(Fault::New(
                "Transfer.NotFound",
                "This device is not the transfer's destination",
            ))
        }
    }
    /// The size a chunk has.
    fn Expected(Transfer: &TransferRecord, File: u64, Index: u64) -> Result<u64> {
        let Bytes = Transfer
            .Manifest
            .Files
            .get(File as usize)
            .map(|File| File.Bytes)
            .ok_or_else(|| Fault::New("Transfer.NotFound", "The manifest has no such file"))?;
        if Index >= Chunks(Bytes) {
            return Err(Fault::New(
                "Transfer.NotFound",
                "The file has no such chunk",
            ));
        }
        Ok(ChunkSize(Bytes, Index))
    }
    pub async fn ListTransfers(&self, Caller: &Caller) -> Result<TransferList> {
        Ok(TransferList {
            Items: self.Store.Transfers(Caller.Owner()).await?,
        })
    }
    pub async fn GetTransfer(&self, Caller: &Caller, Id: &str) -> Result<TransferView> {
        self.OwnTransfer(Caller, Id).await?;
        self.Store.TransferView(Id).await?.ok_or_else(Missing)
    }
    /// What a device of a transfer learns of it.
    pub async fn TransferProgress(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
    ) -> Result<TransferProgress> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        self.Folders.Heard(Device);
        Ok(TransferProgress {
            Transfer: self.Store.TransferView(Id).await?.ok_or_else(Missing)?,
            Chunks: self.Store.TransferChunks(Id).await?,
            Offer: Transfer.Offer,
        })
    }
    /// The source tells where it serves a direct transfer, or the destination
    /// that the rest goes through the Host.
    pub async fn ReportTransfer(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
        Report: &TransferReport,
    ) -> Result<()> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        if let Some(Offer) = &Report.Offer {
            Self::Source(&Transfer, Device)?;
            self.Store.OfferTransfer(Id, Offer).await?;
        }
        if let Some(Endpoint) = &Report.Endpoint {
            Self::Target(&Transfer, Device)?;
            self.Store.ReachTransfer(Id, Endpoint).await?;
        }
        if Report.Relay == Some(true) {
            self.Store.RelayTransfer(Id).await?;
        }
        Ok(())
    }
    /// Which end of a running transfer the calling device takes at the bridge.
    pub async fn PrepareBridge(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
    ) -> Result<BridgeSide> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        if Transfer.State != TransferState::Running {
            return Err(Fault::New("Transfer.Ended", "The transfer has ended"));
        }
        self.Folders.Heard(Device);
        Ok(BridgeSide {
            Id: Id.into(),
            Source: Transfer.SourceDevice == Device,
        })
    }
    /// Joins the connection of one end to the other's: it waits for the
    /// other, with heartbeats, then both are told and bytes go both ways.
    pub async fn Bridge(&self, Side: BridgeSide, mut Stream: BridgeStream) {
        use tokio::io::AsyncWriteExt;
        static Turns: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let Turn = Turns.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (Give, mut Taken) = tokio::sync::oneshot::channel();
        {
            let mut Held = Bridges()
                .lock()
                .unwrap_or_else(|Poisoned| Poisoned.into_inner());
            if let Some(Other) = Held.remove(&Side.Id) {
                if Other.Source != Side.Source {
                    match Other.Give.send(Stream) {
                        Ok(()) => return,
                        Err(Back) => Stream = Back,
                    }
                }
                // A device that comes again replaces its earlier connection.
            }
            Held.insert(
                Side.Id.clone(),
                Waiting {
                    Source: Side.Source,
                    Turn,
                    Give,
                },
            );
        }
        let Leave = || {
            let mut Held = Bridges()
                .lock()
                .unwrap_or_else(|Poisoned| Poisoned.into_inner());
            if Held
                .get(&Side.Id)
                .is_some_and(|Waiting| Waiting.Turn == Turn)
            {
                Held.remove(&Side.Id);
            }
        };
        let Since = tokio::time::Instant::now();
        let mut Other = loop {
            let Wait = if Side.Source {
                Heartbeat
            } else {
                BridgeWait.saturating_sub(Since.elapsed()).min(Heartbeat)
            };
            tokio::select! {
                Came = &mut Taken => match Came {
                    Ok(Other) => break Other,
                    Err(_) => return,
                },
                () = tokio::time::sleep(Wait) => {
                    let Running = matches!(
                        self.Store.Transfer(&Side.Id).await,
                        Ok(Some(Transfer)) if Transfer.State == TransferState::Running
                    );
                    let Late = !Side.Source && Since.elapsed() >= BridgeWait;
                    if !Running || Late || Stream.write_all(b".").await.is_err() {
                        Leave();
                        return;
                    }
                }
            }
        };
        if Stream.write_all(b"!").await.is_err() || Other.write_all(b"!").await.is_err() {
            return;
        }
        if let Err(Error) = self.Store.BridgeTransfer(&Side.Id).await {
            eprintln!("transfers.bridge: {}", Error.Code);
        }
        let _ = tokio::io::copy_bidirectional(&mut Stream, &mut Other).await;
    }
    /// Stages a chunk the source sent.
    pub async fn UploadTransferChunk(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
        File: u64,
        Index: u64,
        Bytes: Vec<u8>,
    ) -> Result<TransferChunk> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        Self::Source(&Transfer, Device)?;
        if Transfer.State != TransferState::Running {
            return Err(Fault::New("Transfer.Ended", "The transfer has ended"));
        }
        if Bytes.len() as u64 != Self::Expected(&Transfer, File, Index)? {
            return Err(Fault::New(
                "Transfer.Mismatch",
                "The chunk has another size than the manifest gives",
            ));
        }
        if let Some(Known) = self.Store.TransferChunk(Id, File, Index).await? {
            return Ok(Known);
        }
        if self.Store.StagedTransferBytes().await? + Bytes.len() as u64
            > self.Config.TransferQuotaBytes
        {
            return Err(Fault::New(
                "Transfer.QuotaFull",
                "The Host stages as much as it may; the chunk waits until the destination takes others",
            ));
        }
        let Chunk = TransferChunk {
            File,
            Index,
            Bytes: Bytes.len() as u64,
            Sha256: ArmillaryCore::Digest(&Bytes),
            State: ArmillaryProtocol::TransferChunkState::Staged,
        };
        let Path = Staged(&self.Store, Id, File, Index);
        let Storage = |Error: std::io::Error| Fault::New("Storage.Failure", Error.to_string());
        tokio::fs::create_dir_all(Staging(&self.Store, Id))
            .await
            .map_err(Storage)?;
        let Partial = Path.with_extension("part");
        tokio::fs::write(&Partial, &Bytes).await.map_err(Storage)?;
        tokio::fs::rename(&Partial, &Path).await.map_err(Storage)?;
        let (Recorded, New) = self.Store.StageTransferChunk(Id, &Chunk).await?;
        if !New && Recorded.State == ArmillaryProtocol::TransferChunkState::Delivered {
            let _ = tokio::fs::remove_file(&Path).await;
        }
        Ok(Recorded)
    }
    /// A staged chunk, for the destination.
    pub async fn DownloadTransferChunk(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
        File: u64,
        Index: u64,
    ) -> Result<(TransferChunk, Vec<u8>)> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        Self::Target(&Transfer, Device)?;
        let Chunk = self
            .Store
            .TransferChunk(Id, File, Index)
            .await?
            .filter(|Chunk| Chunk.State == ArmillaryProtocol::TransferChunkState::Staged)
            .ok_or_else(|| Fault::New("Transfer.NotFound", "The chunk is not staged"))?;
        let Bytes = tokio::fs::read(Staged(&self.Store, Id, File, Index))
            .await
            .map_err(|Error| Fault::New("Storage.Failure", Error.to_string()))?;
        Ok((Chunk, Bytes))
    }
    /// Records a chunk the destination wrote, and removes it from staging.
    pub async fn AcknowledgeTransferChunk(
        &self,
        Caller: &Caller,
        Device: &str,
        Id: &str,
        File: u64,
        Index: u64,
        Receipt: &TransferChunkReceipt,
    ) -> Result<TransferChunk> {
        let Transfer = self.DeviceTransfer(Caller, Device, Id).await?;
        Self::Target(&Transfer, Device)?;
        if Receipt.Bytes != Self::Expected(&Transfer, File, Index)? {
            return Err(Fault::New(
                "Transfer.Mismatch",
                "The chunk has another size than the manifest gives",
            ));
        }
        let (Chunk, WasStaged) = self
            .Store
            .DeliverTransferChunk(
                Id,
                &TransferChunk {
                    File,
                    Index,
                    Bytes: Receipt.Bytes,
                    Sha256: Receipt.Sha256.clone(),
                    State: ArmillaryProtocol::TransferChunkState::Delivered,
                },
            )
            .await?;
        if WasStaged {
            let _ = tokio::fs::remove_file(Staged(&self.Store, Id, File, Index)).await;
        }
        Ok(Chunk)
    }
}
