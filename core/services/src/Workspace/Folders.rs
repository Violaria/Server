//! Sessions in folders of devices: the devices that are connected, the
//! calls they run, and the terms of a Session that works in a folder.
use super::*;
use crate::Principals::Absent;
use ArmillaryProtocol::{
    DeviceCall, DeviceCallKind, DeviceJoin, DeviceJoined, DeviceLease, DeviceList, DevicePlatform,
    DevicePrograms, DeviceReply, DeviceView, Folder, FolderContext, FolderOpen, SessionSnapshot,
    ToolPreview,
};
use ArmillaryServerPorts::Principals::FolderPrefix;
use ArmillaryTools::Folders::Devices as Reaches;
use std::{sync::Mutex as SyncMutex, time::Duration, time::Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

/// How long a call waits for a device that went away.
const Return: Duration = Duration::from_secs(60);
/// How long a cancelled call waits for its answer.
const Cancellation: Duration = Duration::from_secs(10);
/// A device that has not renewed its lease for this long is gone.
const Silence: Duration = Duration::from_secs(90);
/// How long the start of a Run waits for a folder's instructions.
const Description: Duration = Duration::from_secs(5);

fn FolderCallId(Session: &str, Run: &str, Call: &str) -> String {
    ArmillaryServerPorts::Digest(
        &ArmillaryServerPorts::StableJson::ToVec(&json!([Session, Run, Call])).expect("JSON"),
    )
}

struct Pending {
    Call: DeviceCall,
    Reply: oneshot::Sender<DeviceReply>,
}
struct Line {
    /// The open streams with the host names that opened them, newest last;
    /// the newest receives the calls.
    Streams: Vec<(u64, Option<String>, mpsc::UnboundedSender<DeviceCall>)>,
    Online: watch::Sender<bool>,
    Heard: Instant,
    Pending: BTreeMap<String, Pending>,
    // Recalls belong to the negotiating stream and never enter Resend.
    Recalls: BTreeMap<String, (u64, ArmillaryStore::FolderAttempt)>,
}
impl Default for Line {
    fn default() -> Self {
        Self {
            Streams: Vec::new(),
            Online: watch::Sender::new(false),
            Heard: Instant::now(),
            Pending: BTreeMap::new(),
            Recalls: BTreeMap::new(),
        }
    }
}
impl Line {
    fn Send(&self, Call: &DeviceCall) {
        if let Some((_, _, Stream)) = self.Streams.last() {
            // A stream that ended is replaced, and the call is sent again.
            let _ = Stream.send(Call.clone());
        }
    }
    fn Resend(&self) {
        for Pending in self.Pending.values() {
            self.Send(&Pending.Call);
        }
    }
}

/// The devices of this Host.
#[derive(Clone)]
pub(crate) struct Devices {
    Store: Store,
    Lines: Arc<SyncMutex<BTreeMap<String, Line>>>,
}

/// A device's open stream of calls; dropping it ends the stream.
pub struct DeviceStream {
    Devices: Devices,
    Device: String,
    Number: u64,
    Calls: mpsc::UnboundedReceiver<DeviceCall>,
}
impl DeviceStream {
    /// Called only when this particular connection has advertised support.
    pub async fn Recall(&self) -> Result<()> {
        let Attempts = self
            .Devices
            .Store
            .UnresolvedFolderCalls(&self.Device)
            .await?;
        let mut Lines = self.Devices.Lock();
        let Some(Line) = Lines.get_mut(&self.Device) else {
            return Ok(());
        };
        let Some((_, _, Sender)) = Line
            .Streams
            .iter()
            .find(|(Number, _, _)| *Number == self.Number)
        else {
            return Ok(());
        };
        for Attempt in Attempts {
            let Id = FolderCallId(&Attempt.SessionId, &Attempt.RunId, &Attempt.Call.Id);
            if Line.Pending.contains_key(&Id) {
                continue;
            }
            let Call = DeviceCall {
                Id: Id.clone(),
                Kind: DeviceCallKind::Recall,
                Call: None,
                Preview: None,
                Path: None,
            };
            if Sender.send(Call).is_ok() {
                Line.Recalls.insert(Id, (self.Number, Attempt));
            }
        }
        Ok(())
    }
    /// The next call for the device.
    pub async fn Next(&mut self) -> Option<DeviceCall> {
        self.Calls.recv().await
    }
    /// Whether the device stopped renewing its lease.
    pub fn Silent(&self) -> bool {
        self.Devices
            .Lock()
            .get(&self.Device)
            .is_none_or(|Line| Line.Heard.elapsed() > Silence)
    }
}
impl Drop for DeviceStream {
    fn drop(&mut self) {
        let mut Lines = self.Devices.Lock();
        let Some(Line) = Lines.get_mut(&self.Device) else {
            return;
        };
        let Newest = Line.Streams.last().map(|(Number, _, _)| *Number);
        Line.Streams.retain(|(Number, _, _)| *Number != self.Number);
        Line.Recalls.retain(|_, (Number, _)| *Number != self.Number);
        if Line.Streams.is_empty() {
            self.Devices.Store.SetOnline(&self.Device, false);
            Line.Online.send_replace(false);
        } else if Newest == Some(self.Number) {
            Line.Resend();
        }
    }
}

/// What a call came to.
pub(crate) enum Outcome {
    Reply(DeviceReply),
    /// The device was offline before the call was sent.
    Offline,
    /// The device went away while it had the call.
    Lost,
    /// The call was cancelled and the device did not answer.
    Cancelled,
}

fn Offline(Folder: &Folder) -> Fault {
    Fault::New(
        "Workspace.Offline",
        format!(
            "The device {} is offline; its files and commands are not available",
            Folder.Device
        ),
    )
    .Param("Device", Folder.Device.clone())
}

impl Devices {
    pub(crate) fn New(Store: Store) -> Self {
        Self {
            Store,
            Lines: Arc::default(),
        }
    }
    fn Lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Line>> {
        self.Lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    pub(crate) fn Heard(&self, Device: &str) {
        self.Lock().entry(Device.into()).or_default().Heard = Instant::now();
    }
    /// Opens a stream for the machine named `host`; a device whose streams
    /// come from another machine is refused, as two machines with one
    /// credential would be one device.
    fn Open(&self, Device: &str, Peer: Option<&str>) -> Result<DeviceStream> {
        static Counter: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let mut Lines = self.Lock();
        let Line = Lines.entry(Device.into()).or_default();
        if let Some(Other) = Line.Streams.iter().find_map(|(_, Other, _)| {
            Other
                .as_deref()
                .filter(|Other| Peer.is_some_and(|Peer| Peer != *Other))
        }) {
            return Err(Fault::New(
                "Device.Duplicate",
                "Another machine is connected with this device's credential",
            )
            .Param("Host", Other));
        }
        let Number = Counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (Sender, Calls) = mpsc::unbounded_channel();
        Line.Heard = Instant::now();
        Line.Streams.push((Number, Peer.map(str::to_owned), Sender));
        self.Store.SetOnline(Device, true);
        Line.Online.send_replace(true);
        Line.Resend();
        drop(Lines);
        Ok(DeviceStream {
            Devices: self.clone(),
            Device: Device.into(),
            Number,
            Calls,
        })
    }
    async fn Answer(&self, Device: &str, Call: &str, Reply: DeviceReply) -> Result<()> {
        let Ended = || {
            Fault::New(
                "Device.CallEnded",
                "Nothing waits for an answer to this call",
            )
        };
        let Attempt = {
            let mut Lines = self.Lock();
            let Line = Lines.get_mut(Device).ok_or_else(Ended)?;
            if let Some(Pending) = Line.Pending.remove(Call) {
                return Pending.Reply.send(Reply).map_err(|_| Ended());
            }
            Line.Recalls.remove(Call).ok_or_else(Ended)?.1
        };
        let Result = match (Reply.Result, Reply.Fault) {
            (Some(Result), None)
                if Result.CallId == Attempt.Call.Id && Result.Name == Attempt.Call.Name =>
            {
                Result
            }
            (None, Some(Error)) if Error.Unknown == Some(true) => return Ok(()),
            (None, Some(Error)) => Failure(&Attempt.Call, Fault::New(&Error.Code, Error.Message)),
            _ => return Err(Malformed()),
        };
        self.Store
            .ReconcileDevice(Device, &Attempt.RunId, &Result)
            .await?;
        Ok(())
    }
    fn Forget(&self, Device: &str) {
        self.Lock().remove(Device);
        self.Store.SetOnline(Device, false);
    }
    /// Sends a call and waits for what it comes to.
    /// Whether a device has a stream open.
    pub(crate) fn Reached(&self, Device: &str) -> bool {
        self.Lock()
            .get(Device)
            .is_some_and(|Line| !Line.Streams.is_empty())
    }
    /// Sends a call without waiting for its answer.
    pub(crate) fn Tell(&self, Device: &str, Call: &DeviceCall) {
        if let Some(Line) = self.Lock().get(Device) {
            Line.Send(Call);
        }
    }
    /// Sends a call to a device and waits for its answer.
    pub(crate) async fn Run(
        &self,
        Cancel: &CancellationToken,
        Device: &str,
        Call: DeviceCall,
    ) -> Outcome {
        let Id = Call.Id.clone();
        let (Reply, mut Answer) = oneshot::channel();
        let mut Online = {
            let mut Lines = self.Lock();
            let Some(Line) = Lines
                .get_mut(Device)
                .filter(|Line| !Line.Streams.is_empty())
            else {
                return Outcome::Offline;
            };
            Line.Send(&Call);
            Line.Pending.insert(Id.clone(), Pending { Call, Reply });
            Line.Online.subscribe()
        };
        let Gone = async {
            loop {
                if Online.wait_for(|Online| !Online).await.is_err() {
                    return;
                }
                let Returned = Online.wait_for(|Online| *Online);
                if !matches!(tokio::time::timeout(Return, Returned).await, Ok(Ok(_))) {
                    return;
                }
            }
        };
        tokio::pin!(Gone);
        let Cancelled = async {
            Cancel.cancelled().await;
            if let Some(Line) = self.Lock().get(Device) {
                Line.Send(&DeviceCall {
                    Id: Id.clone(),
                    Kind: DeviceCallKind::Cancel,
                    Path: None,
                    Call: None,
                    Preview: None,
                });
            }
            tokio::time::sleep(Cancellation).await;
        };
        tokio::pin!(Cancelled);
        let Outcome = tokio::select! {
            Reply = &mut Answer => Reply.map_or(Outcome::Lost, Outcome::Reply),
            _ = &mut Cancelled => Outcome::Cancelled,
            _ = &mut Gone => Outcome::Lost,
        };
        if let Some(Line) = self.Lock().get_mut(Device) {
            Line.Pending.remove(&Id);
        }
        Outcome
    }
    /// The instructions and skills of a folder, when its device says them in time.
    async fn Context(&self, Folder: &Folder) -> Option<FolderContext> {
        let Request = DeviceCall {
            Id: Id(),
            Kind: DeviceCallKind::Describe,
            Path: Some(Folder.Path.clone()),
            Call: None,
            Preview: None,
        };
        let Call = Request.Id.clone();
        let Cancel = CancellationToken::new();
        let Asked =
            tokio::time::timeout(Description, self.Run(&Cancel, &Folder.DeviceId, Request)).await;
        if let Some(Line) = self.Lock().get_mut(&Folder.DeviceId) {
            Line.Pending.remove(&Call);
        }
        match Asked {
            Ok(Outcome::Reply(Reply)) => Reply.Context,
            _ => None,
        }
    }
}

fn Failure(Call: &ToolCall, Fault: Fault) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({ "Error": Fault }),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}
fn Malformed() -> Fault {
    Fault::New(
        "Tool.InvalidResult",
        "The device answered with something else than the call asked for",
    )
}

#[async_trait::async_trait]
impl Reaches for Devices {
    fn Reach(&self, Folder: &Folder) -> Result<()> {
        let Reached = self
            .Lock()
            .get(&Folder.DeviceId)
            .is_some_and(|Line| !Line.Streams.is_empty());
        Reached.then_some(()).ok_or_else(|| Offline(Folder))
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
    ) -> Result<ToolPreview> {
        let Request = DeviceCall {
            Id: Id(),
            Kind: DeviceCallKind::Prepare,
            Path: Some(Folder.Path.clone()),
            Call: Some(Call.clone()),
            Preview: None,
        };
        match self
            .Run(&Context.Control.Cancel, &Folder.DeviceId, Request)
            .await
        {
            Outcome::Reply(DeviceReply {
                Preview: Some(Preview),
                ..
            }) => Ok(Preview),
            Outcome::Reply(DeviceReply {
                Fault: Some(Fault), ..
            }) => Err(Fault::New(&Fault.Code, Fault.Message)),
            Outcome::Reply(_) => Err(Malformed()),
            Outcome::Offline | Outcome::Lost => Err(Offline(Folder)),
            Outcome::Cancelled => Err(Fault::Cancelled()),
        }
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        let Changes = Preview.is_some();
        // A read may run twice; a change is recorded by the device under an
        // ID that a retry repeats.
        let Key = if Changes {
            FolderCallId(&Context.SessionId, &Context.RunId, &Call.Id)
        } else {
            Id()
        };
        let Request = DeviceCall {
            Id: Key,
            Kind: DeviceCallKind::Invoke,
            Path: Some(Folder.Path.clone()),
            Call: Some(Call.clone()),
            Preview: Preview.cloned(),
        };
        let Uncertain = |Fault: Fault| {
            if Changes {
                Err(Fault)
            } else {
                Ok(Failure(Call, Fault))
            }
        };
        match self
            .Run(&Context.Control.Cancel, &Folder.DeviceId, Request)
            .await
        {
            Outcome::Reply(DeviceReply {
                Result: Some(Result),
                ..
            }) if Result.CallId == Call.Id && Result.Name == Call.Name => Ok(Result),
            Outcome::Reply(DeviceReply {
                Fault: Some(Fault), ..
            }) => {
                let Known = Fault::New(&Fault.Code, Fault.Message);
                if Fault.Unknown == Some(true) {
                    Uncertain(Known)
                } else {
                    Ok(Failure(Call, Known))
                }
            }
            Outcome::Reply(_) => Uncertain(Malformed()),
            Outcome::Offline => Ok(Failure(Call, Offline(Folder))),
            Outcome::Lost => Uncertain(Offline(Folder)),
            Outcome::Cancelled => Uncertain(Fault::Cancelled()),
        }
    }
}

/// Tells the model where a Session in a folder works.
fn Describe(Snapshot: &mut SessionSnapshot, Online: bool, Instructions: Option<&str>) {
    let Some(Folder) = &Snapshot.Folder else {
        return;
    };
    let System = match Folder.Platform {
        DevicePlatform::Windows => "Windows",
        DevicePlatform::Macos => "macOS",
        DevicePlatform::Linux => "Linux",
    };
    let State = if Online {
        ""
    } else {
        " The device is offline now: its files and commands are not available until it returns. Answer from what you know, and say what you will do once it is back."
    };
    let Note = format!(
        "## Workspace\n\nThis Session works in the folder `{}` on the operator's device `{}`, which runs {System}. Paths are relative to that folder.{State}",
        Folder.Path, Folder.Device
    );
    let Note = match Instructions {
        Some(Text) => format!("{Note}\n\n{Text}"),
        None => Note,
    };
    if let Some(Prompt) = Snapshot.Prompts.get_mut("System") {
        Prompt.Content = if Prompt.Content.trim().is_empty() {
            Note
        } else {
            format!("{}\n\n{Note}", Prompt.Content.trim_end())
        };
        Prompt.Sha256 = ArmillaryServerPorts::Digest(Prompt.Content.as_bytes());
    }
}

fn DeviceAccess() -> PrincipalAccess {
    let Nothing = ResourceGrant::Ids(ResourceGrantList {
        Kind: "Ids".into(),
        Ids: vec![],
    });
    PrincipalAccess {
        Scopes: vec![Scope::DevicesConnect],
        Grants: ResourceGrants {
            Models: Nothing.clone(),
            Recipes: Nothing.clone(),
            Workspaces: Nothing,
        },
    }
}

fn PairingIssuer(Caller: &Caller) -> Result<&str> {
    Caller.RequireScope(&Scope::DevicesJoin)?;
    match Caller {
        Caller::Principal {
            KeyId: Some(Id), ..
        } => Ok(Id),
        _ => Err(ArmillaryServerPorts::Principals::InvalidPairing()),
    }
}

impl WorkspaceService {
    async fn DeviceView(&self, Caller: &Caller, Id: &str) -> Result<DeviceView> {
        self.OwnedDeviceView(Caller.Owner(), Id).await
    }
    async fn OwnedDeviceView(&self, Owner: &str, Id: &str) -> Result<DeviceView> {
        self.Store
            .Devices(Owner)
            .await?
            .into_iter()
            .find(|View| View.Id == Id)
            .ok_or_else(Absent)
    }
    pub async fn Devices(&self, Caller: &Caller) -> Result<DeviceList> {
        Ok(DeviceList {
            Items: self.Store.Devices(Caller.Owner()).await?,
        })
    }
    pub async fn IssueDevicePairing(
        &self,
        Caller: &Caller,
        Target: DevicePairingIssue,
        Seconds: u64,
    ) -> Result<DevicePairingIssued> {
        let Issuer = PairingIssuer(Caller)?;
        let Grant = ArmillaryServerPorts::Principals::IssuePairing()?;
        let ExpiresAt = self
            .Store
            .IssueDevicePairing(ArmillaryStore::DevicePairingGrant {
                Id: &Grant.KeyId,
                Verifier: &Grant.Verifier,
                HostId: &self.HostId,
                Issuer,
                Principal: Caller.Owner(),
                Target: &Target,
                Seconds,
            })
            .await?;
        Ok(DevicePairingIssued {
            PairingId: Grant.KeyId,
            HostId: self.HostId.clone(),
            Target,
            ExpiresAt,
            Credential: Grant.Secret,
        })
    }

    pub async fn RevokeDevicePairing(
        &self,
        Caller: &Caller,
        PairingId: String,
    ) -> Result<DevicePairingRevoked> {
        let Issuer = PairingIssuer(Caller)?;
        self.Store
            .RevokeDevicePairing(&self.HostId, Caller.Owner(), Issuer, &PairingId)
            .await?;
        Ok(DevicePairingRevoked { PairingId })
    }

    /// Dedicated JoinDevice only. No management authentication or fallback.
    pub async fn RedeemDevicePairing(
        &self,
        Bearer: &str,
        Join: &DeviceJoin,
    ) -> Result<DeviceJoined> {
        let Proof = ArmillaryServerPorts::Principals::PairingProof::Parse(Bearer)?;
        if Join.Name.trim().is_empty() {
            return Err(Fault::New("Request.Invalid", "A device needs a host name"));
        }
        let Issued = ArmillaryServerPorts::Principals::IssueKey()?;
        let (Owner, Id) = self
            .Store
            .RedeemDevicePairing(
                &self.HostId,
                Proof,
                Join,
                ArmillaryStore::DeviceCredential {
                    KeyId: &Issued.KeyId,
                    Verifier: &Issued.Verifier,
                    Access: &DeviceAccess(),
                },
                self.Config.DeviceLeaseDays,
            )
            .await?;
        if Join.Rejoin.is_some() {
            self.Folders.Forget(&Id);
        }
        Ok(DeviceJoined {
            Device: self.OwnedDeviceView(&Owner, &Id).await?,
            Credential: Some(Issued.Secret),
        })
    }

    /// Joins a device with its operator's key: a new device, or with
    /// `Rejoin` one of the caller's that keeps its ID, number, name and
    /// folders. The device credential appears only in this answer; the
    /// embedded Host's owner gets none.
    pub async fn JoinDevice(&self, Caller: &Caller, Join: &DeviceJoin) -> Result<DeviceJoined> {
        Caller.RequireScope(&Scope::DevicesJoin)?;
        if Join.Name.trim().is_empty() {
            return Err(Fault::New("Request.Invalid", "A device needs a host name"));
        }
        let Access = DeviceAccess();
        let Issued = match Caller {
            Caller::Principal { .. } => Some(ArmillaryServerPorts::Principals::IssueKey()?),
            Caller::LocalOwner => None,
        };
        let Id = self
            .Store
            .JoinDevice(
                Caller.Owner(),
                Join,
                Issued
                    .as_ref()
                    .map(|Issued| ArmillaryStore::DeviceCredential {
                        KeyId: &Issued.KeyId,
                        Verifier: &Issued.Verifier,
                        Access: &Access,
                    }),
                self.Config.DeviceLeaseDays,
            )
            .await?;
        if Join.Rejoin.as_deref() == Some(Id.as_str()) {
            // The streams of the earlier credential end.
            self.Folders.Forget(&Id);
        }
        Ok(DeviceJoined {
            Device: self.DeviceView(Caller, &Id).await?,
            Credential: Issued.map(|Issued| Issued.Secret),
        })
    }
    /// Renews a device's leases with its own credential.
    pub async fn RenewDeviceLease(
        &self,
        Caller: &Caller,
        Id: &str,
        Lease: &DeviceLease,
    ) -> Result<DeviceView> {
        self.Identity.OwnDevice(Caller, Id).await?;
        self.Store
            .RenewDeviceLease(Id, &Lease.Platform, self.Config.DeviceLeaseDays)
            .await?;
        if let Some(Capabilities) = &Lease.Capabilities {
            self.Store
                .RecordCapabilities(Id, Capabilities, Lease.CapabilitiesDigest.as_deref())
                .await?;
        }
        self.Folders.Heard(Id);
        self.DeviceView(Caller, Id).await
    }
    /// Names the programs of a device of the caller that Sessions may run.
    pub async fn SetDevicePrograms(
        &self,
        Caller: &Caller,
        Id: &str,
        Programs: &DevicePrograms,
    ) -> Result<DeviceView> {
        self.Identity.ReachDevice(Caller, Id).await?;
        self.Store.SetDevicePrograms(Id, &Programs.Allowed).await?;
        self.DeviceView(Caller, Id).await
    }
    /// Revokes the credential of a device of the caller; its streams end.
    pub async fn RevokeDevice(&self, Caller: &Caller, Id: &str) -> Result<DeviceView> {
        self.Identity.ReachDevice(Caller, Id).await?;
        self.Store.RevokeDevice(Id).await?;
        self.Folders.Forget(Id);
        self.DeviceView(Caller, Id).await
    }
    /// Gives a device of the caller another name, another icon, or both.
    pub async fn UpdateDevice(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &ArmillaryProtocol::DeviceUpdate,
    ) -> Result<ArmillaryProtocol::DeviceView> {
        self.Identity.ReachDevice(Caller, Id).await?;
        let Name = Request.Name.as_deref().map(str::trim);
        if Name.is_some_and(str::is_empty) {
            return Err(Fault::New("Request.Invalid", "A device needs a name"));
        }
        if Name.is_none() && Request.Icon.is_none() {
            return Err(Fault::New("Request.Invalid", "Name a new name or icon"));
        }
        self.Store
            .UpdateDevice(Id, Name, Request.Icon.as_ref())
            .await?;
        self.DeviceView(Caller, Id).await
    }
    /// Forgets a folder of a device of the caller that no Session uses.
    pub async fn DeleteFolder(&self, Caller: &Caller, Device: &str, Id: &str) -> Result<()> {
        self.Identity.ReachDevice(Caller, Device).await?;
        if self.Store.DeleteFolder(Device, Id).await? {
            Ok(())
        } else {
            Err(Absent())
        }
    }
    pub async fn DeleteDevice(&self, Caller: &Caller, Id: &str) -> Result<()> {
        self.Identity.ReachDevice(Caller, Id).await?;
        self.Store.DeleteDevice(Id).await?;
        self.Folders.Forget(Id);
        Ok(())
    }
    pub async fn OpenFolder(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &FolderOpen,
    ) -> Result<Folder> {
        self.Identity.OwnDevice(Caller, Id).await?;
        let Digest = ArmillaryServerPorts::Digest(format!("{Id}:{}", Request.Path).as_bytes());
        self.Store
            .OpenFolder(
                &format!("{FolderPrefix}{}", &Digest[..32]),
                Id,
                &Request.Path,
            )
            .await
    }
    /// Opens the stream of calls for a device.
    pub async fn DeviceCalls(
        &self,
        Caller: &Caller,
        Id: &str,
        Peer: Option<&str>,
    ) -> Result<DeviceStream> {
        self.Identity.OwnDevice(Caller, Id).await?;
        let Stream = self.Folders.Open(Id, Peer)?;
        // Inputs may wait for this device.
        self.Sessions.WakeInputs();
        Ok(Stream)
    }
    pub async fn ReplyDeviceCall(
        &self,
        Caller: &Caller,
        Id: &str,
        Call: &str,
        Reply: DeviceReply,
    ) -> Result<()> {
        self.Identity.OwnDevice(Caller, Id).await?;
        self.Folders.Heard(Id);
        self.Folders.Answer(Id, Call, Reply).await
    }
    /// Tells a Run where it works, with the instructions and skills of the folder.
    pub(crate) async fn DescribePlace(&self, Snapshot: &mut SessionSnapshot) -> Result<()> {
        let Some(Folder) = Snapshot.Folder.clone() else {
            return Ok(());
        };
        let Online = self.Store.Online(&Folder.DeviceId);
        let Reported = if Online {
            self.Folders.Context(&Folder).await
        } else {
            None
        };
        let Context = match Reported {
            Some(Context) => {
                self.Store.SetFolderContext(&Folder.Id, &Context).await?;
                Some(Context)
            }
            None => self.Store.FolderContext(&Folder.Id).await?,
        };
        let Context = Context.unwrap_or(FolderContext {
            Instructions: None,
            Skills: None,
        });
        Describe(Snapshot, Online, Context.Instructions.as_deref());
        let Some(Skills) = Context.Skills.filter(|Skills| !Skills.is_empty()) else {
            return Ok(());
        };
        let Known = Snapshot.SkillDefinitions.get_or_insert_default();
        for (Name, Skill) in Skills {
            if ArmillaryServerPorts::Skills::ValidateDefinition(&Skill).is_ok() {
                Known.entry(Name).or_insert(Skill);
            }
        }
        let Allowed = &mut Snapshot.Recipe.Permissions.AllowedTools;
        if !Allowed.iter().any(|Name| Name == "Skill") {
            Allowed.push("Skill".into());
        }
        Snapshot.ToolDefinitions = self.Configuration.PinnedTools(Snapshot);
        Ok(())
    }
}
