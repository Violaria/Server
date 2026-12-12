//! Sessions in folders of devices: the devices that are connected, the
//! calls they run, and the terms of a Session that works in a folder.
use crate::*;
use ArmillaryCore::Principals::{FolderPrefix, Resource};
use ArmillaryProtocol::{
    DeviceCall, DeviceCallKind, DeviceJoin, DeviceJoined, DeviceLease, DeviceList,
    DeviceMembership, DevicePlatform, DevicePrograms, DeviceReply, DeviceView, Folder,
    FolderContext, FolderOpen, SessionSnapshot, ToolPreview,
};
use ArmillaryTools::Folders::{Browser, Devices as Reaches, Editor, Notebook, Notice};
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
}
impl Default for Line {
    fn default() -> Self {
        Self {
            Streams: Vec::new(),
            Online: watch::Sender::new(false),
            Heard: Instant::now(),
            Pending: BTreeMap::new(),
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
    fn Heard(&self, Device: &str) {
        self.Lock().entry(Device.into()).or_default().Heard = Instant::now();
    }
    /// Opens a stream for the machine named `host`; a device whose streams
    /// come from another machine is refused, as two machines with one
    /// credential would be one device.
    fn Open(&self, Device: &str, Host: Option<&str>) -> Result<DeviceStream> {
        static Counter: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let mut Lines = self.Lock();
        let Line = Lines.entry(Device.into()).or_default();
        if let Some(Other) = Line.Streams.iter().find_map(|(_, Other, _)| {
            Other
                .as_deref()
                .filter(|Other| Host.is_some_and(|Host| Host != *Other))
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
        Line.Streams.push((Number, Host.map(str::to_owned), Sender));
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
    fn Answer(&self, Device: &str, Call: &str, Reply: DeviceReply) -> bool {
        self.Lock()
            .get_mut(Device)
            .and_then(|Line| Line.Pending.remove(Call))
            .is_some_and(|Pending| Pending.Reply.send(Reply).is_ok())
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
            ArmillaryCore::Digest(
                &ArmillaryCore::StableJson::ToVec(&json!([
                    Context.SessionId,
                    Context.RunId,
                    Call.Id
                ]))
                .expect("JSON"),
            )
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
        Prompt.Sha256 = ArmillaryCore::Digest(Prompt.Content.as_bytes());
    }
}

fn Absent() -> Fault {
    Fault::New("Device.NotFound", "Device does not exist")
}
pub(crate) fn Revoked() -> Fault {
    Fault::New(
        "Device.Revoked",
        "The device's credential was revoked; it may join again",
    )
}

impl Host {
    /// Admits a device of the caller.
    async fn Device(&self, Caller: &Caller, Id: &str) -> Result<()> {
        match self.Store.DeviceStanding(Id).await? {
            Some(Standing) if Standing.Owner == Caller.Owner() => Ok(()),
            _ => Err(Absent()),
        }
    }
    /// Admits the device a credential belongs to while that is valid; a
    /// credential reaches no other device.
    async fn OwnDevice(&self, Caller: &Caller, Id: &str) -> Result<()> {
        let Standing = self
            .Store
            .DeviceStanding(Id)
            .await?
            .filter(|Standing| Standing.Owner == Caller.Owner())
            .ok_or_else(Absent)?;
        if let Caller::Principal { KeyId, .. } = Caller
            && (Standing.KeyId.is_none() || Standing.KeyId != *KeyId)
        {
            return Err(Absent());
        }
        match Standing.Membership {
            DeviceMembership::Active => Ok(()),
            DeviceMembership::Revoked => Err(Revoked()),
            DeviceMembership::Expired => Err(Fault::New(
                "Device.LeaseExpired",
                "The device's registration lease has ended; it may join again",
            )),
        }
    }
    async fn DeviceView(&self, Caller: &Caller, Id: &str) -> Result<DeviceView> {
        self.Store
            .Devices(Caller.Owner())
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
    /// Joins a device with its operator's key: a new device, or with
    /// `Rejoin` one of the caller's that keeps its ID, number, name and
    /// folders. The device credential appears only in this answer; the
    /// embedded Host's owner gets none.
    pub async fn JoinDevice(&self, Caller: &Caller, Join: &DeviceJoin) -> Result<DeviceJoined> {
        Caller.RequireScope(&Scope::DevicesJoin)?;
        if Join.Name.trim().is_empty() {
            return Err(Fault::New("Request.Invalid", "A device needs a host name"));
        }
        let Nothing = ResourceGrant::Ids(ResourceGrantList {
            Kind: "Ids".into(),
            Ids: vec![],
        });
        let Access = PrincipalAccess {
            Scopes: vec![Scope::DevicesConnect],
            Grants: ResourceGrants {
                Models: Nothing.clone(),
                Recipes: Nothing.clone(),
                Workspaces: Nothing,
            },
        };
        let Issued = match Caller {
            Caller::Principal { .. } => Some(ArmillaryCore::Principals::IssueKey()?),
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
        if let Some(Capabilities) = &Join.Capabilities {
            self.Store
                .RecordCapabilities(&Id, Capabilities, None)
                .await?;
        }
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
        self.OwnDevice(Caller, Id).await?;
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
        self.Device(Caller, Id).await?;
        self.Store.SetDevicePrograms(Id, &Programs.Allowed).await?;
        self.DeviceView(Caller, Id).await
    }
    /// Revokes the credential of a device of the caller; its streams end.
    pub async fn RevokeDevice(&self, Caller: &Caller, Id: &str) -> Result<DeviceView> {
        self.Device(Caller, Id).await?;
        self.Store.RevokeDevice(Id).await?;
        self.Folders.Forget(Id);
        self.DeviceView(Caller, Id).await
    }
    /// Gives a device of the caller another name.
    pub async fn RenameDevice(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &ArmillaryProtocol::DeviceRename,
    ) -> Result<ArmillaryProtocol::DeviceView> {
        self.Device(Caller, Id).await?;
        let Name = Request.Name.trim();
        if Name.is_empty() {
            return Err(Fault::New("Request.Invalid", "A device needs a name"));
        }
        self.Store.RenameDevice(Id, Name).await?;
        self.DeviceView(Caller, Id).await
    }
    /// Forgets a folder of a device of the caller that no Session uses.
    pub async fn DeleteFolder(&self, Caller: &Caller, Device: &str, Id: &str) -> Result<()> {
        self.Device(Caller, Device).await?;
        if self.Store.DeleteFolder(Device, Id).await? {
            Ok(())
        } else {
            Err(Absent())
        }
    }
    pub async fn DeleteDevice(&self, Caller: &Caller, Id: &str) -> Result<()> {
        self.Device(Caller, Id).await?;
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
        self.OwnDevice(Caller, Id).await?;
        let Digest = ArmillaryCore::Digest(format!("{Id}:{}", Request.Path).as_bytes());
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
        Host: Option<&str>,
    ) -> Result<DeviceStream> {
        self.OwnDevice(Caller, Id).await?;
        let Stream = self.Folders.Open(Id, Host)?;
        // Inputs may wait for this device.
        self.InputWake.notify_one();
        Ok(Stream)
    }
    pub async fn ReplyDeviceCall(
        &self,
        Caller: &Caller,
        Id: &str,
        Call: &str,
        Reply: DeviceReply,
    ) -> Result<()> {
        self.OwnDevice(Caller, Id).await?;
        self.Folders.Heard(Id);
        if self.Folders.Answer(Id, Call, Reply) {
            Ok(())
        } else {
            Err(Fault::New(
                "Device.CallEnded",
                "Nothing waits for an answer to this call",
            ))
        }
    }
    /// The principals of the folders, by folder.
    pub(crate) async fn Places(&self) -> Result<Places> {
        Ok(Places(self.Store.FolderOwners().await?))
    }
    /// The workspace a Session is to work in, with the folder when it is one.
    pub(crate) async fn Placed(&self, Caller: &Caller, Workspace: &str) -> Result<Option<Folder>> {
        if !self.Places().await?.Allows(Caller, Workspace) {
            return Err(Fault::New("Workspace.NotFound", "Workspace does not exist")
                .Param("Workspace", Workspace));
        }
        let Folder = self.Store.Folder(Workspace).await?;
        if Folder.is_none() && !self.Tools.Workspaces.contains_key(Workspace) {
            return Err(Fault::New(
                "Workspace.NotAuthorized",
                "Workspace ID is not authorized by this server",
            ));
        }
        Ok(Folder)
    }
    /// A folder reaches the memory of a Recipe when its principal reaches a
    /// workspace of that memory.
    pub(crate) fn ReachMemory(&self, Caller: &Caller, Snapshot: &SessionSnapshot) -> Result<()> {
        let Roles = Snapshot
            .AgentDefinitions
            .iter()
            .flat_map(|All| All.values());
        let Archives = [&Snapshot.MemoryArchives]
            .into_iter()
            .chain(Roles.map(|Role| &Role.MemoryArchives))
            .flatten()
            .flat_map(|Archives| Archives.values().map(|Archive| &Archive.WorkspaceIds));
        let Spaces = Snapshot
            .MemorySpaces
            .iter()
            .flat_map(|Spaces| Spaces.values().map(|Space| &Space.WorkspaceIds));
        for Workspaces in Archives.chain(Spaces) {
            if !Workspaces
                .iter()
                .any(|Workspace| Caller.Allows(Resource::Workspaces, Workspace))
            {
                return Err(Fault::New(
                    "Memory.Workspace",
                    "The memory of this Agent Recipe is outside the caller's workspaces",
                ));
            }
        }
        Ok(())
    }
    /// Pins the tools and the identity of the place a Session works in.
    pub(crate) async fn PinPlace(
        &self,
        Snapshot: &mut SessionSnapshot,
        Workspace: &str,
    ) -> Result<()> {
        if let Some(Folder) = self.Store.Folder(Workspace).await? {
            Snapshot.WorkspaceFingerprint = Some(ArmillaryCore::Digest(
                format!("{}:{}", Folder.DeviceId, Folder.Path).as_bytes(),
            ));
            Snapshot.Folder = Some(Folder);
            self.FitFolder(Snapshot);
        } else {
            Snapshot.WorkspaceFingerprint = Some(
                self.Tools
                    .Workspaces
                    .get(Workspace)
                    .ok_or_else(|| {
                        Fault::New("Workspace.NotAuthorized", "Pinned workspace is unavailable")
                    })?
                    .Fingerprint()?,
            );
        }
        Snapshot.ToolDefinitions = self.PinnedTools(Snapshot);
        Ok(())
    }
    /// Leaves out the tools of the Host that a folder does not have.
    fn FitFolder(&self, Snapshot: &mut SessionSnapshot) {
        let Has: std::collections::BTreeSet<String> = self
            .Tools
            .DescribeFor(Snapshot)
            .into_iter()
            .map(|Tool| Tool.Name)
            .collect();
        let Lacks: std::collections::BTreeSet<String> = self
            .Tools
            .Describe()
            .into_iter()
            .map(|Tool| Tool.Name)
            .filter(|Name| !Has.contains(Name) && !crate::RetrievalTools::Owns(Name))
            .collect();
        let Kept = |Name: &String| !Lacks.contains(Name);
        let Permissions = &mut Snapshot.Recipe.Permissions;
        Permissions.AllowedTools.retain(Kept);
        Permissions.RequireApproval.retain(Kept);
        if let Some(Deferred) = &mut Permissions.DeferredTools {
            Deferred.retain(Kept);
        }
        for Resolved in Snapshot
            .AgentDefinitions
            .iter_mut()
            .flat_map(|Definitions| Definitions.values_mut())
        {
            Resolved.Definition.Tools.retain(Kept);
        }
        let Lists = |Tools: &[String], Name: &str| Tools.iter().any(|Listed| Listed == Name);
        let List = |Tools: &mut Vec<String>, Name: &str| {
            if !Lists(Tools, Name) {
                Tools.push(Name.into());
            }
        };
        let Permissions = &mut Snapshot.Recipe.Permissions;
        for Name in ArmillaryCore::Dialogue::Tools {
            List(&mut Permissions.AllowedTools, Name);
            List(&mut Permissions.RequireApproval, Name);
        }
        if Lists(&Permissions.AllowedTools, "Edit") {
            List(&mut Permissions.AllowedTools, Notebook);
            if Lists(&Permissions.RequireApproval, "Edit") {
                List(&mut Permissions.RequireApproval, Notebook);
            }
        }
        if Lists(&Permissions.AllowedTools, "Exec") {
            // A command in a folder is always asked for.
            List(&mut Permissions.RequireApproval, "Exec");
            List(&mut Permissions.AllowedTools, Browser);
            List(&mut Permissions.RequireApproval, Browser);
            List(&mut Permissions.AllowedTools, Editor);
            List(&mut Permissions.AllowedTools, Notice);
        }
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
            if ArmillaryCore::Skills::ValidateDefinition(&Skill).is_ok() {
                Known.entry(Name).or_insert(Skill);
            }
        }
        let Allowed = &mut Snapshot.Recipe.Permissions.AllowedTools;
        if !Allowed.iter().any(|Name| Name == "Skill") {
            Allowed.push("Skill".into());
        }
        Snapshot.ToolDefinitions = self.PinnedTools(Snapshot);
        Ok(())
    }
}

/// Who may reach which workspace: a folder is its principal's, and a
/// workspace of the Host is for those with a grant.
pub(crate) struct Places(BTreeMap<String, String>);
impl Places {
    pub(crate) fn Allows(&self, Caller: &Caller, Workspace: &str) -> bool {
        match self.0.get(Workspace) {
            Some(Owner) => Owner == Caller.Owner(),
            None => Caller.Allows(Resource::Workspaces, Workspace),
        }
    }
}
