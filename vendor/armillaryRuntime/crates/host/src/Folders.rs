//! Sessions in folders of computers: the computers that are connected, the
//! calls they run, and the terms of a Session that works in a folder.
use crate::*;
use ArmillaryCore::Principals::{FolderPrefix, Resource};
use ArmillaryProtocol::{
    ComputerCall, ComputerCallKind, ComputerConnect, ComputerList, ComputerPlatform, ComputerReply,
    Folder, FolderContext, FolderOpen, SessionSnapshot, ToolPreview,
};
use ArmillaryTools::Folders::{Browser, Computers as Reaches, Editor, Notebook, Notice};
use std::{sync::Mutex as SyncMutex, time::Duration, time::Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

/// How long a call waits for a computer that went away.
const Return: Duration = Duration::from_secs(60);
/// How long a cancelled call waits for its answer.
const Cancellation: Duration = Duration::from_secs(10);
/// A computer that has not repeated `ConnectComputer` for this long is gone.
const Silence: Duration = Duration::from_secs(90);
/// How long the start of a Run waits for a folder's instructions.
const Description: Duration = Duration::from_secs(5);

struct Pending {
    Call: ComputerCall,
    Reply: oneshot::Sender<ComputerReply>,
}
struct Line {
    /// The open streams, newest last; the newest receives the calls.
    Streams: Vec<(u64, mpsc::UnboundedSender<ComputerCall>)>,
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
    fn Send(&self, Call: &ComputerCall) {
        if let Some((_, Stream)) = self.Streams.last() {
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

/// The computers of this Host.
#[derive(Clone)]
pub(crate) struct Computers {
    Store: Store,
    Lines: Arc<SyncMutex<BTreeMap<String, Line>>>,
}

/// A computer's open stream of calls; dropping it ends the stream.
pub struct ComputerStream {
    Computers: Computers,
    Computer: String,
    Number: u64,
    Calls: mpsc::UnboundedReceiver<ComputerCall>,
}
impl ComputerStream {
    /// The next call for the computer.
    pub async fn Next(&mut self) -> Option<ComputerCall> {
        self.Calls.recv().await
    }
    /// Whether the computer stopped repeating `ConnectComputer`.
    pub fn Silent(&self) -> bool {
        self.Computers
            .Lock()
            .get(&self.Computer)
            .is_none_or(|Line| Line.Heard.elapsed() > Silence)
    }
}
impl Drop for ComputerStream {
    fn drop(&mut self) {
        let mut Lines = self.Computers.Lock();
        let Some(Line) = Lines.get_mut(&self.Computer) else {
            return;
        };
        let Newest = Line.Streams.last().map(|(Number, _)| *Number);
        Line.Streams.retain(|(Number, _)| *Number != self.Number);
        if Line.Streams.is_empty() {
            self.Computers.Store.SetOnline(&self.Computer, false);
            Line.Online.send_replace(false);
        } else if Newest == Some(self.Number) {
            Line.Resend();
        }
    }
}

/// What a call came to.
enum Outcome {
    Reply(ComputerReply),
    /// The computer was offline before the call was sent.
    Offline,
    /// The computer went away while it had the call.
    Lost,
    /// The call was cancelled and the computer did not answer.
    Cancelled,
}

fn Offline(Folder: &Folder) -> Fault {
    Fault::New(
        "Workspace.Offline",
        format!(
            "The computer {} is offline; its files and commands are not available",
            Folder.Computer
        ),
    )
    .Param("Computer", Folder.Computer.clone())
}

impl Computers {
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
    fn Heard(&self, Computer: &str) {
        self.Lock().entry(Computer.into()).or_default().Heard = Instant::now();
    }
    fn Open(&self, Computer: &str) -> ComputerStream {
        static Counter: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let Number = Counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (Sender, Calls) = mpsc::unbounded_channel();
        let mut Lines = self.Lock();
        let Line = Lines.entry(Computer.into()).or_default();
        Line.Heard = Instant::now();
        Line.Streams.push((Number, Sender));
        self.Store.SetOnline(Computer, true);
        Line.Online.send_replace(true);
        Line.Resend();
        drop(Lines);
        ComputerStream {
            Computers: self.clone(),
            Computer: Computer.into(),
            Number,
            Calls,
        }
    }
    fn Answer(&self, Computer: &str, Call: &str, Reply: ComputerReply) -> bool {
        self.Lock()
            .get_mut(Computer)
            .and_then(|Line| Line.Pending.remove(Call))
            .is_some_and(|Pending| Pending.Reply.send(Reply).is_ok())
    }
    fn Forget(&self, Computer: &str) {
        self.Lock().remove(Computer);
        self.Store.SetOnline(Computer, false);
    }
    /// Sends a call and waits for what it comes to.
    async fn Run(
        &self,
        Cancel: &CancellationToken,
        Folder: &Folder,
        Call: ComputerCall,
    ) -> Outcome {
        let Computer = &Folder.ComputerId;
        let Id = Call.Id.clone();
        let (Reply, mut Answer) = oneshot::channel();
        let mut Online = {
            let mut Lines = self.Lock();
            let Some(Line) = Lines
                .get_mut(Computer)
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
            if let Some(Line) = self.Lock().get(Computer) {
                Line.Send(&ComputerCall {
                    Id: Id.clone(),
                    Kind: ComputerCallKind::Cancel,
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
        if let Some(Line) = self.Lock().get_mut(Computer) {
            Line.Pending.remove(&Id);
        }
        Outcome
    }
    /// The instructions and skills of a folder, when its computer says them in time.
    async fn Context(&self, Folder: &Folder) -> Option<FolderContext> {
        let Request = ComputerCall {
            Id: Id(),
            Kind: ComputerCallKind::Describe,
            Path: Some(Folder.Path.clone()),
            Call: None,
            Preview: None,
        };
        let Call = Request.Id.clone();
        let Cancel = CancellationToken::new();
        let Asked = tokio::time::timeout(Description, self.Run(&Cancel, Folder, Request)).await;
        if let Some(Line) = self.Lock().get_mut(&Folder.ComputerId) {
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
        "The computer answered with something else than the call asked for",
    )
}

#[async_trait::async_trait]
impl Reaches for Computers {
    fn Reach(&self, Folder: &Folder) -> Result<()> {
        let Reached = self
            .Lock()
            .get(&Folder.ComputerId)
            .is_some_and(|Line| !Line.Streams.is_empty());
        Reached.then_some(()).ok_or_else(|| Offline(Folder))
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
    ) -> Result<ToolPreview> {
        let Request = ComputerCall {
            Id: Id(),
            Kind: ComputerCallKind::Prepare,
            Path: Some(Folder.Path.clone()),
            Call: Some(Call.clone()),
            Preview: None,
        };
        match self.Run(&Context.Control.Cancel, Folder, Request).await {
            Outcome::Reply(ComputerReply {
                Preview: Some(Preview),
                ..
            }) => Ok(Preview),
            Outcome::Reply(ComputerReply {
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
        // A read may run twice; a change is recorded by the computer under an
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
        let Request = ComputerCall {
            Id: Key,
            Kind: ComputerCallKind::Invoke,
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
        match self.Run(&Context.Control.Cancel, Folder, Request).await {
            Outcome::Reply(ComputerReply {
                Result: Some(Result),
                ..
            }) if Result.CallId == Call.Id && Result.Name == Call.Name => Ok(Result),
            Outcome::Reply(ComputerReply {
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
        ComputerPlatform::Windows => "Windows",
        ComputerPlatform::Macos => "macOS",
        ComputerPlatform::Linux => "Linux",
    };
    let State = if Online {
        ""
    } else {
        " The computer is offline now: its files and commands are not available until it returns. Answer from what you know, and say what you will do once it is back."
    };
    let Note = format!(
        "## Workspace\n\nThis Session works in the folder `{}` on the operator's computer `{}`, which runs {System}. Paths are relative to that folder.{State}",
        Folder.Path, Folder.Computer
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
    Fault::New("Computer.NotFound", "Computer does not exist")
}

impl Host {
    async fn Computer(&self, Caller: &Caller, Id: &str) -> Result<()> {
        match self.Store.ComputerOwner(Id).await? {
            Some(Owner) if Owner == Caller.Owner() => Ok(()),
            _ => Err(Absent()),
        }
    }
    pub async fn Computers(&self, Caller: &Caller) -> Result<ComputerList> {
        Ok(ComputerList {
            Items: self.Store.Computers(Caller.Owner()).await?,
        })
    }
    pub async fn ConnectComputer(
        &self,
        Caller: &Caller,
        Request: &ComputerConnect,
    ) -> Result<ArmillaryProtocol::ComputerView> {
        if !self.Store.ConnectComputer(Caller.Owner(), Request).await? {
            return Err(Absent());
        }
        self.Folders.Heard(&Request.Id);
        self.Store
            .Computers(Caller.Owner())
            .await?
            .into_iter()
            .find(|View| View.Id == Request.Id)
            .ok_or_else(Absent)
    }
    pub async fn DeleteComputer(&self, Caller: &Caller, Id: &str) -> Result<()> {
        self.Computer(Caller, Id).await?;
        self.Store.DeleteComputer(Id).await?;
        self.Folders.Forget(Id);
        Ok(())
    }
    pub async fn OpenFolder(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &FolderOpen,
    ) -> Result<Folder> {
        self.Computer(Caller, Id).await?;
        let Digest = ArmillaryCore::Digest(format!("{Id}:{}", Request.Path).as_bytes());
        self.Store
            .OpenFolder(
                &format!("{FolderPrefix}{}", &Digest[..32]),
                Id,
                &Request.Path,
            )
            .await
    }
    /// Opens the stream of calls for a computer.
    pub async fn ComputerCalls(&self, Caller: &Caller, Id: &str) -> Result<ComputerStream> {
        self.Computer(Caller, Id).await?;
        let Stream = self.Folders.Open(Id);
        // Inputs may wait for this computer.
        self.InputWake.notify_one();
        Ok(Stream)
    }
    pub async fn ReplyComputerCall(
        &self,
        Caller: &Caller,
        Id: &str,
        Call: &str,
        Reply: ComputerReply,
    ) -> Result<()> {
        self.Computer(Caller, Id).await?;
        self.Folders.Heard(Id);
        if self.Folders.Answer(Id, Call, Reply) {
            Ok(())
        } else {
            Err(Fault::New(
                "Computer.CallEnded",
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
                format!("{}:{}", Folder.ComputerId, Folder.Path).as_bytes(),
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
        let Online = self.Store.Online(&Folder.ComputerId);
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
