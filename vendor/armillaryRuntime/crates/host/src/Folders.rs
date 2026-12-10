//! Sessions in folders of computers: the computers that are connected, the
//! calls they run, and the terms of a Session that works in a folder.
use crate::*;
use ArmillaryCore::Principals::{FOLDER, Resource};
use ArmillaryProtocol::{
    ComputerCall, ComputerCallKind, ComputerConnect, ComputerList, ComputerPlatform, ComputerReply,
    Folder, FolderContext, FolderOpen, SessionSnapshot, ToolPreview,
};
use ArmillaryTools::Folders::{BROWSER, Computers as Reaches, EDITOR, NOTEBOOK, NOTICE};
use std::{sync::Mutex as SyncMutex, time::Duration, time::Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

/// How long a call waits for a computer that went away.
const RETURN: Duration = Duration::from_secs(60);
/// How long a cancelled call waits for its answer.
const CANCELLATION: Duration = Duration::from_secs(10);
/// A computer that has not repeated `connectComputer` for this long is gone.
const SILENCE: Duration = Duration::from_secs(90);
/// How long the start of a Run waits for a folder's instructions.
const DESCRIPTION: Duration = Duration::from_secs(5);

struct Pending {
    call: ComputerCall,
    reply: oneshot::Sender<ComputerReply>,
}
struct Line {
    /// The open streams, newest last; the newest receives the calls.
    streams: Vec<(u64, mpsc::UnboundedSender<ComputerCall>)>,
    online: watch::Sender<bool>,
    heard: Instant,
    pending: BTreeMap<String, Pending>,
}
impl Default for Line {
    fn default() -> Self {
        Self {
            streams: Vec::new(),
            online: watch::Sender::new(false),
            heard: Instant::now(),
            pending: BTreeMap::new(),
        }
    }
}
impl Line {
    fn send(&self, call: &ComputerCall) {
        if let Some((_, stream)) = self.streams.last() {
            // A stream that ended is replaced, and the call is sent again.
            let _ = stream.send(call.clone());
        }
    }
    fn resend(&self) {
        for pending in self.pending.values() {
            self.send(&pending.call);
        }
    }
}

/// The computers of this Host.
#[derive(Clone)]
pub(crate) struct Computers {
    store: Store,
    lines: Arc<SyncMutex<BTreeMap<String, Line>>>,
}

/// A computer's open stream of calls; dropping it ends the stream.
pub struct ComputerStream {
    computers: Computers,
    computer: String,
    number: u64,
    calls: mpsc::UnboundedReceiver<ComputerCall>,
}
impl ComputerStream {
    /// The next call for the computer.
    pub async fn next(&mut self) -> Option<ComputerCall> {
        self.calls.recv().await
    }
    /// Whether the computer stopped repeating `connectComputer`.
    pub fn silent(&self) -> bool {
        self.computers
            .lock()
            .get(&self.computer)
            .is_none_or(|line| line.heard.elapsed() > SILENCE)
    }
}
impl Drop for ComputerStream {
    fn drop(&mut self) {
        let mut lines = self.computers.lock();
        let Some(line) = lines.get_mut(&self.computer) else {
            return;
        };
        let newest = line.streams.last().map(|(number, _)| *number);
        line.streams.retain(|(number, _)| *number != self.number);
        if line.streams.is_empty() {
            self.computers.store.setOnline(&self.computer, false);
            line.online.send_replace(false);
        } else if newest == Some(self.number) {
            line.resend();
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

fn offline(folder: &Folder) -> Fault {
    Fault::new(
        "workspace.offline",
        format!(
            "The computer {} is offline; its files and commands are not available",
            folder.computer
        ),
    )
    .param("computer", folder.computer.clone())
}

impl Computers {
    pub(crate) fn new(store: Store) -> Self {
        Self {
            store,
            lines: Arc::default(),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Line>> {
        self.lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn heard(&self, computer: &str) {
        self.lock().entry(computer.into()).or_default().heard = Instant::now();
    }
    fn open(&self, computer: &str) -> ComputerStream {
        static NUMBER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let number = NUMBER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (sender, calls) = mpsc::unbounded_channel();
        let mut lines = self.lock();
        let line = lines.entry(computer.into()).or_default();
        line.heard = Instant::now();
        line.streams.push((number, sender));
        self.store.setOnline(computer, true);
        line.online.send_replace(true);
        line.resend();
        drop(lines);
        ComputerStream {
            computers: self.clone(),
            computer: computer.into(),
            number,
            calls,
        }
    }
    fn answer(&self, computer: &str, call: &str, reply: ComputerReply) -> bool {
        self.lock()
            .get_mut(computer)
            .and_then(|line| line.pending.remove(call))
            .is_some_and(|pending| pending.reply.send(reply).is_ok())
    }
    fn forget(&self, computer: &str) {
        self.lock().remove(computer);
        self.store.setOnline(computer, false);
    }
    /// Sends a call and waits for what it comes to.
    async fn run(
        &self,
        cancel: &CancellationToken,
        folder: &Folder,
        call: ComputerCall,
    ) -> Outcome {
        let computer = &folder.computerId;
        let id = call.id.clone();
        let (reply, mut answer) = oneshot::channel();
        let mut online = {
            let mut lines = self.lock();
            let Some(line) = lines
                .get_mut(computer)
                .filter(|line| !line.streams.is_empty())
            else {
                return Outcome::Offline;
            };
            line.send(&call);
            line.pending.insert(id.clone(), Pending { call, reply });
            line.online.subscribe()
        };
        let gone = async {
            loop {
                if online.wait_for(|online| !online).await.is_err() {
                    return;
                }
                let returned = online.wait_for(|online| *online);
                if !matches!(tokio::time::timeout(RETURN, returned).await, Ok(Ok(_))) {
                    return;
                }
            }
        };
        tokio::pin!(gone);
        let cancelled = async {
            cancel.cancelled().await;
            if let Some(line) = self.lock().get(computer) {
                line.send(&ComputerCall {
                    id: id.clone(),
                    kind: ComputerCallKind::Cancel,
                    path: None,
                    call: None,
                    preview: None,
                });
            }
            tokio::time::sleep(CANCELLATION).await;
        };
        tokio::pin!(cancelled);
        let outcome = tokio::select! {
            reply = &mut answer => reply.map_or(Outcome::Lost, Outcome::Reply),
            _ = &mut cancelled => Outcome::Cancelled,
            _ = &mut gone => Outcome::Lost,
        };
        if let Some(line) = self.lock().get_mut(computer) {
            line.pending.remove(&id);
        }
        outcome
    }
    /// The instructions and skills of a folder, when its computer says them in time.
    async fn context(&self, folder: &Folder) -> Option<FolderContext> {
        let request = ComputerCall {
            id: id(),
            kind: ComputerCallKind::Describe,
            path: Some(folder.path.clone()),
            call: None,
            preview: None,
        };
        let call = request.id.clone();
        let cancel = CancellationToken::new();
        let asked = tokio::time::timeout(DESCRIPTION, self.run(&cancel, folder, request)).await;
        if let Some(line) = self.lock().get_mut(&folder.computerId) {
            line.pending.remove(&call);
        }
        match asked {
            Ok(Outcome::Reply(reply)) => reply.context,
            _ => None,
        }
    }
}

fn failure(call: &ToolCall, fault: Fault) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({ "error": fault }),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}
fn malformed() -> Fault {
    Fault::new(
        "tool.invalidResult",
        "The computer answered with something else than the call asked for",
    )
}

#[async_trait::async_trait]
impl Reaches for Computers {
    fn reach(&self, folder: &Folder) -> Result<()> {
        let reached = self
            .lock()
            .get(&folder.computerId)
            .is_some_and(|line| !line.streams.is_empty());
        reached.then_some(()).ok_or_else(|| offline(folder))
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
    ) -> Result<ToolPreview> {
        let request = ComputerCall {
            id: id(),
            kind: ComputerCallKind::Prepare,
            path: Some(folder.path.clone()),
            call: Some(call.clone()),
            preview: None,
        };
        match self.run(&context.control.cancel, folder, request).await {
            Outcome::Reply(ComputerReply {
                preview: Some(preview),
                ..
            }) => Ok(preview),
            Outcome::Reply(ComputerReply {
                fault: Some(fault), ..
            }) => Err(Fault::new(&fault.code, fault.message)),
            Outcome::Reply(_) => Err(malformed()),
            Outcome::Offline | Outcome::Lost => Err(offline(folder)),
            Outcome::Cancelled => Err(Fault::cancelled()),
        }
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        let changes = preview.is_some();
        // A read may run twice; a change is recorded by the computer under an
        // ID that a retry repeats.
        let key = if changes {
            ArmillaryCore::digest(
                &ArmillaryCore::StableJson::toVec(&json!([
                    context.sessionId,
                    context.runId,
                    call.id
                ]))
                .expect("JSON"),
            )
        } else {
            id()
        };
        let request = ComputerCall {
            id: key,
            kind: ComputerCallKind::Invoke,
            path: Some(folder.path.clone()),
            call: Some(call.clone()),
            preview: preview.cloned(),
        };
        let uncertain = |fault: Fault| {
            if changes {
                Err(fault)
            } else {
                Ok(failure(call, fault))
            }
        };
        match self.run(&context.control.cancel, folder, request).await {
            Outcome::Reply(ComputerReply {
                result: Some(result),
                ..
            }) if result.callId == call.id && result.name == call.name => Ok(result),
            Outcome::Reply(ComputerReply {
                fault: Some(fault), ..
            }) => {
                let known = Fault::new(&fault.code, fault.message);
                if fault.unknown == Some(true) {
                    uncertain(known)
                } else {
                    Ok(failure(call, known))
                }
            }
            Outcome::Reply(_) => uncertain(malformed()),
            Outcome::Offline => Ok(failure(call, offline(folder))),
            Outcome::Lost => uncertain(offline(folder)),
            Outcome::Cancelled => uncertain(Fault::cancelled()),
        }
    }
}

/// Tells the model where a Session in a folder works.
fn describe(snapshot: &mut SessionSnapshot, online: bool, instructions: Option<&str>) {
    let Some(folder) = &snapshot.folder else {
        return;
    };
    let system = match folder.platform {
        ComputerPlatform::Windows => "Windows",
        ComputerPlatform::Macos => "macOS",
        ComputerPlatform::Linux => "Linux",
    };
    let state = if online {
        ""
    } else {
        " The computer is offline now: its files and commands are not available until it returns. Answer from what you know, and say what you will do once it is back."
    };
    let note = format!(
        "## Workspace\n\nThis Session works in the folder `{}` on the operator's computer `{}`, which runs {system}. Paths are relative to that folder.{state}",
        folder.path, folder.computer
    );
    let note = match instructions {
        Some(text) => format!("{note}\n\n{text}"),
        None => note,
    };
    if let Some(prompt) = snapshot.prompts.get_mut("system") {
        prompt.content = if prompt.content.trim().is_empty() {
            note
        } else {
            format!("{}\n\n{note}", prompt.content.trim_end())
        };
        prompt.sha256 = ArmillaryCore::digest(prompt.content.as_bytes());
    }
}

fn absent() -> Fault {
    Fault::new("computer.notFound", "Computer does not exist")
}

impl Host {
    async fn computer(&self, caller: &Caller, id: &str) -> Result<()> {
        match self.store.computerOwner(id).await? {
            Some(owner) if owner == caller.owner() => Ok(()),
            _ => Err(absent()),
        }
    }
    pub async fn computers(&self, caller: &Caller) -> Result<ComputerList> {
        Ok(ComputerList {
            items: self.store.computers(caller.owner()).await?,
        })
    }
    pub async fn connectComputer(
        &self,
        caller: &Caller,
        request: &ComputerConnect,
    ) -> Result<ArmillaryProtocol::ComputerView> {
        if !self.store.connectComputer(caller.owner(), request).await? {
            return Err(absent());
        }
        self.folders.heard(&request.id);
        self.store
            .computers(caller.owner())
            .await?
            .into_iter()
            .find(|view| view.id == request.id)
            .ok_or_else(absent)
    }
    pub async fn deleteComputer(&self, caller: &Caller, id: &str) -> Result<()> {
        self.computer(caller, id).await?;
        self.store.deleteComputer(id).await?;
        self.folders.forget(id);
        Ok(())
    }
    pub async fn openFolder(
        &self,
        caller: &Caller,
        id: &str,
        request: &FolderOpen,
    ) -> Result<Folder> {
        self.computer(caller, id).await?;
        let digest = ArmillaryCore::digest(format!("{id}:{}", request.path).as_bytes());
        self.store
            .openFolder(&format!("{FOLDER}{}", &digest[..32]), id, &request.path)
            .await
    }
    /// Opens the stream of calls for a computer.
    pub async fn computerCalls(&self, caller: &Caller, id: &str) -> Result<ComputerStream> {
        self.computer(caller, id).await?;
        let stream = self.folders.open(id);
        // Inputs may wait for this computer.
        self.inputWake.notify_one();
        Ok(stream)
    }
    pub async fn replyComputerCall(
        &self,
        caller: &Caller,
        id: &str,
        call: &str,
        reply: ComputerReply,
    ) -> Result<()> {
        self.computer(caller, id).await?;
        self.folders.heard(id);
        if self.folders.answer(id, call, reply) {
            Ok(())
        } else {
            Err(Fault::new(
                "computer.callEnded",
                "Nothing waits for an answer to this call",
            ))
        }
    }
    /// The principals of the folders, by folder.
    pub(crate) async fn places(&self) -> Result<Places> {
        Ok(Places(self.store.folderOwners().await?))
    }
    /// The workspace a Session is to work in, with the folder when it is one.
    pub(crate) async fn placed(&self, caller: &Caller, workspace: &str) -> Result<Option<Folder>> {
        if !self.places().await?.allows(caller, workspace) {
            return Err(Fault::new("workspace.notFound", "Workspace does not exist")
                .param("workspace", workspace));
        }
        let folder = self.store.folder(workspace).await?;
        if folder.is_none() && !self.tools.workspaces.contains_key(workspace) {
            return Err(Fault::new(
                "workspace.notAuthorized",
                "Workspace ID is not authorized by this server",
            ));
        }
        Ok(folder)
    }
    /// A folder reaches the memory of a Recipe when its principal reaches a
    /// workspace of that memory.
    pub(crate) fn reachMemory(&self, caller: &Caller, snapshot: &SessionSnapshot) -> Result<()> {
        let roles = snapshot
            .agentDefinitions
            .iter()
            .flat_map(|all| all.values());
        let archives = [&snapshot.memoryArchives]
            .into_iter()
            .chain(roles.map(|role| &role.memoryArchives))
            .flatten()
            .flat_map(|archives| archives.values().map(|archive| &archive.workspaceIds));
        let spaces = snapshot
            .memorySpaces
            .iter()
            .flat_map(|spaces| spaces.values().map(|space| &space.workspaceIds));
        for workspaces in archives.chain(spaces) {
            if !workspaces
                .iter()
                .any(|workspace| caller.allows(Resource::Workspaces, workspace))
            {
                return Err(Fault::new(
                    "memory.workspace",
                    "The memory of this Agent Recipe is outside the caller's workspaces",
                ));
            }
        }
        Ok(())
    }
    /// Pins the tools and the identity of the place a Session works in.
    pub(crate) async fn pinPlace(
        &self,
        snapshot: &mut SessionSnapshot,
        workspace: &str,
    ) -> Result<()> {
        if let Some(folder) = self.store.folder(workspace).await? {
            snapshot.workspaceFingerprint = Some(ArmillaryCore::digest(
                format!("{}:{}", folder.computerId, folder.path).as_bytes(),
            ));
            snapshot.folder = Some(folder);
            self.fitFolder(snapshot);
        } else {
            snapshot.workspaceFingerprint = Some(
                self.tools
                    .workspaces
                    .get(workspace)
                    .ok_or_else(|| {
                        Fault::new("workspace.notAuthorized", "Pinned workspace is unavailable")
                    })?
                    .fingerprint()?,
            );
        }
        snapshot.toolDefinitions = self.pinnedTools(snapshot);
        Ok(())
    }
    /// Leaves out the tools of the Host that a folder does not have.
    fn fitFolder(&self, snapshot: &mut SessionSnapshot) {
        let has: std::collections::BTreeSet<String> = self
            .tools
            .describeFor(snapshot)
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        let lacks: std::collections::BTreeSet<String> = self
            .tools
            .describe()
            .into_iter()
            .map(|tool| tool.name)
            .filter(|name| !has.contains(name) && !crate::RetrievalTools::owns(name))
            .collect();
        let kept = |name: &String| !lacks.contains(name);
        let permissions = &mut snapshot.recipe.permissions;
        permissions.allowedTools.retain(kept);
        permissions.requireApproval.retain(kept);
        if let Some(deferred) = &mut permissions.deferredTools {
            deferred.retain(kept);
        }
        for resolved in snapshot
            .agentDefinitions
            .iter_mut()
            .flat_map(|definitions| definitions.values_mut())
        {
            resolved.definition.tools.retain(kept);
        }
        let lists = |tools: &[String], name: &str| tools.iter().any(|listed| listed == name);
        let list = |tools: &mut Vec<String>, name: &str| {
            if !lists(tools, name) {
                tools.push(name.into());
            }
        };
        let permissions = &mut snapshot.recipe.permissions;
        for name in ArmillaryCore::Dialogue::TOOLS {
            list(&mut permissions.allowedTools, name);
            list(&mut permissions.requireApproval, name);
        }
        if lists(&permissions.allowedTools, "Edit") {
            list(&mut permissions.allowedTools, NOTEBOOK);
            if lists(&permissions.requireApproval, "Edit") {
                list(&mut permissions.requireApproval, NOTEBOOK);
            }
        }
        if lists(&permissions.allowedTools, "Exec") {
            // A command in a folder is always asked for.
            list(&mut permissions.requireApproval, "Exec");
            list(&mut permissions.allowedTools, BROWSER);
            list(&mut permissions.requireApproval, BROWSER);
            list(&mut permissions.allowedTools, EDITOR);
            list(&mut permissions.allowedTools, NOTICE);
        }
    }
    /// Tells a Run where it works, with the instructions and skills of the folder.
    pub(crate) async fn describePlace(&self, snapshot: &mut SessionSnapshot) -> Result<()> {
        let Some(folder) = snapshot.folder.clone() else {
            return Ok(());
        };
        let online = self.store.online(&folder.computerId);
        let reported = if online {
            self.folders.context(&folder).await
        } else {
            None
        };
        let context = match reported {
            Some(context) => {
                self.store.setFolderContext(&folder.id, &context).await?;
                Some(context)
            }
            None => self.store.folderContext(&folder.id).await?,
        };
        let context = context.unwrap_or(FolderContext {
            instructions: None,
            skills: None,
        });
        describe(snapshot, online, context.instructions.as_deref());
        let Some(skills) = context.skills.filter(|skills| !skills.is_empty()) else {
            return Ok(());
        };
        let known = snapshot.skillDefinitions.get_or_insert_default();
        for (name, skill) in skills {
            if ArmillaryCore::Skills::validateDefinition(&skill).is_ok() {
                known.entry(name).or_insert(skill);
            }
        }
        let allowed = &mut snapshot.recipe.permissions.allowedTools;
        if !allowed.iter().any(|name| name == "Skill") {
            allowed.push("Skill".into());
        }
        snapshot.toolDefinitions = self.pinnedTools(snapshot);
        Ok(())
    }
}

/// Who may reach which workspace: a folder is its principal's, and a
/// workspace of the Host is for those with a grant.
pub(crate) struct Places(BTreeMap<String, String>);
impl Places {
    pub(crate) fn allows(&self, caller: &Caller, workspace: &str) -> bool {
        match self.0.get(workspace) {
            Some(owner) => owner == caller.owner(),
            None => caller.allows(Resource::Workspaces, workspace),
        }
    }
}
