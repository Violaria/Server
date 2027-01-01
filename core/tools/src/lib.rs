//! Explicit server workspaces and effect-aware resource locks.
use ArmillaryProtocol::{SideEffect, ToolCall, ToolPreview, ToolResult};
use ArmillaryServerPorts::{
    Fault, Result, Schemas::SchemaCache, SessionContext, ToolHost, ToolSpec,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::RwLock;

pub mod Execution;
mod Files;
pub mod Folders;
mod Inventory;
mod Jobs;
mod Limits;
pub mod Mcp;
mod Process;
mod ProjectSettings;
pub mod Pty;
pub use Jobs::CommandJobExecutor;
mod Search;
pub mod Worktree;
pub use Execution::{Executable, ExecutionConfig};
pub use Worktree::{GitDirectory, WorktreeChanges, WorktreeGit};
mod Platform;
pub mod Worker;
/// System runtime directories every sandbox binds read-only, when present.
pub(crate) const SandboxSystem: [&str; 5] = ["/usr", "/bin", "/lib", "/lib64", "/etc/ld.so.cache"];
pub use Worker::{
    HookProgram, HookPrograms, WorkerConfig, WorkerIsolation, WorkerSandbox, Workers,
    WorkspaceAccess,
};

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn ReadIsBoundedAndCannotEscapePinnedWorkspace() {
        let Root = tempfile::tempdir().unwrap();
        let Outside = tempfile::tempdir().unwrap();
        std::fs::write(Root.path().join("text"), "abcdefgh").unwrap();
        std::fs::write(Outside.path().join("secret"), "hidden").unwrap();
        std::os::unix::fs::symlink(Outside.path().join("secret"), Root.path().join("escape"))
            .unwrap();
        let Workspace = Workspace::Open(Root.path()).unwrap();
        assert_eq!(
            Workspace.Read("text", 2, 3).unwrap(),
            json!({"Path":"text","Offset":2,"Text":"cde","Truncated":true})
        );
        assert!(Workspace.Read("escape", 0, 32).is_err());
        assert!(Workspace.Read("../secret", 0, 32).is_err());
        assert!(Workspace.Read("/etc/passwd", 0, 32).is_err());
        assert_eq!(
            Workspace.Read(".", 0, 32).unwrap_err().Code,
            "Tool.NotRegular"
        );
        // A permitted symlink to another file inside the same root stays usable.
        std::os::unix::fs::symlink("text", Root.path().join("inside")).unwrap();
        assert!(Workspace.Read("inside", 0, 32).is_ok());
    }
    fn Call(Name: &str, Arguments: Value) -> ToolCall {
        ToolCall {
            Id: "Call".into(),
            Name: Name.into(),
            Arguments,
        }
    }
    #[test]
    fn ReadArgumentsWithoutAPathAreAFault() {
        let Decoded = ReadArguments::Decode(&Call("Read", json!({"Path":"Text"}))).unwrap();
        assert_eq!(
            (Decoded.Offset(), Decoded.Limit()),
            (0, DefaultReadBytes as usize)
        );
        for Arguments in [
            json!({"Offset":2}),
            json!({"Path":7}),
            json!({"Path":"Text","Limit":"8"}),
        ] {
            assert_eq!(
                ReadArguments::Decode(&Call("Read", Arguments))
                    .err()
                    .unwrap()
                    .Code,
                "Tool.InvalidArguments"
            );
        }
    }
    #[test]
    fn InspectFileArgumentsWithoutAPathAreAFault() {
        for Arguments in [json!({}), json!({"Path":null})] {
            assert_eq!(
                InspectFileArguments::Decode(&Call("InspectFile", Arguments))
                    .err()
                    .unwrap()
                    .Code,
                "Tool.InvalidArguments"
            );
        }
    }
}

pub(crate) struct MutationLease(File);
impl Drop for MutationLease {
    fn drop(&mut self) {
        // Drop path with no caller to tell: closing the file right after
        // releases the lock even when the explicit unlock fails.
        if self.0.unlock().is_err() {
            eprintln!("Directory lock release failed");
        }
    }
}

#[derive(Clone)]
pub struct Workspace {
    Directory: Arc<File>,
    pub Path: PathBuf,
    pub Access: Arc<RwLock<()>>,
    /// The base repository's git directory that a worktree's sandboxes bind.
    pub Git: Option<Arc<GitDirectory>>,
}
impl ArmillaryServerPorts::WorkspaceGate for Workspace {
    fn Key(&self) -> String {
        self.Path.display().to_string()
    }
    fn TryHold(
        &self,
        Recovering: bool,
    ) -> Result<
        std::result::Result<
            ArmillaryServerPorts::WorkspaceHold,
            ArmillaryServerPorts::WorkspaceBusy,
        >,
    > {
        // Shared: reads continue, effects wait for the Job. A waiting effect
        // also makes this fail, so effects are not overtaken by Jobs.
        let Ok(Guard) = self.Access.clone().try_read_owned() else {
            return Ok(Err(ArmillaryServerPorts::WorkspaceBusy::Run));
        };
        if !Recovering {
            // The Job's own effect takes the lease when it starts; this only
            // waits while another process has it.
            match self.MutationLease() {
                Ok(Lease) => drop(Lease),
                Err(Error) if Error.Code == "File.Busy" => {
                    return Ok(Err(ArmillaryServerPorts::WorkspaceBusy::External));
                }
                Err(Error) => return Err(Error),
            }
        }
        Ok(Ok(Box::new(Guard)))
    }
}
impl Workspace {
    pub(crate) fn MutationLease(&self) -> Result<MutationLease> {
        let File = self.OpenRelative(".", true)?;
        File.try_lock().map_err(|_| {
            Fault::New(
                "File.Busy",
                "Another cooperating writer holds this workspace",
            )
        })?;
        Ok(MutationLease(File))
    }
    pub(crate) fn OpenRelative(&self, Relative: &str, Directory: bool) -> Result<File> {
        self.OpenChecked(Relative, Directory)?.map_err(|_| {
            Fault::New(
                "Workspace.PathDenied",
                "Workspace path is unavailable or contains a symbolic link",
            )
        })
    }
    /// Opens a file like `OpenRelative`; a path that does not exist is `None`.
    pub(crate) fn OpenIfPresent(&self, Relative: &str) -> Result<Option<File>> {
        match self.OpenChecked(Relative, false)? {
            Ok(File) => Ok(Some(File)),
            Err(rustix::io::Errno::NOENT | rustix::io::Errno::NOTDIR) => Ok(None),
            Err(_) => Err(Fault::New(
                "Workspace.PathDenied",
                "Workspace path is unavailable or contains a symbolic link",
            )),
        }
    }
    /// Checks that `relative` is a clean workspace path, then opens it beneath the
    /// workspace without following links.
    fn OpenChecked(
        &self,
        Relative: &str,
        Directory: bool,
    ) -> Result<std::result::Result<File, rustix::io::Errno>> {
        use std::path::Component;
        if Relative != "."
            && (Relative.is_empty()
                || Relative
                    .split('/')
                    .any(|Part| Part.is_empty() || Part == "." || Part == "..")
                || Relative.chars().any(char::is_control)
                || Path::new(Relative)
                    .components()
                    .any(|Path| !matches!(Path, Component::Normal(_))))
        {
            return Err(Fault::New(
                "Workspace.PathDenied",
                "Expected a clean relative workspace path",
            ));
        }
        let Opened = rustix::fs::openat2(
            self.Directory.as_ref(),
            Relative,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NONBLOCK
                | if Directory {
                    rustix::fs::OFlags::DIRECTORY
                } else {
                    rustix::fs::OFlags::empty()
                },
            rustix::fs::Mode::empty(),
            rustix::fs::ResolveFlags::BENEATH
                | rustix::fs::ResolveFlags::NO_SYMLINKS
                | rustix::fs::ResolveFlags::NO_MAGICLINKS,
        );
        Ok(Opened.map(File::from))
    }
    /// The directory's identity: its path, its file system and its inode. The
    /// file system is named by its ID, which keeps across reboots and disk
    /// renumbering, unlike the device number.
    pub fn Fingerprint(&self) -> Result<String> {
        let Metadata = self
            .Directory
            .metadata()
            .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?;
        let FileSystem = rustix::fs::fstatvfs(&*self.Directory)
            .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?;
        use std::os::unix::fs::MetadataExt;
        Ok(ArmillaryServerPorts::Digest(
            format!(
                "{}:{:x}:{}",
                self.Path.display(),
                FileSystem.f_fsid,
                Metadata.ino()
            )
            .as_bytes(),
        ))
    }
    pub fn Open(Path: &Path) -> Result<Self> {
        let Path = Path
            .canonicalize()
            .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?;
        if !Path.is_dir() {
            return Err(Fault::New(
                "Workspace.Invalid",
                "Workspace must be a directory",
            ));
        }
        let Directory = Arc::new(
            File::open(&Path)
                .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?,
        );
        let Workspace = Self {
            Directory,
            Path,
            Access: Arc::new(RwLock::new(())),
            Git: None,
        };
        // Every file tool resolves paths with openat2: a kernel or policy that
        // refuses it stops the Host here, not each call.
        if let Err(Errno) = Workspace.OpenChecked(".", true)? {
            return Err(Platform::WorkspaceUnopened(Errno));
        }
        Ok(Workspace)
    }
    /// Opens a worktree whose sandboxes also bind the base repository's git
    /// directory. The directory must still be the one recorded.
    pub fn OpenWorktree(Path: &Path, Identity: (u64, u64), Git: GitDirectory) -> Result<Self> {
        let mut Workspace = Self::Open(Path)?;
        let Metadata = Workspace
            .Directory
            .metadata()
            .map_err(|_| WorktreeMissing())?;
        use std::os::unix::fs::MetadataExt;
        if Workspace.Path != Path || (Metadata.dev(), Metadata.ino()) != Identity {
            return Err(WorktreeMissing());
        }
        Git.Open()?;
        Workspace.Git = Some(Arc::new(Git));
        Ok(Workspace)
    }
    /// The device and inode of the workspace directory.
    pub fn Identity(&self) -> Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let Metadata = self
            .Directory
            .metadata()
            .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?;
        Ok((Metadata.dev(), Metadata.ino()))
    }
    fn Read(&self, Relative: &str, Offset: u64, Limit: usize) -> Result<Value> {
        // openat2 resolves relative to the pinned directory descriptor atomically.
        // BENEATH prevents symlink/rename races escaping the authorized workspace;
        // NONBLOCK prevents named pipes from trapping a blocking worker thread.
        let File = rustix::fs::openat2(
            self.Directory.as_ref(),
            Relative,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
            rustix::fs::ResolveFlags::BENEATH | rustix::fs::ResolveFlags::NO_MAGICLINKS,
        )
        .map(File::from)
        .map_err(|_| {
            Fault::New(
                "Workspace.PathDenied",
                "File path is absent or outside the authorized workspace",
            )
        })?;
        if !File
            .metadata()
            .map_err(|Error| Fault::New("Tool.ReadFailed", Error.to_string()))?
            .is_file()
        {
            return Err(Fault::New(
                "Tool.NotRegular",
                "Read accepts regular files only",
            ));
        }
        use std::io::{Seek, SeekFrom};
        let mut File = File;
        let Failed = |Error: std::io::Error| Fault::New("Tool.ReadFailed", Error.to_string());
        if Offset == 0 {
            let mut Head = Vec::new();
            (&mut File)
                .take(12)
                .read_to_end(&mut Head)
                .map_err(Failed)?;
            if let Some(MediaType) = ArmillaryServerPorts::ToolImages::MediaType(&Head) {
                File.seek(SeekFrom::Start(0)).map_err(Failed)?;
                let mut Bytes = Vec::new();
                File.take(ArmillaryServerPorts::ToolImages::MaxBytes + 1)
                    .read_to_end(&mut Bytes)
                    .map_err(Failed)?;
                return ArmillaryServerPorts::ToolImages::Content(Relative, MediaType, &Bytes);
            }
        }
        File.seek(SeekFrom::Start(Offset)).map_err(Failed)?;
        let mut Bytes = Vec::new();
        File.take(Limit as u64 + 1)
            .read_to_end(&mut Bytes)
            .map_err(|Error| Fault::New("Tool.ReadFailed", Error.to_string()))?;
        let Truncated = Bytes.len() > Limit;
        Bytes.truncate(Limit);
        // A page that ends inside a character ends before it.
        if let Err(Error) = std::str::from_utf8(&Bytes)
            && Error.error_len().is_none()
            && Truncated
        {
            Bytes.truncate(Error.valid_up_to());
        }
        let Text = String::from_utf8(Bytes).map_err(|_| {
            Fault::New(
                "Tool.NotText",
                "Read requires UTF-8 text; adjust offset to a character boundary",
            )
        })?;
        Ok(json!({"Path":Relative,"Offset":Offset,"Text":Text,"Truncated":Truncated}))
    }
}

/// Bytes a Read call returns when it states no limit.
const DefaultReadBytes: u64 = 32_768;
/// Arguments of Read as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArguments {
    Path: String,
    Offset: Option<u64>,
    Limit: Option<u64>,
}
impl ReadArguments {
    fn Decode(Call: &ToolCall) -> Result<Self> {
        serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
    }
    /// A read that states no offset starts at the first byte.
    fn Offset(&self) -> u64 {
        match self.Offset {
            Some(Explicit) => Explicit,
            // An initial read starts at the beginning of the file.
            None => 0,
        }
    }
    /// A read that states no limit gets the default page.
    fn Limit(&self) -> usize {
        (match self.Limit {
            Some(Explicit) => Explicit,
            // Unbounded reads still use one page.
            None => DefaultReadBytes,
        }) as usize
    }
}
/// Arguments of InspectFile as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectFileArguments {
    Path: String,
}
impl InspectFileArguments {
    fn Decode(Call: &ToolCall) -> Result<Self> {
        serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
    }
}

fn WorktreeMissing() -> Fault {
    Fault::New(
        "Worktree.Missing",
        "The Session's worktree directory is missing or was replaced",
    )
}

pub struct Tools {
    pub Workspaces: BTreeMap<String, Workspace>,
    /// Opened worktrees by worktree ID; a Session that names one uses it.
    Worktrees: std::sync::RwLock<BTreeMap<String, Workspace>>,
    pub Workers: Workers,
    /// Compiled schemas of the built-in tools; equal schemas compile once.
    Schemas: SchemaCache,
    Validator: Arc<jsonschema::Validator>,
    Spec: ToolSpec,
    FileTools: Files::FileTools,
    SearchTools: Search::SearchTools,
    Execution: Option<Arc<Execution::Execution>>,
    /// One lock per effectful worker capability. A worker runs in its own
    /// directory, outside every workspace, so its effects are serialized per
    /// worker rather than per workspace.
    WorkerEffects: BTreeMap<String, Arc<tokio::sync::Mutex<()>>>,
    Mcp: Option<Arc<Mcp::Mcp>>,
    FolderExec: Folders::Exec,
    Desk: Folders::Desk,
    Devices: std::sync::OnceLock<Arc<dyn Folders::Devices>>,
}
impl Tools {
    pub fn New(
        Workspaces: BTreeMap<String, Workspace>,
        Workers: Workers,
        Description: String,
    ) -> Result<Self> {
        let Schema = json!({"type":"object","properties":{"Path":{"type":"string","minLength":1,"maxLength":4096},"Offset":{"type":"integer","minimum":0},"Limit":{"type":"integer","minimum":1,"maximum":Limits::ReadBytes}},"required":["Path"],"additionalProperties":false});
        let Schemas = SchemaCache::default();
        let Validator = Schemas
            .Compiled(&Schema)
            .map_err(|Error| Fault::New("Tool.Schema", Error))?;
        let Spec = ToolSpec {
            Freeform: None,
            Name: "Read".into(),
            Description,
            InputSchema: Schema,
            SideEffect: SideEffect::None,
            OutputSchema: json!({"type":"object","required":["Path"]}),
            ImplementationDigest: "armillaryRead".into(),
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                "File.Read",
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            ),
        };
        if Workers
            .Describe()
            .iter()
            .any(|Spec| [Inventory::Name, Inventory::SearchTool].contains(&Spec.Name.as_str()))
        {
            return Err(Fault::New(
                "Tool.Duplicate",
                "Worker duplicates ListTools or ToolSearch",
            ));
        }
        let WorkerEffects = Workers
            .Describe()
            .into_iter()
            .filter(|Spec| Spec.SideEffect != SideEffect::None)
            .map(|Spec| (Spec.Name, Arc::default()))
            .collect();
        let FolderExec = Folders::Exec::New(&Schemas)?;
        let Desk = Folders::Desk::New(&Schemas)?;
        Ok(Self {
            Workspaces,
            Worktrees: Default::default(),
            Workers,
            WorkerEffects,
            Schemas,
            Validator,
            Spec,
            FileTools: Files::FileTools::default(),
            SearchTools: Search::SearchTools::default(),
            Execution: None,
            Mcp: None,
            FolderExec,
            Desk,
            Devices: Default::default(),
        })
    }
    pub fn WithFileTools(mut self, Descriptions: BTreeMap<String, String>) -> Result<Self> {
        let (Search, Files) = Descriptions
            .into_iter()
            .partition(|(Name, _)| ["Glob", "Grep"].contains(&Name.as_str()));
        self.FileTools = Files::FileTools::New(Files, &self.Schemas)?;
        self.SearchTools = Search::SearchTools::New(Search, &self.Schemas)?;
        if self.Workers.Describe().iter().any(|Spec| {
            Spec.Name == "Read"
                || self.FileTools.Contains(&Spec.Name)
                || self.SearchTools.Contains(&Spec.Name)
        }) {
            return Err(Fault::New(
                "Tool.Duplicate",
                "Worker duplicates a built-in tool",
            ));
        }
        Ok(self)
    }
    pub fn WithExecution(mut self, Config: Option<ExecutionConfig>) -> Result<Self> {
        if let Some(Config) = Config {
            if self
                .Workers
                .Describe()
                .iter()
                .any(|Spec| Spec.Name == "Exec")
            {
                return Err(Fault::New("Tool.Duplicate", "Worker duplicates Exec"));
            }
            self.Execution = Some(Arc::new(Execution::Execution::New(Config, &self.Schemas)?));
        }
        Ok(self)
    }
    pub fn WithMcp(mut self, Mcp: Arc<Mcp::Mcp>) -> Result<Self> {
        let Existing = self.Describe();
        if Mcp
            .Describe()
            .iter()
            .any(|Tool| Existing.iter().any(|Spec| Spec.Name == Tool.Name))
        {
            return Err(Fault::New(
                "Tool.Duplicate",
                "MCP binding duplicates another tool",
            ));
        }
        self.Mcp = Some(Mcp);
        Ok(self)
    }
    async fn InvokeMcp(
        &self,
        Mcp: &Mcp::Mcp,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        let Expected = match Mcp.Preview(Context, Call) {
            Ok(Value) => Value,
            Err(Error) => return Ok(FileFailure(Call, Error)),
        };
        if Expected.as_ref() != Preview {
            return Ok(FileFailure(
                Call,
                Fault::New(
                    "Tool.InvalidPreview",
                    "MCP call differs from its approved preview",
                ),
            ));
        }
        let Workspace = self.Workspace(Context)?;
        let mut Result = if Expected.is_some() {
            let _Access = tokio::select! {Lock=Workspace.Access.write()=>Lock,_=Context.Control.Cancel.cancelled()=>return Ok(FileFailure(Call,Fault::Cancelled()))};
            Mcp.Invoke(Context, Call).await?
        } else {
            let _Access = tokio::select! {Lock=Workspace.Access.read()=>Lock,_=Context.Control.Cancel.cancelled()=>return Ok(FileFailure(Call,Fault::Cancelled()))};
            Mcp.Invoke(Context, Call).await?
        };
        // Only a validated remote result has content blocks. Local rejections
        // have no remote confirmation and must not acquire an effect receipt.
        if let Some(Preview) = Expected
            && Result.Content.get("content").is_some()
        {
            Result.Receipt = Some(ArmillaryProtocol::EffectReceipt::Mcp(
                ArmillaryProtocol::McpEffectReceipt {
                    Kind: "Mcp".into(),
                    Mcp: ArmillaryProtocol::McpCallReceipt {
                        Preview,
                        ResultDigest: ArmillaryServerPorts::Digest(
                            &ArmillaryServerPorts::StableJson::ToVec(&Result.Content)
                                .expect("JSON result"),
                        ),
                        Outcome: "Confirmed".into(),
                    },
                },
            ));
        }
        Ok(Result)
    }
    /// Whether a Session in `workspace` may call the tool: an MCP server and a
    /// plugin contribution serve only the workspaces they name.
    pub fn GrantedTo(&self, Name: &str, Workspace: &str) -> bool {
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(Name)
        {
            return Mcp.GrantedTo(Name, Workspace);
        }
        self.Workers.AuthorizeFor(Name, Workspace).is_ok()
    }
    /// The workspace a Job of this Session changes, for the Job scheduler.
    pub fn JobWorkspace(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryServerPorts::WorkspaceGate>>> {
        Ok(Some(Arc::new(self.Workspace(Context)?.clone())))
    }
    /// The directory of the Session: its worktree, or its workspace.
    pub fn Workspace(&self, Context: &SessionContext) -> Result<Workspace> {
        if Context.Snapshot.Folder.is_some() {
            return Err(Folders::Unsupported());
        }
        let Base = self.Workspaces.get(&Context.WorkspaceId).ok_or_else(|| {
            Fault::New(
                "Workspace.NotAuthorized",
                "Workspace is not authorized by this Host",
            )
        })?;
        let Some(Worktree) = &Context.WorktreeId else {
            return Ok(Base.clone());
        };
        let Workspace = self
            .Worktrees
            .read()
            .map_err(|_| WorktreeMissing())?
            .get(Worktree)
            .cloned()
            .ok_or_else(WorktreeMissing)?;
        // The directory must still be the one opened for the worktree.
        use std::os::unix::fs::MetadataExt;
        let Current = std::fs::symlink_metadata(&Workspace.Path).map_err(|_| WorktreeMissing())?;
        if (Current.dev(), Current.ino()) != Workspace.Identity()? {
            return Err(WorktreeMissing());
        }
        Ok(Workspace)
    }
    /// Makes an opened worktree the directory of Sessions that name it.
    pub fn RegisterWorktree(&self, Id: &str, Workspace: Workspace) -> Result<()> {
        self.Worktrees
            .write()
            .map_err(|_| WorktreeMissing())?
            .insert(Id.into(), Workspace);
        Ok(())
    }
    /// Forgets a worktree that is being removed.
    pub fn ForgetWorktree(&self, Id: &str) -> Result<()> {
        self.Worktrees
            .write()
            .map_err(|_| WorktreeMissing())?
            .remove(Id);
        Ok(())
    }
    /// Whether an opened worktree is registered under `id`.
    pub fn HasWorktree(&self, Id: &str) -> Result<bool> {
        Ok(self
            .Worktrees
            .read()
            .map_err(|_| WorktreeMissing())?
            .contains_key(Id))
    }
}
#[async_trait]
impl ToolHost for Tools {
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Specs = vec![
            self.Spec.clone(),
            Inventory::Specification(),
            Inventory::SearchSpecification(),
        ];
        Specs.extend(self.FileTools.Describe());
        Specs.extend(self.SearchTools.Describe());
        if let Some(Execution) = &self.Execution {
            Specs.push(Execution.Describe());
        }
        Specs.extend(self.Workers.Describe());
        if let Some(Mcp) = &self.Mcp {
            Specs.extend(Mcp.Describe());
        }
        Specs
    }
    fn DescribeFor(&self, Snapshot: &ArmillaryProtocol::SessionSnapshot) -> Vec<ToolSpec> {
        match &Snapshot.Folder {
            Some(Folder) => self.DescribeFolder(Folder),
            None => self.Describe(),
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if let Some(Folder) = &Context.Snapshot.Folder {
            return self.ValidateFolder(Folder, Call);
        }
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(&Call.Name)
        {
            return Mcp.ValidateFor(Context, Call);
        }
        self.Workers
            .AuthorizeFor(&Call.Name, &Context.WorkspaceId)?;
        self.Validate(Call)
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(&Call.Name)
        {
            return Mcp.Validate(Call);
        }
        if Call.Name == "Exec"
            && let Some(Execution) = &self.Execution
        {
            return Execution.Validate(Call);
        }
        if self.SearchTools.Contains(&Call.Name) {
            return self.SearchTools.Validate(Call);
        }
        if self.FileTools.Contains(&Call.Name) {
            return self.FileTools.Validate(Call);
        }
        if Call.Name == Inventory::Name {
            return Inventory::Validate(Call);
        }
        if Call.Name == Inventory::SearchTool {
            return Inventory::ValidateSearch(Call);
        }
        if Call.Name != "Read" {
            return self.Workers.Validate(Call);
        }
        self.Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(self.Spec.clone())
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if let Some(Folder) = &Context.Snapshot.Folder {
            return self.PrepareFolder(Context, Folder, Call).await;
        }
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(&Call.Name)
        {
            self.Workspace(Context)?;
            Mcp.Prepare(Context, Call).await?;
            return Mcp.Preview(Context, Call);
        }
        if Call.Name == "Exec"
            && let Some(Execution) = &self.Execution
        {
            let Workspace = self.Workspace(Context)?.clone();
            let Execution = Execution.clone();
            let Id = Context.WorkspaceId.clone();
            let Call = Call.clone();
            let Access = tokio::select! {Lock=Workspace.Access.clone().read_owned()=>Lock,_=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled())};
            return tokio::task::spawn_blocking(move || {
                let _Lock = Access;
                Execution.Prepare(&Workspace, &Id, &Call)
            })
            .await
            .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))?
            .map(Some);
        }
        if !self.FileTools.Contains(&Call.Name) || Call.Name == "InspectFile" {
            return Ok(None);
        }
        self.Validate(Call)?;
        let Workspace = self.Workspace(Context)?.clone();
        let _Access = tokio::select! { Lock=Workspace.Access.read()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
        let Source = Workspace.clone();
        let Call = Call.clone();
        tokio::task::spawn_blocking(move || {
            if Call.Name == "ApplyPatch" {
                Source.PreparePatch(&Call)
            } else {
                Source.PrepareFile(&Call)
            }
        })
        .await
        .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))?
        .map(Some)
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn ArmillaryServerPorts::EventSink,
    ) -> Result<ToolResult> {
        if let Some(Folder) = &Context.Snapshot.Folder {
            return self.InvokeFolder(Context, Folder, Call, Preview).await;
        }
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(&Call.Name)
        {
            return self.InvokeMcp(Mcp, Context, Call, Preview).await;
        }
        if Call.Name == "Exec"
            && let Some(Execution) = &self.Execution
        {
            let Workspace = &self.Workspace(Context)?;
            let _Access = tokio::select! {Lock=Workspace.Access.write()=>Lock,_=Context.Control.Cancel.cancelled()=>return Ok(FileFailure(Call,Fault::Cancelled()))};
            let Preview = Preview.ok_or_else(|| {
                Fault::New(
                    "Tool.PreviewRequired",
                    "Exec requires an approved command preview",
                )
            })?;
            return Execution.Invoke(Workspace, Context, Call, Preview).await;
        }
        if !self.FileTools.Contains(&Call.Name) || Call.Name == "InspectFile" {
            if Preview.is_some() {
                return Err(Fault::New(
                    "Tool.InvalidPreview",
                    "This tool does not accept a preview",
                ));
            }
            return self.Invoke(Context, Call, Events).await;
        }
        self.Validate(Call)?;
        let Preview = Preview
            .ok_or_else(|| {
                Fault::New(
                    "Tool.PreviewRequired",
                    "File mutation requires a prepared change",
                )
            })?
            .clone();
        let Workspace = self.Workspace(Context)?.clone();
        let Access = tokio::select! { Lock=Workspace.Access.clone().write_owned()=>Lock, _=Context.Control.Cancel.cancelled()=>return Ok(FileFailure(Call,Fault::Cancelled())) };
        let OwnedCall = Call.clone();
        let Control = Context.Control.clone();
        if Call.Name == "ApplyPatch" {
            let Applied = tokio::task::spawn_blocking(move || {
                let _Lock = Access;
                Workspace.ApplyPatch(&OwnedCall, &Preview, &Control)
            })
            .await
            .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))?;
            return match Applied {
                Ok((Content, Receipt)) => Ok(ToolResult {
                    Skill: None,
                    CallId: Call.Id.clone(),
                    Name: Call.Name.clone(),
                    Content,
                    IsError: false,
                    Artifacts: vec![],
                    Receipt: Some(Receipt),
                }),
                Err(Files::MutationError::Known(Error)) => Ok(FileFailure(Call, Error)),
                Err(Files::MutationError::Unknown(Error)) => Err(Error),
            };
        }
        let Applied = tokio::task::spawn_blocking(move || {
            let _Lock = Access;
            Workspace.ApplyFile(&OwnedCall, &Preview, &Control)
        })
        .await
        .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))?;
        match Applied {
            Ok(Receipt) => Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Path":Receipt.Preview.FileChangeDetails().expect("File receipt").Path,"Version":Receipt.AfterVersion,"Sha256":Receipt.Preview.FileChangeDetails().expect("File receipt").AfterSha256,"Size":Receipt.Preview.FileChangeDetails().expect("File receipt").AfterSize,"Outcome":Receipt.Outcome}),
                IsError: false,
                Artifacts: vec![],
                Receipt: Some(Receipt.into()),
            }),
            Err(Files::MutationError::Known(Error)) => Ok(FileFailure(Call, Error)),
            Err(Files::MutationError::Unknown(Error)) => Err(Error),
        }
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn ArmillaryServerPorts::EventSink,
    ) -> Result<ToolResult> {
        if let Some(Folder) = &Context.Snapshot.Folder {
            return self.InvokeFolder(Context, Folder, Call, None).await;
        }
        if Call.Name == Inventory::Name {
            Inventory::Validate(Call)?;
            return Ok(Inventory::List(Context, Call));
        }
        if Call.Name == Inventory::SearchTool {
            return ArmillaryServerPorts::DeferredTools::Search(&Context.Snapshot, Call);
        }
        let Workspace = &self.Workspace(Context)?;
        let Spec = self.Validate(Call)?;
        if let Some(Mcp) = &self.Mcp
            && Mcp.Contains(&Call.Name)
        {
            return self.InvokeMcp(Mcp, Context, Call, None).await;
        }
        if self.FileTools.Contains(&Call.Name) {
            if Call.Name != "InspectFile" {
                return Err(Fault::New(
                    "Tool.PreviewRequired",
                    "File mutation requires prepared invocation",
                ));
            }
            let _Access = tokio::select! { Lock=Workspace.Access.read()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            let Source = Workspace.clone();
            let Arguments = InspectFileArguments::Decode(Call)?;
            let Content = tokio::task::spawn_blocking(move || Source.InspectFile(&Arguments.Path))
                .await
                .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))??;
            return Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content,
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
            });
        }
        if self.SearchTools.Contains(&Call.Name) {
            let Access = tokio::select! { Lock=Workspace.Access.clone().read_owned()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            let Source = Workspace.clone();
            let Owned = Call.clone();
            let Control = Context.Control.clone();
            let Content = tokio::task::spawn_blocking(move || {
                let _Lock = Access;
                Source.Search(&Owned, &Control)
            })
            .await
            .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))??;
            return Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content,
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
            });
        }
        if Call.Name == "Read" {
            let _Lock = tokio::select! { Lock=Workspace.Access.read()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            let Workspace = Workspace.clone();
            let Arguments = ReadArguments::Decode(Call)?;
            let Content = tokio::task::spawn_blocking(move || {
                Workspace.Read(&Arguments.Path, Arguments.Offset(), Arguments.Limit())
            })
            .await
            .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))??;
            return Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content,
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
            });
        }
        if Spec.SideEffect == SideEffect::None {
            let _Lock = tokio::select! { Lock=Workspace.Access.read()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            self.Workers.Invoke(Context, Workspace, Call, Events).await
        } else {
            // The workspace first, then the worker: a holder of the worker lock
            // never waits for a workspace, so one busy workspace cannot stall this
            // worker for the others.
            let _Workspace = tokio::select! { Lock=Workspace.Access.write()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            let _Worker = tokio::select! { Lock=self.WorkerEffects[&Call.Name].lock()=>Lock, _=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()) };
            self.Workers.Invoke(Context, Workspace, Call, Events).await
        }
    }
}

fn FileFailure(Call: &ToolCall, Error: Fault) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Error":Error}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}

#[cfg(test)]
mod WorkspaceGateTests {
    use super::*;
    use ArmillaryServerPorts::{WorkspaceBusy, WorkspaceGate};

    #[tokio::test]
    async fn AJobHoldLetsReadsThroughAndMakesEffectsWait() {
        let Directory = tempfile::tempdir().unwrap();
        let Workspace = Workspace::Open(Directory.path()).unwrap();
        let Hold = Workspace.TryHold(false).unwrap().unwrap();
        assert!(Workspace.Access.try_read().is_ok());
        assert!(Workspace.Access.try_write().is_err());
        // The Job's own command takes the lease after admission.
        drop(Workspace.MutationLease().unwrap());
        let Effect = tokio::spawn({
            let Access = Workspace.Access.clone();
            async move {
                let _Effect = Access.write_owned().await;
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // A waiting effect is not overtaken by a further Job.
        assert_eq!(
            Workspace.TryHold(false).unwrap().err(),
            Some(WorkspaceBusy::Run)
        );
        drop(Hold);
        Effect.await.unwrap();
        assert!(Workspace.TryHold(false).unwrap().is_ok());
    }

    #[test]
    fn ALeaseOfAnotherProcessIsReportedExceptForARecoveredJob() {
        let Directory = tempfile::tempdir().unwrap();
        let Workspace = Workspace::Open(Directory.path()).unwrap();
        // Another open file description stands for another process.
        let Other = Workspace::Open(Directory.path()).unwrap();
        let Lease = Other.MutationLease().unwrap();
        assert_eq!(
            Workspace.TryHold(false).unwrap().err(),
            Some(WorkspaceBusy::External)
        );
        assert!(Workspace.TryHold(true).unwrap().is_ok());
        drop(Lease);
        assert!(Workspace.TryHold(false).unwrap().is_ok());
    }
}
