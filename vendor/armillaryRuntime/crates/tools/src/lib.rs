//! Explicit server workspaces and effect-aware resource locks.
use ArmillaryCore::{Fault, Result, SessionContext, ToolHost, ToolSpec, Schemas::SchemaCache};
use ArmillaryProtocol::{SideEffect, ToolCall, ToolPreview, ToolResult};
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
mod NodeCommandExecution;
mod Process;
pub mod Pty;
pub use Jobs::CommandJobExecutor;
pub use NodeCommandExecution::NodeCommands;
mod Search;
pub mod Worktree;
pub use Execution::{Executable, ExecutionConfig};
pub use Worktree::{GitDirectory, WorktreeChanges, WorktreeGit};
mod Platform;
pub mod Worker;
/// System runtime directories every sandbox binds read-only, when present.
pub(crate) const SANDBOX_SYSTEM: [&str; 5] = ["/usr", "/bin", "/lib", "/lib64", "/etc/ld.so.cache"];
pub use Worker::{
    HookProgram, HookPrograms, WorkerConfig, WorkerIsolation, WorkerSandbox, Workers,
    WorkspaceAccess,
};

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn readIsBoundedAndCannotEscapePinnedWorkspace() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("text"), "abcdefgh").unwrap();
        std::fs::write(outside.path().join("secret"), "hidden").unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret"), root.path().join("escape"))
            .unwrap();
        let workspace = Workspace::open(root.path()).unwrap();
        assert_eq!(
            workspace.read("text", 2, 3).unwrap(),
            json!({"path":"text","offset":2,"text":"cde","truncated":true})
        );
        assert!(workspace.read("escape", 0, 32).is_err());
        assert!(workspace.read("../secret", 0, 32).is_err());
        assert!(workspace.read("/etc/passwd", 0, 32).is_err());
        assert_eq!(
            workspace.read(".", 0, 32).unwrap_err().code,
            "tool.notRegular"
        );
        // A permitted symlink to another file inside the same root stays usable.
        std::os::unix::fs::symlink("text", root.path().join("inside")).unwrap();
        assert!(workspace.read("inside", 0, 32).is_ok());
    }
    fn call(name: &str, arguments: Value) -> ToolCall {
        ToolCall {
            id: "call".into(),
            name: name.into(),
            arguments,
        }
    }
    #[test]
    fn readArgumentsWithoutAPathAreAFault() {
        let decoded = ReadArguments::decode(&call("Read", json!({"path":"text"}))).unwrap();
        assert_eq!(
            (decoded.offset(), decoded.limit()),
            (0, DEFAULT_READ_BYTES as usize)
        );
        for arguments in [
            json!({"offset":2}),
            json!({"path":7}),
            json!({"path":"text","limit":"8"}),
        ] {
            assert_eq!(
                ReadArguments::decode(&call("Read", arguments))
                    .err()
                    .unwrap()
                    .code,
                "tool.invalidArguments"
            );
        }
    }
    #[test]
    fn inspectFileArgumentsWithoutAPathAreAFault() {
        for arguments in [json!({}), json!({"path":null})] {
            assert_eq!(
                InspectFileArguments::decode(&call("InspectFile", arguments))
                    .err()
                    .unwrap()
                    .code,
                "tool.invalidArguments"
            );
        }
    }
}

pub(crate) struct MutationLease(File);
impl Drop for MutationLease {
    fn drop(&mut self) {
        // Drop path with no caller to tell: closing the file right after
        // releases the lock even when the explicit unlock fails.
        let _ = self.0.unlock();
    }
}

#[derive(Clone)]
pub struct Workspace {
    directory: Arc<File>,
    pub path: PathBuf,
    pub access: Arc<RwLock<()>>,
    /// The base repository's git directory that a worktree's sandboxes bind.
    pub git: Option<Arc<GitDirectory>>,
}
impl ArmillaryCore::WorkspaceGate for Workspace {
    fn key(&self) -> String {
        self.path.display().to_string()
    }
    fn tryHold(
        &self,
        recovering: bool,
    ) -> Result<std::result::Result<ArmillaryCore::WorkspaceHold, ArmillaryCore::WorkspaceBusy>>
    {
        // Shared: reads continue, effects wait for the Job. A waiting effect
        // also makes this fail, so effects are not overtaken by Jobs.
        let Ok(guard) = self.access.clone().try_read_owned() else {
            return Ok(Err(ArmillaryCore::WorkspaceBusy::Run));
        };
        if !recovering {
            // The Job's own effect takes the lease when it starts; this only
            // waits while another process has it.
            match self.mutationLease() {
                Ok(lease) => drop(lease),
                Err(error) if error.code == "file.busy" => {
                    return Ok(Err(ArmillaryCore::WorkspaceBusy::External));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Ok(Box::new(guard)))
    }
}
impl Workspace {
    pub(crate) fn mutationLease(&self) -> Result<MutationLease> {
        let file = self.openRelative(".", true)?;
        file.try_lock().map_err(|_| {
            Fault::new(
                "file.busy",
                "Another cooperating writer holds this workspace",
            )
        })?;
        Ok(MutationLease(file))
    }
    pub(crate) fn openRelative(&self, relative: &str, directory: bool) -> Result<File> {
        self.openChecked(relative, directory)?.map_err(|_| {
            Fault::new(
                "workspace.pathDenied",
                "Workspace path is unavailable or contains a symbolic link",
            )
        })
    }
    /// Opens a file like `openRelative`; a path that does not exist is `None`.
    pub(crate) fn openIfPresent(&self, relative: &str) -> Result<Option<File>> {
        match self.openChecked(relative, false)? {
            Ok(file) => Ok(Some(file)),
            Err(rustix::io::Errno::NOENT | rustix::io::Errno::NOTDIR) => Ok(None),
            Err(_) => Err(Fault::new(
                "workspace.pathDenied",
                "Workspace path is unavailable or contains a symbolic link",
            )),
        }
    }
    /// Checks that `relative` is a clean workspace path, then opens it beneath the
    /// workspace without following links.
    fn openChecked(
        &self,
        relative: &str,
        directory: bool,
    ) -> Result<std::result::Result<File, rustix::io::Errno>> {
        use std::path::Component;
        if relative != "."
            && (relative.is_empty()
                || relative
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
                || relative.chars().any(char::is_control)
                || Path::new(relative)
                    .components()
                    .any(|path| !matches!(path, Component::Normal(_))))
        {
            return Err(Fault::new(
                "workspace.pathDenied",
                "Expected a clean relative workspace path",
            ));
        }
        let opened = rustix::fs::openat2(
            self.directory.as_ref(),
            relative,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::CLOEXEC
                | rustix::fs::OFlags::NONBLOCK
                | if directory {
                    rustix::fs::OFlags::DIRECTORY
                } else {
                    rustix::fs::OFlags::empty()
                },
            rustix::fs::Mode::empty(),
            rustix::fs::ResolveFlags::BENEATH
                | rustix::fs::ResolveFlags::NO_SYMLINKS
                | rustix::fs::ResolveFlags::NO_MAGICLINKS,
        );
        Ok(opened.map(File::from))
    }
    pub fn fingerprint(&self) -> Result<String> {
        let metadata = self
            .directory
            .metadata()
            .map_err(|error| Fault::new("workspace.missing", error.to_string()))?;
        use std::os::unix::fs::MetadataExt;
        Ok(ArmillaryCore::digest(
            format!(
                "{}:{}:{}",
                self.path.display(),
                metadata.dev(),
                metadata.ino()
            )
            .as_bytes(),
        ))
    }
    pub fn open(path: &Path) -> Result<Self> {
        let path = path
            .canonicalize()
            .map_err(|error| Fault::new("workspace.missing", error.to_string()))?;
        if !path.is_dir() {
            return Err(Fault::new(
                "workspace.invalid",
                "Workspace must be a directory",
            ));
        }
        let directory = Arc::new(
            File::open(&path)
                .map_err(|error| Fault::new("workspace.missing", error.to_string()))?,
        );
        let workspace = Self {
            directory,
            path,
            access: Arc::new(RwLock::new(())),
            git: None,
        };
        // Every file tool resolves paths with openat2: a kernel or policy that
        // refuses it stops the Host here, not each call.
        if let Err(errno) = workspace.openChecked(".", true)? {
            return Err(Platform::workspaceUnopened(errno));
        }
        Ok(workspace)
    }
    /// Opens a worktree whose sandboxes also bind the base repository's git
    /// directory. The directory must still be the one recorded.
    pub fn openWorktree(path: &Path, identity: (u64, u64), git: GitDirectory) -> Result<Self> {
        let mut workspace = Self::open(path)?;
        let metadata = workspace
            .directory
            .metadata()
            .map_err(|_| worktreeMissing())?;
        use std::os::unix::fs::MetadataExt;
        if workspace.path != path || (metadata.dev(), metadata.ino()) != identity {
            return Err(worktreeMissing());
        }
        git.open()?;
        workspace.git = Some(Arc::new(git));
        Ok(workspace)
    }
    /// The device and inode of the workspace directory.
    pub fn identity(&self) -> Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let metadata = self
            .directory
            .metadata()
            .map_err(|error| Fault::new("workspace.missing", error.to_string()))?;
        Ok((metadata.dev(), metadata.ino()))
    }
    fn read(&self, relative: &str, offset: u64, limit: usize) -> Result<Value> {
        // openat2 resolves relative to the pinned directory descriptor atomically.
        // BENEATH prevents symlink/rename races escaping the authorized workspace;
        // NONBLOCK prevents named pipes from trapping a blocking worker thread.
        let file = rustix::fs::openat2(
            self.directory.as_ref(),
            relative,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NONBLOCK,
            rustix::fs::Mode::empty(),
            rustix::fs::ResolveFlags::BENEATH | rustix::fs::ResolveFlags::NO_MAGICLINKS,
        )
        .map(File::from)
        .map_err(|_| {
            Fault::new(
                "workspace.pathDenied",
                "File path is absent or outside the authorized workspace",
            )
        })?;
        if !file
            .metadata()
            .map_err(|error| Fault::new("tool.readFailed", error.to_string()))?
            .is_file()
        {
            return Err(Fault::new(
                "tool.notRegular",
                "Read accepts regular files only",
            ));
        }
        use std::io::{Seek, SeekFrom};
        let mut file = file;
        file.seek(SeekFrom::Start(offset))
            .map_err(|error| Fault::new("tool.readFailed", error.to_string()))?;
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| Fault::new("tool.readFailed", error.to_string()))?;
        let truncated = bytes.len() > limit;
        bytes.truncate(limit);
        // A page that ends inside a character ends before it.
        if let Err(error) = std::str::from_utf8(&bytes)
            && error.error_len().is_none()
            && truncated
        {
            bytes.truncate(error.valid_up_to());
        }
        let text = String::from_utf8(bytes).map_err(|_| {
            Fault::new(
                "tool.notText",
                "Read requires UTF-8 text; adjust offset to a character boundary",
            )
        })?;
        Ok(json!({"path":relative,"offset":offset,"text":text,"truncated":truncated}))
    }
}

/// Bytes a Read call returns when it states no limit.
const DEFAULT_READ_BYTES: u64 = 32_768;
/// Arguments of Read as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReadArguments {
    path: String,
    offset: Option<u64>,
    limit: Option<u64>,
}
impl ReadArguments {
    fn decode(call: &ToolCall) -> Result<Self> {
        serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))
    }
    /// A read that states no offset starts at the first byte.
    fn offset(&self) -> u64 {
        self.offset.unwrap_or(0)
    }
    /// A read that states no limit gets the default page.
    fn limit(&self) -> usize {
        self.limit.unwrap_or(DEFAULT_READ_BYTES) as usize
    }
}
/// Arguments of InspectFile as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InspectFileArguments {
    path: String,
}
impl InspectFileArguments {
    fn decode(call: &ToolCall) -> Result<Self> {
        serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))
    }
}

fn worktreeMissing() -> Fault {
    Fault::new(
        "worktree.missing",
        "The Session's worktree directory is missing or was replaced",
    )
}

pub struct Tools {
    pub workspaces: BTreeMap<String, Workspace>,
    /// Opened worktrees by worktree ID; a Session that names one uses it.
    worktrees: std::sync::RwLock<BTreeMap<String, Workspace>>,
    pub workers: Workers,
    /// Compiled schemas of the built-in tools; equal schemas compile once.
    schemas: SchemaCache,
    validator: Arc<jsonschema::Validator>,
    spec: ToolSpec,
    fileTools: Files::FileTools,
    searchTools: Search::SearchTools,
    execution: Option<Arc<Execution::Execution>>,
    /// One lock per effectful worker capability. A worker runs in its own
    /// directory, outside every workspace, so its effects are serialized per
    /// worker rather than per workspace.
    workerEffects: BTreeMap<String, Arc<tokio::sync::Mutex<()>>>,
    mcp: Option<Arc<Mcp::Mcp>>,
    folderExec: Folders::Exec,
    desk: Folders::Desk,
    computers: std::sync::OnceLock<Arc<dyn Folders::Computers>>,
}
impl Tools {
    pub fn new(
        workspaces: BTreeMap<String, Workspace>,
        workers: Workers,
        description: String,
    ) -> Result<Self> {
        let schema = json!({"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":4096},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":Limits::READ_BYTES}},"required":["path"],"additionalProperties":false});
        let schemas = SchemaCache::default();
        let validator = schemas
            .compiled(&schema)
            .map_err(|error| Fault::new("tool.schema", error))?;
        let spec = ToolSpec {
            name: "Read".into(),
            description,
            inputSchema: schema,
            sideEffect: SideEffect::None,
            outputSchema: json!({"type":"object","required":["path","offset","text","truncated"]}),
            implementationDigest: "armillaryRead".into(),
            attributes: ArmillaryCore::ToolAttributePolicy::declared(
                "file.read",
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            ),
        };
        if workers
            .describe()
            .iter()
            .any(|spec| [Inventory::NAME, Inventory::SEARCH].contains(&spec.name.as_str()))
        {
            return Err(Fault::new(
                "tool.duplicate",
                "Worker duplicates ListTools or ToolSearch",
            ));
        }
        let workerEffects = workers
            .describe()
            .into_iter()
            .filter(|spec| spec.sideEffect != SideEffect::None)
            .map(|spec| (spec.name, Arc::default()))
            .collect();
        let folderExec = Folders::Exec::new(&schemas)?;
        let desk = Folders::Desk::new(&schemas)?;
        Ok(Self {
            workspaces,
            worktrees: Default::default(),
            workers,
            workerEffects,
            schemas,
            validator,
            spec,
            fileTools: Files::FileTools::default(),
            searchTools: Search::SearchTools::default(),
            execution: None,
            mcp: None,
            folderExec,
            desk,
            computers: Default::default(),
        })
    }
    pub fn withFileTools(mut self, descriptions: BTreeMap<String, String>) -> Result<Self> {
        let (search, files) = descriptions
            .into_iter()
            .partition(|(name, _)| ["Glob", "Grep"].contains(&name.as_str()));
        self.fileTools = Files::FileTools::new(files, &self.schemas)?;
        self.searchTools = Search::SearchTools::new(search, &self.schemas)?;
        if self.workers.describe().iter().any(|spec| {
            spec.name == "Read"
                || self.fileTools.contains(&spec.name)
                || self.searchTools.contains(&spec.name)
        }) {
            return Err(Fault::new(
                "tool.duplicate",
                "Worker duplicates a built-in tool",
            ));
        }
        Ok(self)
    }
    pub fn withExecution(mut self, config: Option<ExecutionConfig>) -> Result<Self> {
        if let Some(config) = config {
            if self
                .workers
                .describe()
                .iter()
                .any(|spec| spec.name == "Exec")
            {
                return Err(Fault::new("tool.duplicate", "Worker duplicates Exec"));
            }
            self.execution = Some(Arc::new(Execution::Execution::new(config, &self.schemas)?));
        }
        Ok(self)
    }
    pub fn withMcp(mut self, mcp: Arc<Mcp::Mcp>) -> Result<Self> {
        let existing = self.describe();
        if mcp
            .describe()
            .iter()
            .any(|tool| existing.iter().any(|spec| spec.name == tool.name))
        {
            return Err(Fault::new(
                "tool.duplicate",
                "MCP binding duplicates another tool",
            ));
        }
        self.mcp = Some(mcp);
        Ok(self)
    }
    async fn invokeMcp(
        &self,
        mcp: &Mcp::Mcp,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        let expected = match mcp.preview(context, call) {
            Ok(value) => value,
            Err(error) => return Ok(fileFailure(call, error)),
        };
        if expected.as_ref() != preview {
            return Ok(fileFailure(
                call,
                Fault::new(
                    "tool.invalidPreview",
                    "MCP call differs from its approved preview",
                ),
            ));
        }
        let workspace = self.workspace(context)?;
        let mut result = if expected.is_some() {
            let _access = tokio::select! {lock=workspace.access.write()=>lock,_=context.control.cancel.cancelled()=>return Ok(fileFailure(call,Fault::cancelled()))};
            mcp.invoke(context, call).await?
        } else {
            let _access = tokio::select! {lock=workspace.access.read()=>lock,_=context.control.cancel.cancelled()=>return Ok(fileFailure(call,Fault::cancelled()))};
            mcp.invoke(context, call).await?
        };
        // Only a validated remote result has content blocks. Local rejections
        // have no remote confirmation and must not acquire an effect receipt.
        if let Some(preview) = expected
            && result.content.get("content").is_some()
        {
            result.receipt = Some(ArmillaryProtocol::EffectReceipt::Mcp(
                ArmillaryProtocol::McpEffectReceipt {
                    kind: "mcp".into(),
                    mcp: ArmillaryProtocol::McpCallReceipt {
                        preview,
                        resultDigest: ArmillaryCore::digest(
                            &ArmillaryCore::StableJson::toVec(&result.content)
                                .expect("JSON result"),
                        ),
                        outcome: "confirmed".into(),
                    },
                },
            ));
        }
        Ok(result)
    }
    /// The workspace a Job of this Session changes, for the Job scheduler.
    pub fn jobWorkspace(
        &self,
        context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryCore::WorkspaceGate>>> {
        Ok(Some(Arc::new(self.workspace(context)?.clone())))
    }
    /// The directory of the Session: its worktree, or its workspace.
    pub fn workspace(&self, context: &SessionContext) -> Result<Workspace> {
        if context.snapshot.folder.is_some() {
            return Err(Folders::unsupported());
        }
        let base = self.workspaces.get(&context.workspaceId).ok_or_else(|| {
            Fault::new(
                "workspace.notAuthorized",
                "Workspace is not authorized by this Host",
            )
        })?;
        let Some(worktree) = &context.worktreeId else {
            return Ok(base.clone());
        };
        let workspace = self
            .worktrees
            .read()
            .map_err(|_| worktreeMissing())?
            .get(worktree)
            .cloned()
            .ok_or_else(worktreeMissing)?;
        // The directory must still be the one opened for the worktree.
        use std::os::unix::fs::MetadataExt;
        let current = std::fs::symlink_metadata(&workspace.path).map_err(|_| worktreeMissing())?;
        if (current.dev(), current.ino()) != workspace.identity()? {
            return Err(worktreeMissing());
        }
        Ok(workspace)
    }
    /// Makes an opened worktree the directory of Sessions that name it.
    pub fn registerWorktree(&self, id: &str, workspace: Workspace) -> Result<()> {
        self.worktrees
            .write()
            .map_err(|_| worktreeMissing())?
            .insert(id.into(), workspace);
        Ok(())
    }
    /// Forgets a worktree that is being removed.
    pub fn forgetWorktree(&self, id: &str) -> Result<()> {
        self.worktrees
            .write()
            .map_err(|_| worktreeMissing())?
            .remove(id);
        Ok(())
    }
    /// Whether an opened worktree is registered under `id`.
    pub fn hasWorktree(&self, id: &str) -> Result<bool> {
        Ok(self
            .worktrees
            .read()
            .map_err(|_| worktreeMissing())?
            .contains_key(id))
    }
}
#[async_trait]
impl ToolHost for Tools {
    fn describe(&self) -> Vec<ToolSpec> {
        let mut specs = vec![
            self.spec.clone(),
            Inventory::specification(),
            Inventory::searchSpecification(),
        ];
        specs.extend(self.fileTools.describe());
        specs.extend(self.searchTools.describe());
        if let Some(execution) = &self.execution {
            specs.push(execution.describe());
        }
        specs.extend(self.workers.describe());
        if let Some(mcp) = &self.mcp {
            specs.extend(mcp.describe());
        }
        specs
    }
    fn describeFor(&self, snapshot: &ArmillaryProtocol::SessionSnapshot) -> Vec<ToolSpec> {
        match &snapshot.folder {
            Some(folder) => self.describeFolder(folder),
            None => self.describe(),
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if let Some(folder) = &context.snapshot.folder {
            return self.validateFolder(folder, call);
        }
        if let Some(mcp) = &self.mcp
            && mcp.contains(&call.name)
        {
            return mcp.validateFor(context, call);
        }
        self.workers
            .authorizeFor(&call.name, &context.workspaceId)?;
        self.validate(call)
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if let Some(mcp) = &self.mcp
            && mcp.contains(&call.name)
        {
            return mcp.validate(call);
        }
        if call.name == "Exec"
            && let Some(execution) = &self.execution
        {
            return execution.validate(call);
        }
        if self.searchTools.contains(&call.name) {
            return self.searchTools.validate(call);
        }
        if self.fileTools.contains(&call.name) {
            return self.fileTools.validate(call);
        }
        if call.name == Inventory::NAME {
            return Inventory::validate(call);
        }
        if call.name == Inventory::SEARCH {
            return Inventory::validateSearch(call);
        }
        if call.name != "Read" {
            return self.workers.validate(call);
        }
        self.validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(self.spec.clone())
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if let Some(folder) = &context.snapshot.folder {
            return self.prepareFolder(context, folder, call).await;
        }
        if let Some(mcp) = &self.mcp
            && mcp.contains(&call.name)
        {
            self.workspace(context)?;
            mcp.prepare(context, call).await?;
            return mcp.preview(context, call);
        }
        if call.name == "Exec"
            && let Some(execution) = &self.execution
        {
            let workspace = self.workspace(context)?.clone();
            let execution = execution.clone();
            let id = context.workspaceId.clone();
            let call = call.clone();
            let access = tokio::select! {lock=workspace.access.clone().read_owned()=>lock,_=context.control.cancel.cancelled()=>return Err(Fault::cancelled())};
            return tokio::task::spawn_blocking(move || {
                let _lock = access;
                execution.prepare(&workspace, &id, &call)
            })
            .await
            .map_err(|error| Fault::new("tool.join", error.to_string()))?
            .map(Some);
        }
        if !self.fileTools.contains(&call.name) || call.name == "InspectFile" {
            return Ok(None);
        }
        self.validate(call)?;
        let workspace = self.workspace(context)?.clone();
        let _access = tokio::select! { lock=workspace.access.read()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
        let source = workspace.clone();
        let call = call.clone();
        tokio::task::spawn_blocking(move || source.prepareFile(&call))
            .await
            .map_err(|error| Fault::new("tool.join", error.to_string()))?
            .map(Some)
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn ArmillaryCore::EventSink,
    ) -> Result<ToolResult> {
        if let Some(folder) = &context.snapshot.folder {
            return self.invokeFolder(context, folder, call, preview).await;
        }
        if let Some(mcp) = &self.mcp
            && mcp.contains(&call.name)
        {
            return self.invokeMcp(mcp, context, call, preview).await;
        }
        if call.name == "Exec"
            && let Some(execution) = &self.execution
        {
            let workspace = &self.workspace(context)?;
            let _access = tokio::select! {lock=workspace.access.write()=>lock,_=context.control.cancel.cancelled()=>return Ok(fileFailure(call,Fault::cancelled()))};
            let preview = preview.ok_or_else(|| {
                Fault::new(
                    "tool.previewRequired",
                    "Exec requires an approved command preview",
                )
            })?;
            return execution.invoke(workspace, context, call, preview).await;
        }
        if !self.fileTools.contains(&call.name) || call.name == "InspectFile" {
            if preview.is_some() {
                return Err(Fault::new(
                    "tool.invalidPreview",
                    "This tool does not accept a preview",
                ));
            }
            return self.invoke(context, call, events).await;
        }
        self.validate(call)?;
        let preview = preview
            .ok_or_else(|| {
                Fault::new(
                    "tool.previewRequired",
                    "File mutation requires a prepared change",
                )
            })?
            .clone();
        let workspace = self.workspace(context)?.clone();
        let access = tokio::select! { lock=workspace.access.clone().write_owned()=>lock, _=context.control.cancel.cancelled()=>return Ok(fileFailure(call,Fault::cancelled())) };
        let ownedCall = call.clone();
        let control = context.control.clone();
        let applied = tokio::task::spawn_blocking(move || {
            let _lock = access;
            workspace.applyFile(&ownedCall, &preview, &control)
        })
        .await
        .map_err(|error| Fault::new("tool.join", error.to_string()))?;
        match applied {
            Ok(receipt) => Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content: json!({"path":receipt.preview.FileChangeDetails().expect("File receipt").path,"version":receipt.afterVersion,"sha256":receipt.preview.FileChangeDetails().expect("File receipt").afterSha256,"size":receipt.preview.FileChangeDetails().expect("File receipt").afterSize,"outcome":receipt.outcome}),
                isError: false,
                artifacts: vec![],
                receipt: Some(receipt.into()),
            }),
            Err(Files::MutationError::Known(error)) => Ok(fileFailure(call, error)),
            Err(Files::MutationError::Unknown(error)) => Err(error),
        }
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn ArmillaryCore::EventSink,
    ) -> Result<ToolResult> {
        if let Some(folder) = &context.snapshot.folder {
            return self.invokeFolder(context, folder, call, None).await;
        }
        if call.name == Inventory::NAME {
            Inventory::validate(call)?;
            return Ok(Inventory::list(context, call));
        }
        if call.name == Inventory::SEARCH {
            return ArmillaryCore::DeferredTools::search(&context.snapshot, call);
        }
        let workspace = &self.workspace(context)?;
        let spec = self.validate(call)?;
        if let Some(mcp) = &self.mcp
            && mcp.contains(&call.name)
        {
            return self.invokeMcp(mcp, context, call, None).await;
        }
        if self.fileTools.contains(&call.name) {
            if call.name != "InspectFile" {
                return Err(Fault::new(
                    "tool.previewRequired",
                    "File mutation requires prepared invocation",
                ));
            }
            let _access = tokio::select! { lock=workspace.access.read()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            let source = workspace.clone();
            let arguments = InspectFileArguments::decode(call)?;
            let content = tokio::task::spawn_blocking(move || source.inspectFile(&arguments.path))
                .await
                .map_err(|error| Fault::new("tool.join", error.to_string()))??;
            return Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content,
                isError: false,
                artifacts: vec![],
                receipt: None,
            });
        }
        if self.searchTools.contains(&call.name) {
            let access = tokio::select! { lock=workspace.access.clone().read_owned()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            let source = workspace.clone();
            let owned = call.clone();
            let control = context.control.clone();
            let content = tokio::task::spawn_blocking(move || {
                let _lock = access;
                source.search(&owned, &control)
            })
            .await
            .map_err(|error| Fault::new("tool.join", error.to_string()))??;
            return Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content,
                isError: false,
                artifacts: vec![],
                receipt: None,
            });
        }
        if call.name == "Read" {
            let _lock = tokio::select! { lock=workspace.access.read()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            let workspace = workspace.clone();
            let arguments = ReadArguments::decode(call)?;
            let content = tokio::task::spawn_blocking(move || {
                workspace.read(&arguments.path, arguments.offset(), arguments.limit())
            })
            .await
            .map_err(|error| Fault::new("tool.join", error.to_string()))??;
            return Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content,
                isError: false,
                artifacts: vec![],
                receipt: None,
            });
        }
        if spec.sideEffect == SideEffect::None {
            let _lock = tokio::select! { lock=workspace.access.read()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            self.workers.invoke(context, workspace, call, events).await
        } else {
            // The workspace first, then the worker: a holder of the worker lock
            // never waits for a workspace, so one busy workspace cannot stall this
            // worker for the others.
            let _workspace = tokio::select! { lock=workspace.access.write()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            let _worker = tokio::select! { lock=self.workerEffects[&call.name].lock()=>lock, _=context.control.cancel.cancelled()=>return Err(Fault::cancelled()) };
            self.workers.invoke(context, workspace, call, events).await
        }
    }
}

fn fileFailure(call: &ToolCall, error: Fault) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({"error":error}),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}

#[cfg(test)]
mod WorkspaceGateTests {
    use super::*;
    use ArmillaryCore::{WorkspaceBusy, WorkspaceGate};

    #[tokio::test]
    async fn aJobHoldLetsReadsThroughAndMakesEffectsWait() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = Workspace::open(directory.path()).unwrap();
        let hold = workspace.tryHold(false).unwrap().unwrap();
        assert!(workspace.access.try_read().is_ok());
        assert!(workspace.access.try_write().is_err());
        // The Job's own command takes the lease after admission.
        drop(workspace.mutationLease().unwrap());
        let effect = tokio::spawn({
            let access = workspace.access.clone();
            async move {
                let _effect = access.write_owned().await;
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // A waiting effect is not overtaken by a further Job.
        assert_eq!(
            workspace.tryHold(false).unwrap().err(),
            Some(WorkspaceBusy::Run)
        );
        drop(hold);
        effect.await.unwrap();
        assert!(workspace.tryHold(false).unwrap().is_ok());
    }

    #[test]
    fn aLeaseOfAnotherProcessIsReportedExceptForARecoveredJob() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = Workspace::open(directory.path()).unwrap();
        // Another open file description stands for another process.
        let other = Workspace::open(directory.path()).unwrap();
        let lease = other.mutationLease().unwrap();
        assert_eq!(
            workspace.tryHold(false).unwrap().err(),
            Some(WorkspaceBusy::External)
        );
        assert!(workspace.tryHold(true).unwrap().is_ok());
        drop(lease);
        assert!(workspace.tryHold(false).unwrap().is_ok());
    }
}
