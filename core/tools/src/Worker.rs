//! Workers supply capabilities, never the Agent loop. Each invocation is isolated.
use crate::Process::ProcessGroup;
use ArmillaryProtocol::{CapabilityDefinition, ToolCall, ToolResult};
use ArmillaryServerPorts::{
    ArtifactPublisher, Digest, Fault, Result, Schemas::SchemaCache, SessionContext, ToolSpec,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
};
use tokio_util::sync::CancellationToken;

mod Hooks;
mod Isolation;
pub use Hooks::{HookProgram, HookPrograms};
pub use Isolation::{SandboxWorkspace, WorkerIsolation, WorkerSandbox, WorkspaceAccess};

const MaxLine: usize = 1_048_576;
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    pub Id: String,
    pub Program: PathBuf,
    #[serde(default)]
    pub Arguments: Vec<String>,
    pub Directory: PathBuf,
    pub TimeoutSeconds: u64,
    pub Description: String,
    pub Capability: CapabilityDefinition,
    #[serde(default)]
    pub ArtifactMediaType: Option<String>,
    /// Paths relative to directory and their SHA-256 digests. They pin worker code.
    pub Files: BTreeMap<String, String>,
    /// Required: whether the worker runs in a sandbox or as a plain process.
    pub Isolation: WorkerIsolation,
}
impl WorkerConfig {
    fn Sandboxed(&self) -> Isolation::Program<'_> {
        Isolation::Program {
            Id: &self.Id,
            Program: &self.Program,
            Arguments: &self.Arguments,
            Directory: &self.Directory,
            Isolation: &self.Isolation,
            HasSideEffect: self.Capability.SideEffect != ArmillaryProtocol::SideEffect::None,
        }
    }
}
struct Entry {
    Config: WorkerConfig,
    Input: Arc<jsonschema::Validator>,
    Output: Arc<jsonschema::Validator>,
    Sandbox: Option<Isolation::Plan>,
    Plugin: Option<WorkerPluginGrant>,
}
#[derive(Clone, Debug, Serialize)]
pub struct WorkerPluginGrant {
    pub Id: String,
    pub Version: String,
    pub Workspaces: BTreeSet<String>,
}
#[derive(Default)]
pub struct Workers {
    Entries: BTreeMap<String, Entry>,
    Artifacts: Option<Arc<dyn ArtifactPublisher>>,
    Launcher: Option<crate::Execution::Executable>,
    Digests: crate::Execution::Digests,
}
impl Workers {
    /// Checks every worker; `sandbox` is what the Host offers sandboxed workers.
    pub fn New(Configs: Vec<WorkerConfig>, Sandbox: Option<WorkerSandbox>) -> Result<Self> {
        // Every schema is compiled here, once; workers that declare equal
        // schemas share the compilation and nothing compiles after construction.
        let Schemas = SchemaCache::default();
        let mut Entries = BTreeMap::new();
        for Config in Configs {
            if Config.TimeoutSeconds == 0
                || Config.TimeoutSeconds > crate::Limits::WorkerTimeoutSeconds
                || !Config.Program.is_absolute()
                || !Config.Directory.is_absolute()
            {
                return Err(Fault::New(
                    "Worker.Config",
                    format!(
                        "Worker requires absolute paths and a timeout between 1 and {} seconds",
                        crate::Limits::WorkerTimeoutSeconds
                    ),
                ));
            }
            VerifyFiles(&Config.Directory, &Config.Files)?;
            let Plan = Isolation::Plan(&Config.Sandboxed(), Sandbox.as_ref())?;
            let Compiled = |Schema| {
                Schemas
                    .Compiled(Schema)
                    .map_err(|Error| Fault::New("Worker.Schema", Error))
            };
            let Input = Compiled(&Config.Capability.InputSchema)?;
            let Output = Compiled(&Config.Capability.OutputSchema)?;
            let Key = Config.Capability.Id.clone();
            if Entries
                .insert(
                    Key,
                    Entry {
                        Config,
                        Input,
                        Output,
                        Sandbox: Plan,
                        Plugin: None,
                    },
                )
                .is_some()
            {
                return Err(Fault::New(
                    "Worker.Duplicate",
                    "Duplicate worker capability",
                ));
            }
        }
        let Launcher = Sandbox.map(|Sandbox| Sandbox.Launcher);
        let Digests = crate::Execution::Digests::default();
        if let Some(Launcher) = &Launcher {
            crate::Execution::Verify(Launcher, &Digests)?;
        }
        Ok(Self {
            Entries,
            Artifacts: None,
            Launcher,
            Digests,
        })
    }
    pub fn WithArtifacts(mut self, Publisher: Arc<dyn ArtifactPublisher>) -> Self {
        self.Artifacts = Some(Publisher);
        self
    }
    pub fn WithPluginGrants(mut self, Grants: BTreeMap<String, WorkerPluginGrant>) -> Result<Self> {
        for (Name, Grant) in Grants {
            let Entry = self.Entries.get_mut(&Name).ok_or_else(|| {
                Fault::New(
                    "Plugin.Config",
                    "Plugin grant has no registered contribution",
                )
            })?;
            Entry.Plugin = Some(Grant);
        }
        Ok(self)
    }
    pub fn AuthorizeFor(&self, Name: &str, Workspace: &str) -> Result<()> {
        if let Some(Grant) = self
            .Entries
            .get(Name)
            .and_then(|Entry| Entry.Plugin.as_ref())
            && !Grant.Workspaces.contains(Workspace)
        {
            return Err(Fault::New(
                "Permission.Invalid",
                "Plugin contribution has no grant for this Workspace",
            ));
        }
        Ok(())
    }
    pub fn Describe(&self) -> Vec<ToolSpec> {
        self.Entries
            .values()
            .map(|Entry| ToolSpec {
                Freeform: None,
                Name: Entry.Config.Capability.Id.clone(),
                Description: Entry.Config.Description.clone(),
                InputSchema: Entry.Config.Capability.InputSchema.clone(),
                SideEffect: Entry.Config.Capability.SideEffect.clone(),
                OutputSchema: Entry.Config.Capability.OutputSchema.clone(),
                ImplementationDigest: Entry.ImplementationDigest(),
                Attributes: Attributes(&Entry.Config),
            })
            .collect()
    }
    pub fn IsReadOnlyWorkspaceObserver(&self, Name: &str) -> bool {
        self.Entries.get(Name).is_some_and(|Entry| {
            Entry.Config.Capability.SideEffect == ArmillaryProtocol::SideEffect::None
                && Entry.Config.ArtifactMediaType.is_none()
                && matches!(
                    &Entry.Config.Isolation,
                    WorkerIsolation::Sandbox { Network:false, Workspace: WorkspaceAccess::Read, Devices, .. }
                        if Devices.is_empty()
                )
        })
    }

    pub fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let Entry = self.Entries.get(&Call.Name).ok_or_else(|| {
            Fault::New("Tool.Unknown", "Tool is not registered").Param("Tool", Call.Name.clone())
        })?;
        Entry
            .Input
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(ToolSpec {
            Freeform: None,
            Name: Call.Name.clone(),
            Description: Entry.Config.Description.clone(),
            InputSchema: Entry.Config.Capability.InputSchema.clone(),
            SideEffect: Entry.Config.Capability.SideEffect.clone(),
            OutputSchema: Entry.Config.Capability.OutputSchema.clone(),
            ImplementationDigest: Entry.ImplementationDigest(),
            Attributes: Attributes(&Entry.Config),
        })
    }
    /// Runs the call in a new worker process; `workspace` is the Session's
    /// directory, bound into the sandbox when the worker is granted it.
    pub async fn Invoke(
        &self,
        Context: &SessionContext,
        Workspace: &crate::Workspace,
        Call: &ToolCall,
        Events: &dyn ArmillaryServerPorts::EventSink,
    ) -> Result<ToolResult> {
        self.AuthorizeFor(&Call.Name, &Context.WorkspaceId)?;
        self.Validate(Call)?;
        let Entry = &self.Entries[&Call.Name];
        VerifyFiles(&Entry.Config.Directory, &Entry.Config.Files)?;
        let mut Launch = match (&Entry.Sandbox, &self.Launcher) {
            (Some(Plan), Some(Launcher)) => {
                let Program = Entry.Config.Sandboxed();
                Isolation::Command(&Program, Plan, Launcher, &self.Digests, Some(Workspace))?
            }
            (Some(_), None) => {
                return Err(Fault::New(
                    "Worker.Config",
                    "A worker sandbox requires execution to be configured",
                ));
            }
            (None, _) => {
                let mut Command = Command::new(&Entry.Config.Program);
                Command
                    .args(&Entry.Config.Arguments)
                    .current_dir(&Entry.Config.Directory)
                    .env_clear()
                    .env("PATH", "/usr/bin:/bin")
                    .env("LANG", "C.UTF-8");
                crate::Worktree::Sandboxed {
                    Command,
                    Passed: vec![],
                }
            }
        };
        let mut Running = Running::Start(&mut Launch)?;
        let WorkspacePath = Entry
            .Sandbox
            .as_ref()
            .filter(|Plan| Plan.BindsWorkspace())
            .map(|_| SandboxWorkspace);
        let Result = tokio::time::timeout(
            Duration::from_secs(Entry.Config.TimeoutSeconds),
            Exchange(
                &mut Running.Child,
                Context,
                WorkspacePath,
                Call,
                &Entry.Config,
                &Context.Control.Cancel,
                Events,
            ),
        )
        .await;
        // Always reap, including malformed protocol, cancellation and timeout paths.
        Running.End().await;
        let Value = Result
            .map_err(|_| Fault::New("Worker.Timeout", "Worker exceeded its time budget"))??;
        Entry
            .Output
            .validate(&Value)
            .map_err(|Error| Fault::New("Worker.InvalidResult", Error.to_string()))?;
        let mut Artifacts = Vec::new();
        if let Some(MediaType) = &Entry.Config.ArtifactMediaType {
            let Publisher = self.Artifacts.as_ref().ok_or_else(|| {
                Fault::New(
                    "Artifact.PublisherMissing",
                    "Worker requested artifact publication without a configured publisher",
                )
            })?;
            let Bytes = ArmillaryServerPorts::StableJson::ToVec(&Value)
                .map_err(|Error| Fault::New("Worker.Encode", Error.to_string()))?;
            Artifacts.push(Publisher.Publish(&ArmillaryServerPorts::SessionArtifacts(&Context.SessionId),&Bytes,MediaType,json!({"Worker":Entry.Config.Id,"Capability":Call.Name,"Version":Entry.Config.Capability.Version})).await?);
        }
        Ok(ToolResult {
            Skill: None,
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content: Value,
            IsError: false,
            Artifacts,
            Receipt: None,
        })
    }
}
/// A started program with everything needed to end it. Dropping it kills its
/// process group.
struct Running {
    Child: Child,
    Group: ProcessGroup,
    Log: tokio::task::JoinHandle<()>,
}
impl Running {
    fn Start(Launch: &mut crate::Worktree::Sandboxed) -> Result<Self> {
        Launch
            .Command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        let mut Child = Launch
            .Spawn()
            .map_err(|_| Fault::New("Worker.Spawn", "Could not start the configured worker"))?;
        let Group = ProcessGroup::Of(&Child)
            .ok_or_else(|| Fault::New("Worker.Spawn", "Worker has no process ID"))?;
        let Stderr = Child
            .stderr
            .take()
            .ok_or_else(|| Fault::New("Worker.Pipe", "Worker stderr is unavailable"))?;
        // Discard diagnostics for the whole invocation. Closing this pipe early
        // would end a worker that keeps logging with a broken-pipe failure.
        let Log = tokio::spawn(async move {
            // The copy ends with the pipe; its result carries nothing the invocation uses.
            if tokio::io::copy(&mut { Stderr }, &mut tokio::io::sink())
                .await
                .is_err()
            {
                eprintln!("Worker cleanup failed");
            }
        });
        Ok(Self { Child, Group, Log })
    }
    async fn End(mut self) {
        self.Group.Terminate();
        // The child may have exited already; the kill then has nothing to do.
        let _ = self.Child.start_kill();
        // A child that outlives the grace period is left to the group kill above.
        if tokio::time::timeout(Duration::from_secs(2), self.Child.wait())
            .await
            .is_err()
        {
            eprintln!(
                "Timed operation exceeded its settlement period at {}:{}",
                file!(),
                line!()
            );
        }
        self.Group.Disarm();
        self.Log.abort();
    }
}
fn InvokeContext(Context: &SessionContext, Workspace: Option<&str>) -> Value {
    let mut Value = json!({"SessionId":Context.SessionId,"RunId":Context.RunId,"WorkspaceId":Context.WorkspaceId});
    if let Some(Workspace) = Workspace {
        Value["Workspace"] = json!(Workspace);
    }
    Value
}
fn Attributes(Config: &WorkerConfig) -> ArmillaryProtocol::ToolAttributes {
    let mut Attributes = ArmillaryServerPorts::ToolAttributePolicy::ByEffect(
        "Worker",
        &Config.Capability.SideEffect,
    );
    Attributes.Isolation = Some(Config.Isolation.Kind());
    Attributes
}
impl Entry {
    fn ImplementationDigest(&self) -> String {
        let Value = match &self.Plugin {
            Some(Plugin) => json!({"Worker": self.Config, "Plugin": Plugin}),
            None => json!(&self.Config),
        };
        Digest(
            &ArmillaryServerPorts::StableJson::ToVec(&Value).expect("Worker configuration is JSON"),
        )
    }
}
fn VerifyFiles(Directory: &Path, Files: &BTreeMap<String, String>) -> Result<()> {
    if Files.is_empty() {
        return Err(Fault::New(
            "Worker.Unpinned",
            "Worker must pin at least one implementation file",
        ));
    }
    let Root = Directory
        .canonicalize()
        .map_err(|_| Fault::New("Worker.Missing", "Worker directory is missing"))?;
    for (Name, Hash) in Files {
        let Path = Root
            .join(Name)
            .canonicalize()
            .map_err(|_| Fault::New("Worker.Missing", "Worker implementation file is missing"))?;
        if !Path.starts_with(&Root) {
            return Err(Fault::New(
                "Worker.Path",
                "Pinned worker file leaves its directory",
            ));
        }
        let Bytes = std::fs::read(Path).map_err(|_| {
            Fault::New("Worker.Missing", "Worker implementation file is unreadable")
        })?;
        if &Digest(&Bytes) != Hash {
            return Err(Fault::New(
                "Worker.Changed",
                "Worker implementation checksum changed",
            ));
        }
    }
    Ok(())
}
async fn Exchange(
    Child: &mut Child,
    Context: &SessionContext,
    Workspace: Option<&str>,
    Call: &ToolCall,
    Config: &WorkerConfig,
    Cancel: &CancellationToken,
    Events: &dyn ArmillaryServerPorts::EventSink,
) -> Result<Value> {
    let mut Input = Child
        .stdin
        .take()
        .ok_or_else(|| Fault::New("Worker.Pipe", "Worker stdin is unavailable"))?;
    let Output = Child
        .stdout
        .take()
        .ok_or_else(|| Fault::New("Worker.Pipe", "Worker stdout is unavailable"))?;
    let mut Output = BufReader::new(Output);
    for (RequestId, Method, Params) in [
        (
            "Hello".to_string(),
            "Hello",
            json!({"ProtocolVersion":"1.0"}),
        ),
        ("Describe".to_string(), "Describe", json!({})),
        (
            Call.Id.clone(),
            "Invoke",
            json!({"Capability":Call.Name,"Input":Call.Arguments,"Context":InvokeContext(Context, Workspace)}),
        ),
    ] {
        let Line = ArmillaryServerPorts::StableJson::ToVec(
            &json!({"ProtocolVersion":"1.0","Id":RequestId,"Method":Method,"Params":Params}),
        )
        .map_err(|Error| Fault::New("Worker.Encode", Error.to_string()))?;
        if Line.len() > MaxLine {
            return Err(Fault::New(
                "Worker.Limit",
                "Worker request exceeds the line limit",
            ));
        }
        Input
            .write_all(&Line)
            .await
            .map_err(|_| Fault::New("Worker.Closed", "Worker closed its input"))?;
        Input
            .write_all(b"\n")
            .await
            .map_err(|_| Fault::New("Worker.Closed", "Worker closed its input"))?;
        let mut EventCount = 0;
        loop {
            let Line = tokio::select! {
                Result=BoundedLine(&mut Output)=>Result?,
                _=Cancel.cancelled()=>{
                    let CancelLine=ArmillaryServerPorts::StableJson::ToVec(&json!({"ProtocolVersion":"1.0","Id":"Cancel","Method":"Cancel","Params":{"Id":Call.Id}})).map_err(|Error|Fault::New("Worker.Encode",Error.to_string()))?;
                    let _=tokio::time::timeout(Duration::from_millis(100),async { Input.write_all(&CancelLine).await?;Input.write_all(b"\n").await }).await;
                    return Err(Fault::Cancelled());
                }
            };
            let Response: Value = serde_json::from_slice(&Line)
                .map_err(|_| Fault::New("Worker.InvalidJson", "Worker emitted malformed JSON"))?;
            ArmillaryProtocol::ValidateDocument("WorkerMessage", &Response)
                .map_err(|Error| Fault::New("Worker.Protocol", Error))?;
            if Response["ProtocolVersion"] != "1.0" || Response["Id"] != RequestId {
                return Err(Fault::New(
                    "Worker.Protocol",
                    "Worker response has incompatible version or invocation ID",
                ));
            }
            if Response["Method"] == "Event" {
                EventCount += 1;
                if EventCount > 128 || Line.len() > 16384 {
                    return Err(Fault::New(
                        "Worker.Limit",
                        "Worker emitted too many progress events",
                    ));
                }
                Events.Emit("Extension.Worker.Progress",json!({"CallId":Call.Id,"WorkerId":Config.Id,"Capability":Call.Name,"Value":Response["Params"]})).await?;
                continue;
            }
            if Response.get("Error").is_some() {
                return Err(
                    Fault::New("Worker.Failure", "Worker reported an invocation error")
                        .Param("Worker", Config.Id.clone()),
                );
            }
            let Result = Response
                .get("Result")
                .ok_or_else(|| Fault::New("Worker.Protocol", "Worker response has no result"))?
                .clone();
            if Method == "Hello" && Result["ProtocolVersion"] != "1.0" {
                return Err(Fault::New("Worker.Protocol", "Worker handshake failed"));
            }
            if Method == "Describe" {
                let Capabilities = Result["Capabilities"].as_array().ok_or_else(|| {
                    Fault::New("Worker.Protocol", "Worker description has no capabilities")
                })?;
                let Expected = serde_json::to_value(&Config.Capability)
                    .map_err(|Error| Fault::New("Worker.Encode", Error.to_string()))?;
                if !Capabilities
                    .iter()
                    .any(|Capability| Capability == &Expected)
                {
                    return Err(Fault::New(
                        "Worker.ManifestMismatch",
                        "Worker capability differs from its registered schema",
                    ));
                }
            }
            if Method == "Invoke" {
                return Ok(Result);
            }
            break;
        }
    }
    Err(Fault::New(
        "Worker.Protocol",
        "Worker did not return an invocation result",
    ))
}
async fn BoundedLine(Reader: &mut BufReader<tokio::process::ChildStdout>) -> Result<Vec<u8>> {
    let mut Line = Vec::new();
    loop {
        let Buffer = Reader
            .fill_buf()
            .await
            .map_err(|_| Fault::New("Worker.Closed", "Worker output closed"))?;
        if Buffer.is_empty() {
            return Err(Fault::New(
                "Worker.Truncated",
                "Worker exited before a complete response",
            ));
        }
        let End = // Without a newline the whole buffer belongs to the current line.
Buffer
            .iter()
            .position(|Buffer| *Buffer == b'\n').map_or(Buffer.len(), |Index| Index + 1);
        if Line.len() + End > MaxLine {
            return Err(Fault::New(
                "Worker.Limit",
                "Worker response exceeds the line limit",
            ));
        }
        let Complete = Buffer[End - 1] == b'\n';
        Line.extend_from_slice(&Buffer[..End]);
        Reader.consume(End);
        if Complete {
            return Ok(Line);
        }
    }
}
