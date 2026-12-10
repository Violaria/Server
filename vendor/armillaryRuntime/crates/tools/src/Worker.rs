//! Workers supply capabilities, never the Agent loop. Each invocation is isolated.
use crate::Process::ProcessGroup;
use ArmillaryCore::{
    ArtifactPublisher, Fault, Result, SessionContext, ToolSpec, digest, Schemas::SchemaCache,
};
use ArmillaryProtocol::{CapabilityDefinition, ToolCall, ToolResult};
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
pub use Isolation::{SANDBOX_WORKSPACE, WorkerIsolation, WorkerSandbox, WorkspaceAccess};

const MAX_LINE: usize = 1_048_576;
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerConfig {
    pub id: String,
    pub program: PathBuf,
    #[serde(default)]
    pub arguments: Vec<String>,
    pub directory: PathBuf,
    pub timeoutSeconds: u64,
    pub description: String,
    pub capability: CapabilityDefinition,
    #[serde(default)]
    pub artifactMediaType: Option<String>,
    /// Paths relative to directory and their SHA-256 digests. They pin worker code.
    pub files: BTreeMap<String, String>,
    /// Required: whether the worker runs in a sandbox or as a plain process.
    pub isolation: WorkerIsolation,
}
impl WorkerConfig {
    fn sandboxed(&self) -> Isolation::Program<'_> {
        Isolation::Program {
            id: &self.id,
            program: &self.program,
            arguments: &self.arguments,
            directory: &self.directory,
            isolation: &self.isolation,
            hasSideEffect: self.capability.sideEffect != ArmillaryProtocol::SideEffect::None,
        }
    }
}
struct Entry {
    config: WorkerConfig,
    input: Arc<jsonschema::Validator>,
    output: Arc<jsonschema::Validator>,
    sandbox: Option<Isolation::Plan>,
    plugin: Option<WorkerPluginGrant>,
}
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerPluginGrant {
    pub id: String,
    pub version: String,
    pub workspaces: BTreeSet<String>,
}
#[derive(Default)]
pub struct Workers {
    entries: BTreeMap<String, Entry>,
    artifacts: Option<Arc<dyn ArtifactPublisher>>,
    launcher: Option<crate::Execution::Executable>,
    digests: crate::Execution::Digests,
}
impl Workers {
    /// Checks every worker; `sandbox` is what the Host offers sandboxed workers.
    pub fn new(configs: Vec<WorkerConfig>, sandbox: Option<WorkerSandbox>) -> Result<Self> {
        // Every schema is compiled here, once; workers that declare equal
        // schemas share the compilation and nothing compiles after construction.
        let schemas = SchemaCache::default();
        let mut entries = BTreeMap::new();
        for config in configs {
            if config.timeoutSeconds == 0
                || config.timeoutSeconds > crate::Limits::WORKER_TIMEOUT_SECONDS
                || !config.program.is_absolute()
                || !config.directory.is_absolute()
            {
                return Err(Fault::new(
                    "worker.config",
                    format!(
                        "Worker requires absolute paths and a timeout between 1 and {} seconds",
                        crate::Limits::WORKER_TIMEOUT_SECONDS
                    ),
                ));
            }
            verifyFiles(&config.directory, &config.files)?;
            let plan = Isolation::plan(&config.sandboxed(), sandbox.as_ref())?;
            let compiled = |schema| {
                schemas
                    .compiled(schema)
                    .map_err(|error| Fault::new("worker.schema", error))
            };
            let input = compiled(&config.capability.inputSchema)?;
            let output = compiled(&config.capability.outputSchema)?;
            let key = config.capability.id.clone();
            if entries
                .insert(
                    key,
                    Entry {
                        config,
                        input,
                        output,
                        sandbox: plan,
                        plugin: None,
                    },
                )
                .is_some()
            {
                return Err(Fault::new(
                    "worker.duplicate",
                    "Duplicate worker capability",
                ));
            }
        }
        let launcher = sandbox.map(|sandbox| sandbox.launcher);
        let digests = crate::Execution::Digests::default();
        if let Some(launcher) = &launcher {
            crate::Execution::verify(launcher, &digests)?;
        }
        Ok(Self {
            entries,
            artifacts: None,
            launcher,
            digests,
        })
    }
    pub fn withArtifacts(mut self, publisher: Arc<dyn ArtifactPublisher>) -> Self {
        self.artifacts = Some(publisher);
        self
    }
    pub fn withPluginGrants(mut self, grants: BTreeMap<String, WorkerPluginGrant>) -> Result<Self> {
        for (name, grant) in grants {
            let entry = self.entries.get_mut(&name).ok_or_else(|| {
                Fault::new(
                    "plugin.config",
                    "Plugin grant has no registered contribution",
                )
            })?;
            entry.plugin = Some(grant);
        }
        Ok(self)
    }
    pub fn authorizeFor(&self, name: &str, workspace: &str) -> Result<()> {
        if let Some(grant) = self
            .entries
            .get(name)
            .and_then(|entry| entry.plugin.as_ref())
            && !grant.workspaces.contains(workspace)
        {
            return Err(Fault::new(
                "permission.invalid",
                "Plugin contribution has no grant for this Workspace",
            ));
        }
        Ok(())
    }
    pub fn describe(&self) -> Vec<ToolSpec> {
        self.entries
            .values()
            .map(|entry| ToolSpec {
                name: entry.config.capability.id.clone(),
                description: entry.config.description.clone(),
                inputSchema: entry.config.capability.inputSchema.clone(),
                sideEffect: entry.config.capability.sideEffect.clone(),
                outputSchema: entry.config.capability.outputSchema.clone(),
                implementationDigest: entry.implementationDigest(),
                attributes: attributes(&entry.config),
            })
            .collect()
    }
    pub fn isReadOnlyWorkspaceObserver(&self, name: &str) -> bool {
        self.entries.get(name).is_some_and(|entry| {
            entry.config.capability.sideEffect == ArmillaryProtocol::SideEffect::None
                && entry.config.artifactMediaType.is_none()
                && matches!(
                    &entry.config.isolation,
                    WorkerIsolation::Sandbox { network:false, workspace: WorkspaceAccess::Read, devices, .. }
                        if devices.is_empty()
                )
        })
    }

    pub fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        let entry = self.entries.get(&call.name).ok_or_else(|| {
            Fault::new("tool.unknown", "Tool is not registered").param("tool", call.name.clone())
        })?;
        entry
            .input
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(ToolSpec {
            name: call.name.clone(),
            description: entry.config.description.clone(),
            inputSchema: entry.config.capability.inputSchema.clone(),
            sideEffect: entry.config.capability.sideEffect.clone(),
            outputSchema: entry.config.capability.outputSchema.clone(),
            implementationDigest: entry.implementationDigest(),
            attributes: attributes(&entry.config),
        })
    }
    /// Runs the call in a new worker process; `workspace` is the Session's
    /// directory, bound into the sandbox when the worker is granted it.
    pub async fn invoke(
        &self,
        context: &SessionContext,
        workspace: &crate::Workspace,
        call: &ToolCall,
        events: &dyn ArmillaryCore::EventSink,
    ) -> Result<ToolResult> {
        self.authorizeFor(&call.name, &context.workspaceId)?;
        self.validate(call)?;
        let entry = &self.entries[&call.name];
        verifyFiles(&entry.config.directory, &entry.config.files)?;
        let mut launch = match (&entry.sandbox, &self.launcher) {
            (Some(plan), Some(launcher)) => {
                let program = entry.config.sandboxed();
                Isolation::command(&program, plan, launcher, &self.digests, workspace)?
            }
            (Some(_), None) => {
                return Err(Fault::new(
                    "worker.config",
                    "A worker sandbox requires execution to be configured",
                ));
            }
            (None, _) => {
                let mut command = Command::new(&entry.config.program);
                command
                    .args(&entry.config.arguments)
                    .current_dir(&entry.config.directory)
                    .env_clear()
                    .env("PATH", "/usr/bin:/bin")
                    .env("LANG", "C.UTF-8");
                crate::Worktree::Sandboxed {
                    command,
                    passed: vec![],
                }
            }
        };
        let mut running = Running::start(&mut launch)?;
        let workspacePath = entry
            .sandbox
            .as_ref()
            .filter(|plan| plan.bindsWorkspace())
            .map(|_| SANDBOX_WORKSPACE);
        let result = tokio::time::timeout(
            Duration::from_secs(entry.config.timeoutSeconds),
            exchange(
                &mut running.child,
                context,
                workspacePath,
                call,
                &entry.config,
                &context.control.cancel,
                events,
            ),
        )
        .await;
        // Always reap, including malformed protocol, cancellation and timeout paths.
        running.end().await;
        let value = result
            .map_err(|_| Fault::new("worker.timeout", "Worker exceeded its time budget"))??;
        entry
            .output
            .validate(&value)
            .map_err(|error| Fault::new("worker.invalidResult", error.to_string()))?;
        let mut artifacts = Vec::new();
        if let Some(mediaType) = &entry.config.artifactMediaType {
            let publisher = self.artifacts.as_ref().ok_or_else(|| {
                Fault::new(
                    "artifact.publisherMissing",
                    "Worker requested artifact publication without a configured publisher",
                )
            })?;
            let bytes = ArmillaryCore::StableJson::toVec(&value)
                .map_err(|error| Fault::new("worker.encode", error.to_string()))?;
            artifacts.push(publisher.publish(&ArmillaryCore::sessionArtifacts(&context.sessionId),&bytes,mediaType,json!({"worker":entry.config.id,"capability":call.name,"version":entry.config.capability.version})).await?);
        }
        Ok(ToolResult {
            skill: None,
            callId: call.id.clone(),
            name: call.name.clone(),
            content: value,
            isError: false,
            artifacts,
            receipt: None,
        })
    }
}
/// A started program with everything needed to end it. Dropping it kills its
/// process group.
struct Running {
    child: Child,
    group: ProcessGroup,
    log: tokio::task::JoinHandle<()>,
}
impl Running {
    fn start(launch: &mut crate::Worktree::Sandboxed) -> Result<Self> {
        launch
            .command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        let mut child = launch
            .spawn()
            .map_err(|_| Fault::new("worker.spawn", "Could not start the configured worker"))?;
        let group = ProcessGroup::of(&child)
            .ok_or_else(|| Fault::new("worker.spawn", "Worker has no process ID"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Fault::new("worker.pipe", "Worker stderr is unavailable"))?;
        // Discard diagnostics for the whole invocation. Closing this pipe early
        // would end a worker that keeps logging with a broken-pipe failure.
        let log = tokio::spawn(async move {
            // The copy ends with the pipe; its result carries nothing the invocation uses.
            let _ = tokio::io::copy(&mut { stderr }, &mut tokio::io::sink()).await;
        });
        Ok(Self { child, group, log })
    }
    async fn end(mut self) {
        self.group.terminate();
        // The child may have exited already; the kill then has nothing to do.
        let _ = self.child.start_kill();
        // A child that outlives the grace period is left to the group kill above.
        let _ = tokio::time::timeout(Duration::from_secs(2), self.child.wait()).await;
        self.group.disarm();
        self.log.abort();
    }
}
fn invokeContext(context: &SessionContext, workspace: Option<&str>) -> Value {
    let mut value = json!({"sessionId":context.sessionId,"runId":context.runId,"workspaceId":context.workspaceId});
    if let Some(workspace) = workspace {
        value["workspace"] = json!(workspace);
    }
    value
}
fn attributes(config: &WorkerConfig) -> ArmillaryProtocol::ToolAttributes {
    let mut attributes =
        ArmillaryCore::ToolAttributePolicy::byEffect("worker", &config.capability.sideEffect);
    attributes.isolation = Some(config.isolation.kind());
    attributes
}
impl Entry {
    fn implementationDigest(&self) -> String {
        let value = match &self.plugin {
            Some(plugin) => json!({"worker": self.config, "plugin": plugin}),
            None => json!(&self.config),
        };
        digest(&ArmillaryCore::StableJson::toVec(&value).expect("Worker configuration is JSON"))
    }
}
fn verifyFiles(directory: &Path, files: &BTreeMap<String, String>) -> Result<()> {
    if files.is_empty() {
        return Err(Fault::new(
            "worker.unpinned",
            "Worker must pin at least one implementation file",
        ));
    }
    let root = directory
        .canonicalize()
        .map_err(|_| Fault::new("worker.missing", "Worker directory is missing"))?;
    for (name, hash) in files {
        let path = root
            .join(name)
            .canonicalize()
            .map_err(|_| Fault::new("worker.missing", "Worker implementation file is missing"))?;
        if !path.starts_with(&root) {
            return Err(Fault::new(
                "worker.path",
                "Pinned worker file leaves its directory",
            ));
        }
        let bytes = std::fs::read(path).map_err(|_| {
            Fault::new("worker.missing", "Worker implementation file is unreadable")
        })?;
        if &digest(&bytes) != hash {
            return Err(Fault::new(
                "worker.changed",
                "Worker implementation checksum changed",
            ));
        }
    }
    Ok(())
}
async fn exchange(
    child: &mut Child,
    context: &SessionContext,
    workspace: Option<&str>,
    call: &ToolCall,
    config: &WorkerConfig,
    cancel: &CancellationToken,
    events: &dyn ArmillaryCore::EventSink,
) -> Result<Value> {
    let mut input = child
        .stdin
        .take()
        .ok_or_else(|| Fault::new("worker.pipe", "Worker stdin is unavailable"))?;
    let output = child
        .stdout
        .take()
        .ok_or_else(|| Fault::new("worker.pipe", "Worker stdout is unavailable"))?;
    let mut output = BufReader::new(output);
    for (requestId, method, params) in [
        (
            "hello".to_string(),
            "hello",
            json!({"protocolVersion":"1.0"}),
        ),
        ("describe".to_string(), "describe", json!({})),
        (
            call.id.clone(),
            "invoke",
            json!({"capability":call.name,"input":call.arguments,"context":invokeContext(context, workspace)}),
        ),
    ] {
        let line = ArmillaryCore::StableJson::toVec(
            &json!({"protocolVersion":"1.0","id":requestId,"method":method,"params":params}),
        )
        .map_err(|error| Fault::new("worker.encode", error.to_string()))?;
        if line.len() > MAX_LINE {
            return Err(Fault::new(
                "worker.limit",
                "Worker request exceeds the line limit",
            ));
        }
        input
            .write_all(&line)
            .await
            .map_err(|_| Fault::new("worker.closed", "Worker closed its input"))?;
        input
            .write_all(b"\n")
            .await
            .map_err(|_| Fault::new("worker.closed", "Worker closed its input"))?;
        let mut eventCount = 0;
        loop {
            let line = tokio::select! {
                result=boundedLine(&mut output)=>result?,
                _=cancel.cancelled()=>{
                    let cancelLine=ArmillaryCore::StableJson::toVec(&json!({"protocolVersion":"1.0","id":"cancel","method":"cancel","params":{"id":call.id}})).map_err(|error|Fault::new("worker.encode",error.to_string()))?;
                    let _=tokio::time::timeout(Duration::from_millis(100),async { input.write_all(&cancelLine).await?;input.write_all(b"\n").await }).await;
                    return Err(Fault::cancelled());
                }
            };
            let response: Value = serde_json::from_slice(&line)
                .map_err(|_| Fault::new("worker.invalidJson", "Worker emitted malformed JSON"))?;
            ArmillaryProtocol::ValidateDocument("WorkerMessage", &response)
                .map_err(|error| Fault::new("worker.protocol", error))?;
            if response["protocolVersion"] != "1.0" || response["id"] != requestId {
                return Err(Fault::new(
                    "worker.protocol",
                    "Worker response has incompatible version or invocation ID",
                ));
            }
            if response["method"] == "event" {
                eventCount += 1;
                if eventCount > 128 || line.len() > 16384 {
                    return Err(Fault::new(
                        "worker.limit",
                        "Worker emitted too many progress events",
                    ));
                }
                events.emit("extension.worker.progress",json!({"callId":call.id,"workerId":config.id,"capability":call.name,"value":response["params"]})).await?;
                continue;
            }
            if response.get("error").is_some() {
                return Err(
                    Fault::new("worker.failure", "Worker reported an invocation error")
                        .param("worker", config.id.clone()),
                );
            }
            let result = response
                .get("result")
                .ok_or_else(|| Fault::new("worker.protocol", "Worker response has no result"))?
                .clone();
            if method == "hello" && result["protocolVersion"] != "1.0" {
                return Err(Fault::new("worker.protocol", "Worker handshake failed"));
            }
            if method == "describe" {
                let capabilities = result["capabilities"].as_array().ok_or_else(|| {
                    Fault::new("worker.protocol", "Worker description has no capabilities")
                })?;
                let expected = serde_json::to_value(&config.capability)
                    .map_err(|error| Fault::new("worker.encode", error.to_string()))?;
                if !capabilities
                    .iter()
                    .any(|capability| capability == &expected)
                {
                    return Err(Fault::new(
                        "worker.manifestMismatch",
                        "Worker capability differs from its registered schema",
                    ));
                }
            }
            if method == "invoke" {
                return Ok(result);
            }
            break;
        }
    }
    Err(Fault::new(
        "worker.protocol",
        "Worker did not return an invocation result",
    ))
}
async fn boundedLine(reader: &mut BufReader<tokio::process::ChildStdout>) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    loop {
        let buffer = reader
            .fill_buf()
            .await
            .map_err(|_| Fault::new("worker.closed", "Worker output closed"))?;
        if buffer.is_empty() {
            return Err(Fault::new(
                "worker.truncated",
                "Worker exited before a complete response",
            ));
        }
        let end = buffer
            .iter()
            .position(|buffer| *buffer == b'\n')
            .map(|index| index + 1)
            // Without a newline the whole buffer belongs to the current line.
            .unwrap_or(buffer.len());
        if line.len() + end > MAX_LINE {
            return Err(Fault::new(
                "worker.limit",
                "Worker response exceeds the line limit",
            ));
        }
        let complete = buffer[end - 1] == b'\n';
        line.extend_from_slice(&buffer[..end]);
        reader.consume(end);
        if complete {
            return Ok(line);
        }
    }
}
