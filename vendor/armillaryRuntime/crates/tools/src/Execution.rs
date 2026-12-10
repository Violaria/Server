//! Configured command executor. The Runtime loop knows only prepared ToolHost calls.
use super::{Workspace, fileFailure, Process::ProcessGroup};
use ArmillaryCore::{
    Fault, JobOutput, Result, SessionContext, ToolSpec, commandPreview, digest,
    Schemas::SchemaCache,
};
use ArmillaryProtocol::{
    CommandPreview, CommandReceipt, SideEffect, ToolCall, ToolPreview, ToolResult,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{io::AsyncReadExt, process::Command};

mod Sandbox;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Executable {
    pub path: PathBuf,
    pub sha256: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionConfig {
    pub driver: String,
    pub launcher: Executable,
    pub programs: BTreeMap<String, Executable>,
    pub description: String,
    pub timeoutSeconds: u64,
    pub outputLimitBytes: u64,
}
/// Arguments of Exec as its input schema declares them.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExecArguments {
    program: String,
    arguments: Vec<String>,
    cwd: Option<String>,
    timeoutSeconds: Option<u64>,
}
impl ExecArguments {
    fn decode(call: &ToolCall) -> Result<Self> {
        serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))
    }
    /// A command that names no directory runs in the workspace root.
    fn cwd(&self) -> &str {
        self.cwd.as_deref().unwrap_or(".")
    }
    /// A command that states no time budget gets the configured maximum.
    fn timeoutSeconds(&self, config: &ExecutionConfig) -> u64 {
        self.timeoutSeconds.unwrap_or(config.timeoutSeconds)
    }
}
/// Storage the sandbox may hold in its private `/tmp`; tmpfs pages are memory.
const SANDBOX_TEMPORARY_BYTES: u64 = 256 * 1024 * 1024;
/// Address space of each sandboxed process.
const SANDBOX_ADDRESS_SPACE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Processes and threads alive at once inside one sandbox.
const SANDBOX_PROCESSES: u64 = 256;
/// Sets the limits from inside the sandbox's own user namespace, where the
/// process count covers only this sandbox.
const LIMITER: &str = "/usr/bin/prlimit";
/// Time a stopped command gets to exit and close its pipes.
const SETTLEMENT: Duration = Duration::from_secs(2);
/// Gives the command `/dev/null` as standard input: the launcher consumes and
/// closes the descriptor that carries the workspace.
const SHELL: &str = "/bin/sh";

/// A helper the executor itself runs inside the sandbox. Its digest is taken
/// when the executor is built, becomes part of the executor identity and is
/// verified before every command exactly like the launcher and the programs.
fn helper(path: &str, digests: &Digests) -> Result<Executable> {
    let file = File::open(path).map_err(|_| {
        Fault::new(
            "exec.config",
            "Exec requires prlimit and a POSIX shell in the system runtime",
        )
    })?;
    let canonical = Path::new(path)
        .canonicalize()
        .map_err(|_| Fault::new("exec.missing", "Sandbox helper is unavailable"))?;
    let executable = Executable {
        path: path.into(),
        sha256: digests.of(&canonical, file)?,
    };
    verify(&executable, digests)?;
    Ok(executable)
}

type DigestKey = (u64, u64, u64, i64, i64, i64, i64);
/// Digests of verified executables, keyed by path and valid only while the
/// file's device, inode, size, modification and change times stay the same.
#[derive(Default)]
pub(crate) struct Digests(Mutex<BTreeMap<PathBuf, (DigestKey, String)>>);
impl Digests {
    fn of(&self, path: &Path, file: File) -> Result<String> {
        let unreadable = |_| Fault::new("exec.missing", "Executable cannot be read");
        let meta = file.metadata().map_err(unreadable)?;
        let key = (
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec(),
            meta.ctime(),
            meta.ctime_nsec(),
        );
        if let Some((known, sha256)) = self.0.lock().expect("digest cache").get(path)
            && *known == key
        {
            return Ok(sha256.clone());
        }
        let mut checksum = Sha256::new();
        let len = std::io::copy(&mut file.take(MAX_EXECUTABLE_BYTES + 1), &mut checksum)
            .map_err(unreadable)?;
        if len > MAX_EXECUTABLE_BYTES {
            return Err(Fault::new(
                "exec.config",
                format!(
                    "Configured executable must be an executable regular file up to {}",
                    ArmillaryCore::Limits::byteSize(MAX_EXECUTABLE_BYTES as usize)
                ),
            ));
        }
        let sha256 = format!("{:x}", checksum.finalize());
        self.0
            .lock()
            .expect("digest cache")
            .insert(path.into(), (key, sha256.clone()));
        Ok(sha256)
    }
}
const MAX_EXECUTABLE_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) struct State {
    config: ExecutionConfig,
    spec: ToolSpec,
    validator: Arc<jsonschema::Validator>,
    helpers: [Executable; 2],
    digests: Digests,
}
/// Shared so that preparation, which reads and hashes executables, can run on
/// the blocking pool.
#[derive(Clone)]
pub(crate) struct Execution(Arc<State>);
impl std::ops::Deref for Execution {
    type Target = State;
    fn deref(&self) -> &State {
        &self.0
    }
}
impl Execution {
    pub fn new(config: ExecutionConfig, schemas: &SchemaCache) -> Result<Self> {
        if config.driver != "bubblewrap"
            || config.description.trim().is_empty()
            || config.programs.is_empty()
            || config.timeoutSeconds == 0
            || config.timeoutSeconds > crate::Limits::EXEC_TIMEOUT_SECONDS
            || config.outputLimitBytes == 0
            || config.outputLimitBytes > crate::Limits::EXEC_OUTPUT_BYTES
        {
            return Err(Fault::new(
                "exec.config",
                format!(
                    "Exec requires bubblewrap, explicit programs and description, time 1..{} seconds and output 1..{} bytes",
                    crate::Limits::EXEC_TIMEOUT_SECONDS,
                    crate::Limits::EXEC_OUTPUT_BYTES
                ),
            ));
        }
        let digests = Digests::default();
        let mut standalone = false;
        for (id, executable) in &config.programs {
            if id.is_empty()
                || id.len() > 128
                || !id
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || "_-".contains(character))
            {
                return Err(Fault::new(
                    "exec.config",
                    "Program IDs must be simple identifiers",
                ));
            }
            let (canonical, _) = verifiedExecutable(executable, &digests, false)?;
            standalone |= !inSystemMount(&executable.path) || !inSystemMount(&canonical);
        }
        verify(&config.launcher, &digests)?;
        let helpers = [helper(LIMITER, &digests)?, helper(SHELL, &digests)?];
        crate::Platform::probeSandbox(&config.launcher.path, crate::Platform::SANDBOX_PROBE)?;
        let schema = json!({"type":"object","properties":{"program":{"type":"string","enum":config.programs.keys().collect::<Vec<_>>()},"arguments":{"type":"array","maxItems":128,"items":{"type":"string","maxLength":16384}},"cwd":{"type":"string","minLength":1,"maxLength":4096},"timeoutSeconds":{"type":"integer","minimum":1,"maximum":config.timeoutSeconds}},"required":["program","arguments"],"additionalProperties":false});
        let validator = schemas
            .compiled(&schema)
            .map_err(|error| Fault::new("tool.schema", error))?;
        let implementation = if standalone {
            "armillaryExecStandalone"
        } else {
            "armillaryExec"
        };
        let spec = ToolSpec {
            name: "Exec".into(),
            description: config.description.clone(),
            inputSchema: schema,
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::Reconcile,
            implementationDigest: digest(
                &ArmillaryCore::StableJson::toVec(
                    &json!({"implementation":implementation,"config":config,"helpers":helpers}),
                )
                .expect("JSON"),
            ),
            // A command always runs under an explicit approval of its preview.
            attributes: ArmillaryCore::ToolAttributePolicy::alwaysApproved(
                "command",
                "permission.execApproval",
                ArmillaryProtocol::ToolScope::Both,
            ),
        };
        Ok(Self(Arc::new(State {
            config,
            spec,
            validator,
            helpers,
            digests,
        })))
    }
    pub fn describe(&self) -> ToolSpec {
        self.spec.clone()
    }
    pub fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        self.validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        if ArmillaryCore::StableJson::toVec(&call.arguments)
            .expect("JSON")
            .len()
            > crate::Limits::EXEC_ARGUMENTS_BYTES
            || call.arguments["arguments"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|value| value.as_str().is_some_and(|text| text.contains('\0')))
            })
        {
            return Err(Fault::new(
                "exec.arguments",
                format!(
                    "Exec arguments exceed {} or contain NUL",
                    ArmillaryCore::Limits::byteSize(crate::Limits::EXEC_ARGUMENTS_BYTES)
                ),
            ));
        }
        Ok(self.describe())
    }
    pub fn prepare(
        &self,
        workspace: &Workspace,
        workspaceId: &str,
        call: &ToolCall,
    ) -> Result<ToolPreview> {
        self.validate(call)?;
        verify(&self.config.launcher, &self.digests)?;
        for helper in &self.helpers {
            verify(helper, &self.digests)?;
        }
        let arguments = ExecArguments::decode(call)?;
        let id = arguments.program.as_str();
        let program = &self.config.programs[id];
        verifiedExecutable(program, &self.digests, false)?;
        let cwd = arguments.cwd();
        let directory = workspace.openRelative(cwd, true)?;
        let meta = directory
            .metadata()
            .map_err(|error| Fault::new("exec.directory", error.to_string()))?;
        let fingerprint = digest(
            format!(
                "{}:{}:{}:{}",
                workspace.fingerprint()?,
                cwd,
                meta.dev(),
                meta.ino()
            )
            .as_bytes(),
        );
        let command = CommandPreview {
            programId: id.into(),
            program: program.path.to_string_lossy().into_owned(),
            programSha256: program.sha256.clone(),
            arguments: arguments.arguments.clone(),
            workspaceId: workspaceId.into(),
            cwd: cwd.into(),
            directoryFingerprint: fingerprint,
            executorDigest: self.spec.implementationDigest.clone(),
            isolation: self.config.driver.clone(),
            network: "disabled".into(),
            environment: BTreeMap::from([
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("LANG".into(), "C.UTF-8".into()),
            ]),
            timeoutSeconds: arguments.timeoutSeconds(&self.config),
            outputLimitBytes: self.config.outputLimitBytes,
        };
        Ok(commandPreview(command))
    }
    pub async fn invoke(
        &self,
        workspace: &Workspace,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
    ) -> Result<ToolResult> {
        self.invokeWithOutput(workspace, context, call, preview, None)
            .await
    }
    pub async fn invokeWithOutput(
        &self,
        workspace: &Workspace,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
        output: Option<Arc<dyn JobOutput>>,
    ) -> Result<ToolResult> {
        self.invokeInWorkspace(
            workspace,
            &context.workspaceId,
            &context.control.cancel,
            call,
            preview,
            output,
        )
        .await
    }

    pub(crate) async fn invokeInWorkspace(
        &self,
        workspace: &Workspace,
        workspaceId: &str,
        cancellation: &tokio_util::sync::CancellationToken,
        call: &ToolCall,
        preview: &ToolPreview,
        output: Option<Arc<dyn JobOutput>>,
    ) -> Result<ToolResult> {
        // Errors before successful spawn have a definite no-effect result.
        // Preparation reads and hashes executables, so it runs on the blocking pool.
        let prepared = {
            let (executor, workspace) = (self.clone(), workspace.clone());
            let (workspaceId, call) = (workspaceId.to_owned(), call.clone());
            tokio::task::spawn_blocking(move || {
                let lease = workspace.mutationLease()?;
                Ok((lease, executor.prepare(&workspace, &workspaceId, &call)?))
            })
            .await
            .map_err(|error| Fault::new("tool.join", error.to_string()))?
        };
        let _lease = match prepared {
            Ok((lease, current)) if &current == preview => lease,
            Ok(_) => {
                return Ok(fileFailure(
                    call,
                    Fault::new(
                        "exec.previewChanged",
                        "Execution identity differs from the approved preview",
                    ),
                ));
            }
            Err(error) => return Ok(fileFailure(call, error)),
        };
        let ToolPreview::Command(value) = preview else {
            return Ok(fileFailure(
                call,
                Fault::new("tool.invalidPreview", "Exec needs a command preview"),
            ));
        };
        let spec = &value.command;
        if cancellation.is_cancelled() {
            return Ok(fileFailure(call, Fault::cancelled()));
        }
        let mut command = match self.sandboxCommand(workspace, spec, None) {
            Ok(command) => command,
            Err(error) => return Ok(fileFailure(call, error)),
        };
        let started = Instant::now();
        let mut child = match command.spawn() {
            Ok(command) => command,
            Err(_) => {
                return Ok(fileFailure(
                    call,
                    Fault::new(
                        "exec.spawn",
                        "Could not start the configured isolated executor",
                    ),
                ));
            }
        };
        drop(command);
        let mut group = ProcessGroup::of(&child).expect("spawned child has an identifier");
        let stdout = child.stdout.take().expect("Configured pipe");
        let stderr = child.stderr.take().expect("Configured pipe");
        let bound = spec.outputLimitBytes as usize;
        let out = tokio::spawn(captureOutput(stdout, bound, output.clone(), "stdout"));
        let stderrCapture = tokio::spawn(captureOutput(stderr, bound, output, "stderr"));
        let status = tokio::select! {
            result=child.wait()=>{if result.is_ok(){group.disarm();}result.map_err(|_|Fault::new("exec.wait","Executor exit status is unavailable"))},
            _=cancellation.cancelled()=>Err(Fault::cancelled()),
            _=tokio::time::sleep(Duration::from_secs(spec.timeoutSeconds))=>Err(Fault::new("exec.timeout",format!("Command was stopped after its time budget of {} seconds; its output and workspace changes until then are kept",spec.timeoutSeconds))),
        };
        let (status, stopped) = match status {
            Ok(status) => (status, None),
            Err(error) => {
                group.terminate();
                // The wait failure is already the result; a child that has exited cannot be killed again.
                let _ = child.start_kill();
                let reaped = tokio::time::timeout(SETTLEMENT, child.wait()).await;
                let Ok(Ok(status)) = reaped else {
                    out.abort();
                    stderrCapture.abort();
                    return Err(error);
                };
                group.disarm();
                // The sandbox dies with its launcher, and its closed pipes below
                // confirm it: what the command did until then is all it will do.
                (status, (!status.success()).then_some(error))
            }
        };
        let outputs = tokio::time::timeout(SETTLEMENT, async {
            Ok::<_, Fault>((
                out.await
                    .map_err(|_| Fault::new("exec.output", "Output task failed"))??,
                stderrCapture
                    .await
                    .map_err(|_| Fault::new("exec.output", "Error output task failed"))??,
            ))
        })
        .await
        .map_err(|_| Fault::new("exec.output", "Executor pipes remained open after exit"))??;
        let receipt = CommandReceipt {
            preview: preview.clone(),
            exitCode: status.code().map(|value| value as u64),
            signal: status.signal().map(|request| request as u64),
            stdout: outputs.0.0,
            stderr: outputs.1.0,
            stdoutTruncated: outputs.0.1,
            stderrTruncated: outputs.1.1,
            durationMs: started.elapsed().as_millis().to_string(),
        };
        let mut content = json!({"exitCode":receipt.exitCode,"signal":receipt.signal,"stdout":receipt.stdout,"stderr":receipt.stderr,"stdoutTruncated":receipt.stdoutTruncated,"stderrTruncated":receipt.stderrTruncated});
        if let Some(error) = stopped {
            content["error"] = json!(error);
        }
        Ok(ToolResult {
            skill: None,
            callId: call.id.clone(),
            name: call.name.clone(),
            content,
            isError: !status.success(),
            artifacts: vec![],
            receipt: Some(receipt.into()),
        })
    }
}
pub(crate) fn verify(executable: &Executable, digests: &Digests) -> Result<()> {
    verifiedExecutable(executable, digests, true).map(|_| ())
}

fn inSystemMount(path: &Path) -> bool {
    ["/usr", "/bin", "/lib", "/lib64"]
        .iter()
        .any(|root| path.starts_with(root))
}

/// Returns the verified descriptor so private standalone binaries can be
/// mounted by that descriptor instead of resolving their pathname again.
fn verifiedExecutable(
    executable: &Executable,
    digests: &Digests,
    systemOnly: bool,
) -> Result<(PathBuf, File)> {
    if !executable.path.is_absolute()
        || executable.sha256.len() != 64
        || !executable
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(Fault::new(
            "exec.config",
            "Executable requires an absolute path and lowercase SHA-256",
        ));
    }
    let canonical = executable
        .path
        .canonicalize()
        .map_err(|_| Fault::new("exec.missing", "Configured executable is unavailable"))?;
    if systemOnly && !inSystemMount(&canonical) {
        return Err(Fault::new(
            "exec.config",
            "Executable must be inside a read-only system runtime mount",
        ));
    }
    let file = File::open(&canonical)
        .map_err(|_| Fault::new("exec.missing", "Configured executable cannot be opened"))?;
    let meta = file
        .metadata()
        .map_err(|_| Fault::new("exec.missing", "Executable metadata unavailable"))?;
    if !meta.is_file() || meta.len() > MAX_EXECUTABLE_BYTES || meta.mode() & 0o111 == 0 {
        return Err(Fault::new(
            "exec.config",
            format!(
                "Configured executable must be an executable regular file up to {}",
                ArmillaryCore::Limits::byteSize(MAX_EXECUTABLE_BYTES as usize)
            ),
        ));
    }
    if digests.of(
        &canonical,
        file.try_clone()
            .map_err(|_| Fault::new("exec.missing", "Cannot retain executable descriptor"))?,
    )? != executable.sha256
    {
        return Err(Fault::new(
            "exec.changed",
            "Configured executable checksum changed",
        ));
    }
    Ok((canonical, file))
}
#[cfg(test)]
async fn capture(
    reader: impl tokio::io::AsyncRead + Unpin,
    limit: usize,
) -> Result<(String, bool)> {
    captureOutput(reader, limit, None, "stdout").await
}
async fn captureOutput(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    limit: usize,
    output: Option<Arc<dyn JobOutput>>,
    stream: &str,
) -> Result<(String, bool)> {
    let mut kept = Vec::new();
    let mut emitted = 0;
    let mut text = String::new();
    let mut encoded = 0;
    let mut truncated = false;
    let mut reportedTruncated = false;
    let mut buffer = [0u8; 8192];
    let mut tick = tokio::time::interval(Duration::from_millis(150));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let received = tokio::select! {
            outcome=reader.read(&mut buffer)=>Some(outcome.map_err(|_|Fault::new("exec.output","Command output could not be read"))?),
            _=tick.tick(), if output.is_some()=>None,
        };
        let eof = received == Some(0);
        if let Some(count) = received {
            let take = count.min(limit.saturating_sub(kept.len()));
            kept.extend_from_slice(&buffer[..take]);
            truncated |= take < count;
        }
        if !eof && received.is_some() && kept.len() - emitted < 4096 {
            continue;
        }
        let end = if eof {
            kept.len()
        } else {
            emitted + completeUtf8Prefix(&kept[emitted..])
        };
        let decoded = String::from_utf8_lossy(&kept[emitted..end]);
        let mut chunk = String::new();
        for character in decoded.chars() {
            let size = match character {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
                '\u{00}'..='\u{1f}' => 6,
                _ => character.len_utf8(),
            };
            if encoded + size > 196_608 {
                truncated = true;
                encoded = 196_608;
                break;
            }
            encoded += size;
            chunk.push(character);
        }
        emitted = end;
        text.push_str(&chunk);
        if let Some(ref output) = output
            && (!chunk.is_empty() || (truncated && !reportedTruncated))
        {
            output.append(stream, &chunk, truncated).await?;
            reportedTruncated = truncated;
        }
        if eof {
            break;
        }
    }
    Ok((text, truncated))
}
// Invalid sequences can be replaced now; a trailing incomplete sequence waits for the next read.
fn completeUtf8Prefix(bytes: &[u8]) -> usize {
    let mut offset = 0;
    while offset < bytes.len() {
        match std::str::from_utf8(&bytes[offset..]) {
            Ok(_) => return bytes.len(),
            Err(error) => {
                offset += error.valid_up_to();
                if let Some(size) = error.error_len() {
                    offset += size;
                } else {
                    return offset;
                }
            }
        }
    }
    offset
}

#[cfg(test)]
mod Tests;
