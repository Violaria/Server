//! Configured command executor. The Runtime loop knows only prepared ToolHost calls.
use super::{FileFailure, Process::ProcessGroup, Workspace};
use ArmillaryProtocol::{
    CommandPreview, CommandReceipt, SideEffect, ToolCall, ToolPreview, ToolResult,
};
use ArmillaryServerPorts::{
    CommandPreview, Digest, Fault, JobOutput, Result, Schemas::SchemaCache, SessionContext,
    ToolSpec,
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
#[serde(deny_unknown_fields)]
pub struct Executable {
    pub Path: PathBuf,
    pub Sha256: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    pub Driver: String,
    pub Launcher: Executable,
    pub Programs: BTreeMap<String, Executable>,
    pub Description: String,
    pub TimeoutSeconds: u64,
    pub OutputLimitBytes: u64,
}
/// Arguments of Exec as its input schema declares them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecArguments {
    Program: String,
    Arguments: Vec<String>,
    Cwd: Option<String>,
    TimeoutSeconds: Option<u64>,
}
impl ExecArguments {
    fn Decode(Call: &ToolCall) -> Result<Self> {
        serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
    }
    /// A command that names no directory runs in the workspace root.
    fn Cwd(&self) -> &str {
        self.Cwd.as_ref().map_or(".", String::as_str)
    }
    /// A command that states no time budget gets the configured maximum.
    fn TimeoutSeconds(&self, Config: &ExecutionConfig) -> u64 {
        match self.TimeoutSeconds {
            Some(Explicit) => Explicit,
            // A per-command timeout overrides the workspace policy.
            None => Config.TimeoutSeconds,
        }
    }
}
/// Storage the sandbox may hold in its private `/tmp`; tmpfs pages are memory.
const SandboxTemporaryBytes: u64 = 256 * 1024 * 1024;
/// Address space of each sandboxed process.
const SandboxAddressSpaceBytes: u64 = 4 * 1024 * 1024 * 1024;
/// Processes and threads alive at once inside one sandbox.
const SandboxProcesses: u64 = 256;
/// Sets the limits from inside the sandbox's own user namespace, where the
/// process count covers only this sandbox.
const Limiter: &str = "/usr/bin/prlimit";
/// Time a stopped command gets to exit and close its pipes.
const Settlement: Duration = Duration::from_secs(2);
/// Gives the command `/dev/null` as standard input: the launcher consumes and
/// closes the descriptor that carries the workspace.
const Shell: &str = "/bin/sh";

/// A helper the executor itself runs inside the sandbox. Its digest is taken
/// when the executor is built, becomes part of the executor identity and is
/// verified before every command exactly like the launcher and the programs.
fn Helper(Path: &str, Checksums: &Digests) -> Result<Executable> {
    let File = File::open(Path).map_err(|_| {
        Fault::New(
            "Exec.Config",
            "Exec requires prlimit and a POSIX shell in the system runtime",
        )
    })?;
    let Canonical = Path::new(Path)
        .canonicalize()
        .map_err(|_| Fault::New("Exec.Missing", "Sandbox helper is unavailable"))?;
    let Executable = Executable {
        Path: Path.into(),
        Sha256: Checksums.Of(&Canonical, File)?,
    };
    Verify(&Executable, Checksums)?;
    Ok(Executable)
}

type DigestKey = (u64, u64, u64, i64, i64, i64, i64);
/// Digests of verified executables, keyed by path and valid only while the
/// file's device, inode, size, modification and change times stay the same.
#[derive(Default)]
pub(crate) struct Digests(Mutex<BTreeMap<PathBuf, (DigestKey, String)>>);
impl Digests {
    fn Of(&self, Path: &Path, File: File) -> Result<String> {
        let Unreadable = |_| Fault::New("Exec.Missing", "Executable cannot be read");
        let Meta = File.metadata().map_err(Unreadable)?;
        let Key = (
            Meta.dev(),
            Meta.ino(),
            Meta.len(),
            Meta.mtime(),
            Meta.mtime_nsec(),
            Meta.ctime(),
            Meta.ctime_nsec(),
        );
        if let Some((Known, Sha256)) = self.0.lock().expect("digest cache").get(Path)
            && *Known == Key
        {
            return Ok(Sha256.clone());
        }
        let mut Checksum = Sha256::new();
        let Len = std::io::copy(&mut File.take(MaxExecutableBytes + 1), &mut Checksum)
            .map_err(Unreadable)?;
        if Len > MaxExecutableBytes {
            return Err(Fault::New(
                "Exec.Config",
                format!(
                    "Configured executable must be an executable regular file up to {}",
                    ArmillaryServerPorts::Limits::ByteSize(MaxExecutableBytes as usize)
                ),
            ));
        }
        let Sha256 = format!("{:x}", Checksum.finalize());
        self.0
            .lock()
            .expect("digest cache")
            .insert(Path.into(), (Key, Sha256.clone()));
        Ok(Sha256)
    }
}
const MaxExecutableBytes: u64 = 512 * 1024 * 1024;

pub(crate) struct State {
    Config: ExecutionConfig,
    Spec: ToolSpec,
    Validator: Arc<jsonschema::Validator>,
    Helpers: [Executable; 2],
    Digests: Digests,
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
    pub fn New(Config: ExecutionConfig, Schemas: &SchemaCache) -> Result<Self> {
        if Config.Driver != "Bubblewrap"
            || Config.Description.trim().is_empty()
            || Config.Programs.is_empty()
            || Config.TimeoutSeconds == 0
            || Config.TimeoutSeconds > crate::Limits::ExecTimeoutSeconds
            || Config.OutputLimitBytes == 0
            || Config.OutputLimitBytes > crate::Limits::ExecOutputBytes
        {
            return Err(Fault::New(
                "Exec.Config",
                format!(
                    "Exec requires bubblewrap, explicit programs and description, time 1..{} seconds and output 1..{} bytes",
                    crate::Limits::ExecTimeoutSeconds,
                    crate::Limits::ExecOutputBytes
                ),
            ));
        }
        let Checksums = Digests::default();
        let mut Standalone = false;
        for (Id, Executable) in &Config.Programs {
            if Id.is_empty()
                || Id.len() > 128
                || !Id
                    .chars()
                    .all(|Character| Character.is_ascii_alphanumeric() || "_-".contains(Character))
            {
                return Err(Fault::New(
                    "Exec.Config",
                    "Program IDs must be simple identifiers",
                ));
            }
            let (Canonical, _) = VerifiedExecutable(Executable, &Checksums, false)?;
            Standalone |= !InSystemMount(&Executable.Path) || !InSystemMount(&Canonical);
        }
        Verify(&Config.Launcher, &Checksums)?;
        let Helpers = [Helper(Limiter, &Checksums)?, Helper(Shell, &Checksums)?];
        crate::Platform::ProbeSandbox(&Config.Launcher.Path, crate::Platform::SandboxProbe)?;
        let Schema = json!({"type":"object","properties":{"Program":{"type":"string","enum":Config.Programs.keys().collect::<Vec<_>>()},"Arguments":{"type":"array","maxItems":128,"items":{"type":"string","maxLength":16384}},"Cwd":{"type":"string","minLength":1,"maxLength":4096},"TimeoutSeconds":{"type":"integer","minimum":1,"maximum":Config.TimeoutSeconds}},"required":["Program","Arguments"],"additionalProperties":false});
        let Validator = Schemas
            .Compiled(&Schema)
            .map_err(|Error| Fault::New("Tool.Schema", Error))?;
        let Implementation = if Standalone {
            "armillaryExecStandalone"
        } else {
            "armillaryExec"
        };
        let Spec = ToolSpec {
            Freeform: None,
            Name: "Exec".into(),
            Description: Config.Description.clone(),
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::Reconcile,
            ImplementationDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(
                    &json!({"Implementation":Implementation,"Config":Config,"Helpers":Helpers}),
                )
                .expect("JSON"),
            ),
            // A command always runs under an explicit approval of its preview.
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
                "Command",
                "Permission.ExecApproval",
                ArmillaryProtocol::ToolScope::Both,
            ),
        };
        Ok(Self(Arc::new(State {
            Config,
            Spec,
            Validator,
            Helpers,
            Digests: Checksums,
        })))
    }
    pub fn Describe(&self) -> ToolSpec {
        self.Spec.clone()
    }
    pub fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        self.Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        if ArmillaryServerPorts::StableJson::ToVec(&Call.Arguments)
            .expect("JSON")
            .len()
            > crate::Limits::ExecArgumentsBytes
            || Call.Arguments["Arguments"].as_array().is_some_and(|Items| {
                Items
                    .iter()
                    .any(|Value| Value.as_str().is_some_and(|Text| Text.contains('\0')))
            })
        {
            return Err(Fault::New(
                "Exec.Arguments",
                format!(
                    "Exec arguments exceed {} or contain NUL",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::ExecArgumentsBytes)
                ),
            ));
        }
        Ok(self.Describe())
    }
    pub fn Prepare(
        &self,
        Workspace: &Workspace,
        WorkspaceId: &str,
        Call: &ToolCall,
    ) -> Result<ToolPreview> {
        self.Validate(Call)?;
        Verify(&self.Config.Launcher, &self.Digests)?;
        for Helper in &self.Helpers {
            Verify(Helper, &self.Digests)?;
        }
        let Arguments = ExecArguments::Decode(Call)?;
        let Id = Arguments.Program.as_str();
        let Program = &self.Config.Programs[Id];
        VerifiedExecutable(Program, &self.Digests, false)?;
        let Cwd = Arguments.Cwd();
        let Directory = Workspace.OpenRelative(Cwd, true)?;
        let Meta = Directory
            .metadata()
            .map_err(|Error| Fault::New("Exec.Directory", Error.to_string()))?;
        let Fingerprint = Digest(
            format!(
                "{}:{}:{}:{}",
                Workspace.Fingerprint()?,
                Cwd,
                Meta.dev(),
                Meta.ino()
            )
            .as_bytes(),
        );
        let Command = CommandPreview {
            ProgramId: Id.into(),
            Program: Program.Path.to_string_lossy().into_owned(),
            ProgramSha256: Program.Sha256.clone(),
            Arguments: Arguments.Arguments.clone(),
            WorkspaceId: WorkspaceId.into(),
            Cwd: Cwd.into(),
            DirectoryFingerprint: Fingerprint,
            ExecutorDigest: self.Spec.ImplementationDigest.clone(),
            Isolation: self.Config.Driver.clone(),
            Network: "Disabled".into(),
            Environment: BTreeMap::from([
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("LANG".into(), "C.UTF-8".into()),
            ]),
            TimeoutSeconds: Arguments.TimeoutSeconds(&self.Config),
            OutputLimitBytes: self.Config.OutputLimitBytes,
        };
        Ok(CommandPreview(Command))
    }
    pub async fn Invoke(
        &self,
        Workspace: &Workspace,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
    ) -> Result<ToolResult> {
        self.InvokeWithOutput(Workspace, Context, Call, Preview, None)
            .await
    }
    pub async fn InvokeWithOutput(
        &self,
        Workspace: &Workspace,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Output: Option<Arc<dyn JobOutput>>,
    ) -> Result<ToolResult> {
        self.InvokeInWorkspace(
            Workspace,
            &Context.WorkspaceId,
            &Context.Control.Cancel,
            Call,
            Preview,
            Output,
        )
        .await
    }

    pub(crate) async fn InvokeInWorkspace(
        &self,
        Workspace: &Workspace,
        WorkspaceId: &str,
        Cancellation: &tokio_util::sync::CancellationToken,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Output: Option<Arc<dyn JobOutput>>,
    ) -> Result<ToolResult> {
        // Errors before successful spawn have a definite no-effect result.
        // Preparation reads and hashes executables, so it runs on the blocking pool.
        let Prepared = {
            let (Executor, Workspace) = (self.clone(), Workspace.clone());
            let (WorkspaceId, Call) = (WorkspaceId.to_owned(), Call.clone());
            tokio::task::spawn_blocking(move || {
                let Lease = Workspace.MutationLease()?;
                Ok((Lease, Executor.Prepare(&Workspace, &WorkspaceId, &Call)?))
            })
            .await
            .map_err(|Error| Fault::New("Tool.Join", Error.to_string()))?
        };
        let _Lease = match Prepared {
            Ok((Lease, Current)) if &Current == Preview => Lease,
            Ok(_) => {
                return Ok(FileFailure(
                    Call,
                    Fault::New(
                        "Exec.PreviewChanged",
                        "Execution identity differs from the approved preview",
                    ),
                ));
            }
            Err(Error) => return Ok(FileFailure(Call, Error)),
        };
        let ToolPreview::Command(Value) = Preview else {
            return Ok(FileFailure(
                Call,
                Fault::New("Tool.InvalidPreview", "Exec needs a command preview"),
            ));
        };
        let Spec = &Value.Command;
        if Cancellation.is_cancelled() {
            return Ok(FileFailure(Call, Fault::Cancelled()));
        }
        let mut Command = match self.SandboxCommand(Workspace, Spec, None) {
            Ok(Command) => Command,
            Err(Error) => return Ok(FileFailure(Call, Error)),
        };
        let Started = Instant::now();
        let mut Child = match Command.Spawn() {
            Ok(Command) => Command,
            Err(_) => {
                return Ok(FileFailure(
                    Call,
                    Fault::New(
                        "Exec.Spawn",
                        "Could not start the configured isolated executor",
                    ),
                ));
            }
        };
        drop(Command);
        let mut Group = ProcessGroup::Of(&Child).expect("spawned child has an identifier");
        let Stdout = Child.stdout.take().expect("Configured pipe");
        let Stderr = Child.stderr.take().expect("Configured pipe");
        let Bound = Spec.OutputLimitBytes as usize;
        let Out = tokio::spawn(CaptureOutput(Stdout, Bound, Output.clone(), "Stdout"));
        let StderrCapture = tokio::spawn(CaptureOutput(Stderr, Bound, Output, "Stderr"));
        let Status = tokio::select! {
            Result=Child.wait()=>{if Result.is_ok(){Group.Disarm();}Result.map_err(|_|Fault::New("Exec.Wait","Executor exit status is unavailable"))},
            _=Cancellation.cancelled()=>Err(Fault::Cancelled()),
            _=tokio::time::sleep(Duration::from_secs(Spec.TimeoutSeconds))=>Err(Fault::New("Exec.Timeout",format!("Command was stopped after its time budget of {} seconds; its output and workspace changes until then are kept",Spec.TimeoutSeconds))),
        };
        let (Status, Stopped) = match Status {
            Ok(Status) => (Status, None),
            Err(Error) => {
                Group.Terminate();
                // The wait failure is already the result; a child that has exited cannot be killed again.
                let _ = Child.start_kill();
                let Reaped = tokio::time::timeout(Settlement, Child.wait()).await;
                let Ok(Ok(Status)) = Reaped else {
                    Out.abort();
                    StderrCapture.abort();
                    return Err(Error);
                };
                Group.Disarm();
                // The sandbox dies with its launcher, and its closed pipes below
                // confirm it: what the command did until then is all it will do.
                (Status, (!Status.success()).then_some(Error))
            }
        };
        let Outputs = tokio::time::timeout(Settlement, async {
            Ok::<_, Fault>((
                Out.await
                    .map_err(|_| Fault::New("Exec.Output", "Output task failed"))??,
                StderrCapture
                    .await
                    .map_err(|_| Fault::New("Exec.Output", "Error output task failed"))??,
            ))
        })
        .await
        .map_err(|_| Fault::New("Exec.Output", "Executor pipes remained open after exit"))??;
        let Receipt = CommandReceipt {
            Preview: Preview.clone(),
            ExitCode: Status.code().map(|Value| Value as u64),
            Signal: Status.signal().map(|Request| Request as u64),
            Process: None,
            Stdout: Outputs.0.0,
            Stderr: Outputs.1.0,
            StdoutTruncated: Outputs.0.1,
            StderrTruncated: Outputs.1.1,
            DurationMs: Started.elapsed().as_millis().to_string(),
        };
        let mut Content = json!({"ExitCode":Receipt.ExitCode,"Signal":Receipt.Signal,"Stdout":Receipt.Stdout,"Stderr":Receipt.Stderr,"StdoutTruncated":Receipt.StdoutTruncated,"StderrTruncated":Receipt.StderrTruncated});
        if let Some(Error) = Stopped {
            Content["Error"] = json!(Error);
        }
        Ok(ToolResult {
            Skill: None,
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content,
            IsError: !Status.success(),
            Artifacts: vec![],
            Receipt: Some(Receipt.into()),
        })
    }
}
pub(crate) fn Verify(Executable: &Executable, Checksums: &Digests) -> Result<()> {
    VerifiedExecutable(Executable, Checksums, true).map(|_| ())
}

fn InSystemMount(Path: &Path) -> bool {
    ["/usr", "/bin", "/lib", "/lib64"]
        .iter()
        .any(|Root| Path.starts_with(Root))
}

/// Returns the verified descriptor so private standalone binaries can be
/// mounted by that descriptor instead of resolving their pathname again.
fn VerifiedExecutable(
    Executable: &Executable,
    Checksums: &Digests,
    SystemOnly: bool,
) -> Result<(PathBuf, File)> {
    if !Executable.Path.is_absolute()
        || Executable.Sha256.len() != 64
        || !Executable
            .Sha256
            .bytes()
            .all(|Byte| Byte.is_ascii_hexdigit() && !Byte.is_ascii_uppercase())
    {
        return Err(Fault::New(
            "Exec.Config",
            "Executable requires an absolute path and lowercase SHA-256",
        ));
    }
    let Canonical = Executable
        .Path
        .canonicalize()
        .map_err(|_| Fault::New("Exec.Missing", "Configured executable is unavailable"))?;
    if SystemOnly && !InSystemMount(&Canonical) {
        return Err(Fault::New(
            "Exec.Config",
            "Executable must be inside a read-only system runtime mount",
        ));
    }
    let File = File::open(&Canonical)
        .map_err(|_| Fault::New("Exec.Missing", "Configured executable cannot be opened"))?;
    let Meta = File
        .metadata()
        .map_err(|_| Fault::New("Exec.Missing", "Executable metadata unavailable"))?;
    if !Meta.is_file() || Meta.len() > MaxExecutableBytes || Meta.mode() & 0o111 == 0 {
        return Err(Fault::New(
            "Exec.Config",
            format!(
                "Configured executable must be an executable regular file up to {}",
                ArmillaryServerPorts::Limits::ByteSize(MaxExecutableBytes as usize)
            ),
        ));
    }
    if Checksums.Of(
        &Canonical,
        File.try_clone()
            .map_err(|_| Fault::New("Exec.Missing", "Cannot retain executable descriptor"))?,
    )? != Executable.Sha256
    {
        return Err(Fault::New(
            "Exec.Changed",
            "Configured executable checksum changed",
        ));
    }
    Ok((Canonical, File))
}
#[cfg(test)]
async fn Capture(
    Reader: impl tokio::io::AsyncRead + Unpin,
    Limit: usize,
) -> Result<(String, bool)> {
    CaptureOutput(Reader, Limit, None, "Stdout").await
}
async fn CaptureOutput(
    mut Reader: impl tokio::io::AsyncRead + Unpin,
    Limit: usize,
    Output: Option<Arc<dyn JobOutput>>,
    Stream: &str,
) -> Result<(String, bool)> {
    let mut Kept = Vec::new();
    let mut Emitted = 0;
    let mut Text = String::new();
    let mut Encoded = 0;
    let mut Truncated = false;
    let mut ReportedTruncated = false;
    let mut Buffer = [0u8; 8192];
    let mut Tick = tokio::time::interval(Duration::from_millis(150));
    Tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let Received = tokio::select! {
            Outcome=Reader.read(&mut Buffer)=>Some(Outcome.map_err(|_|Fault::New("Exec.Output","Command output could not be read"))?),
            _=Tick.tick(), if Output.is_some()=>None,
        };
        let Eof = Received == Some(0);
        if let Some(Count) = Received {
            let Take = Count.min(Limit.saturating_sub(Kept.len()));
            Kept.extend_from_slice(&Buffer[..Take]);
            Truncated |= Take < Count;
        }
        if !Eof && Received.is_some() && Kept.len() - Emitted < 4096 {
            continue;
        }
        let End = if Eof {
            Kept.len()
        } else {
            Emitted + CompleteUtf8Prefix(&Kept[Emitted..])
        };
        let Decoded = String::from_utf8_lossy(&Kept[Emitted..End]);
        let mut Chunk = String::new();
        for Character in Decoded.chars() {
            let Size = match Character {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
                '\u{00}'..='\u{1f}' => 6,
                _ => Character.len_utf8(),
            };
            if Encoded + Size > 196_608 {
                Truncated = true;
                Encoded = 196_608;
                break;
            }
            Encoded += Size;
            Chunk.push(Character);
        }
        Emitted = End;
        Text.push_str(&Chunk);
        if let Some(ref Output) = Output
            && (!Chunk.is_empty() || (Truncated && !ReportedTruncated))
        {
            Output.Append(Stream, &Chunk, Truncated).await?;
            ReportedTruncated = Truncated;
        }
        if Eof {
            break;
        }
    }
    Ok((Text, Truncated))
}
// Invalid sequences can be replaced now; a trailing incomplete sequence waits for the next read.
fn CompleteUtf8Prefix(Bytes: &[u8]) -> usize {
    let mut Offset = 0;
    while Offset < Bytes.len() {
        match std::str::from_utf8(&Bytes[Offset..]) {
            Ok(_) => return Bytes.len(),
            Err(Error) => {
                Offset += Error.valid_up_to();
                if let Some(Size) = Error.error_len() {
                    Offset += Size;
                } else {
                    return Offset;
                }
            }
        }
    }
    Offset
}

#[cfg(test)]
mod Tests;
