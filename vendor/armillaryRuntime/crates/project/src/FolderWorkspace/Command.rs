//! `Exec` in a folder: a program run as the operator.
use super::{Answer, Fault, Outcome};
use crate::Shell::Tree;
use ArmillaryProtocol::{CommandReceipt, ToolCall, ToolPreview, ToolResult};
use serde_json::json;
use std::{
    future::Future,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

/// How long a stopped command has to release its output.
const Settlement: Duration = Duration::from_secs(5);

async fn Capture(mut Input: impl AsyncRead + Unpin, Bound: usize) -> (String, bool) {
    let mut Bytes = Vec::new();
    let mut Truncated = false;
    let mut Buffer = [0; 8192];
    while let Ok(Size @ 1..) = Input.read(&mut Buffer).await {
        let Kept = Size.min(Bound - Bytes.len());
        Bytes.extend_from_slice(&Buffer[..Kept]);
        Truncated |= Kept < Size;
    }
    (String::from_utf8_lossy(&Bytes).into_owned(), Truncated)
}
/// The program a name stands for. Windows finds only `.exe` files by name.
#[cfg(windows)]
fn Program(Name: &str) -> PathBuf {
    let Named = PathBuf::from(Name);
    if Named.extension().is_none()
        && Named.components().count() == 1
        && let Some(Paths) = std::env::var_os("PATH")
    {
        for Directory in std::env::split_paths(&Paths) {
            for Extension in ["exe", "cmd", "bat"] {
                let Candidate = Directory.join(format!("{Name}.{Extension}"));
                if Candidate.is_file() {
                    return Candidate;
                }
            }
        }
    }
    Named
}
#[cfg(not(windows))]
fn Program(Name: &str) -> PathBuf {
    Name.into()
}
/// PowerShell writes to a pipe in the system's code page unless told otherwise.
fn Script(Name: &str, Arguments: &[String]) -> Vec<String> {
    let mut Arguments = Arguments.to_vec();
    let Shell = Path::new(Name)
        .file_stem()
        .is_some_and(|Stem| Stem.eq_ignore_ascii_case("powershell"));
    if cfg!(windows)
        && Shell
        && let Some(At) = Arguments.iter().position(|Argument| {
            ["-command", "-c"].contains(&Argument.to_ascii_lowercase().as_str())
        })
        && let Some(Text) = Arguments.get_mut(At + 1)
    {
        Text.insert_str(0, "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);$ProgressPreference='SilentlyContinue';");
    }
    Arguments
}

pub(super) async fn Run(
    Root: &Path,
    Call: &ToolCall,
    Preview: &ToolPreview,
    Cancelled: impl Future<Output = ()>,
) -> Outcome<ToolResult> {
    let ToolPreview::Command(Approved) = Preview else {
        return Err(Fault("Tool.InvalidPreview", "Exec needs a command preview"));
    };
    let Spec = &Approved.Command;
    let Cwd = Root
        .join(super::Place(&Spec.Cwd)?)
        .canonicalize()
        .map_err(|Error| Fault("Exec.Cwd", Error.to_string()))?;
    if !Cwd.starts_with(Root) {
        return Err(Fault(
            "Workspace.PathDenied",
            "Path must stay inside the folder",
        ));
    }
    let mut Command = Command::new(Program(&Spec.Program));
    Command
        .args(Script(&Spec.Program, &Spec.Arguments))
        .current_dir(Shown(&Cwd))
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (Name, _) in std::env::vars_os() {
        if Name.to_string_lossy().starts_with("ARMILLARY_") {
            Command.env_remove(Name);
        }
    }
    #[cfg(unix)]
    Command.process_group(0);
    #[cfg(windows)]
    Command.creation_flags(crate::Shell::CreateNoWindow);
    let Started = Instant::now();
    let mut Child = Command
        .spawn()
        .map_err(|Error| Fault("Exec.Spawn", format!("{}: {Error}", Spec.Program)))?;
    let mut Tree = Tree::Of(&Child).map_err(|Error| Fault("Exec.Spawn", Error.to_string()))?;
    let Bound = Spec.OutputLimitBytes as usize;
    let Out = tokio::spawn(Capture(Child.stdout.take().expect("piped"), Bound));
    let ErrorOutput = tokio::spawn(Capture(Child.stderr.take().expect("piped"), Bound));
    let Stopped = tokio::select! {
        _ = Child.wait() => None,
        _ = Cancelled => Some(Fault("Run.Cancelled", "Run was cancelled")),
        _ = tokio::time::sleep(Duration::from_secs(Spec.TimeoutSeconds)) => Some(Fault(
            "Exec.Timeout",
            format!("Command was stopped after its time budget of {} seconds; its output and changes until then are kept", Spec.TimeoutSeconds),
        )),
    };
    if Stopped.is_some() {
        drop(std::mem::replace(&mut Tree, Tree::None()));
    } else {
        // Reaping the leader freed its identifier, so nothing is stopped after this.
        Tree.Release();
    }
    let Status = tokio::time::timeout(Settlement, Child.wait())
        .await
        .map_err(|_| Unknown("The command did not stop"))?
        .map_err(|Error| Unknown(&Error.to_string()))?;
    let Outputs = tokio::time::timeout(Settlement, async { tokio::join!(Out, ErrorOutput) }).await;
    // A process the command left behind keeps the pipes open; its output is not waited for.
    let (Out, ErrorOutput) = match Outputs {
        Ok((Ok(Out), Ok(ErrorOutput))) => (Out, ErrorOutput),
        _ => ((String::new(), true), (String::new(), true)),
    };
    #[cfg(unix)]
    let Signal = std::os::unix::process::ExitStatusExt::signal(&Status).map(|Signal| Signal as u64);
    #[cfg(not(unix))]
    let Signal = None;
    let Receipt = CommandReceipt {
        Preview: Preview.clone(),
        ExitCode: Status.code().map(|Code| u64::from(Code as u32)),
        Signal,
        Stdout: Out.0,
        Stderr: ErrorOutput.0,
        StdoutTruncated: Out.1,
        StderrTruncated: ErrorOutput.1,
        DurationMs: Started.elapsed().as_millis().to_string(),
    };
    let mut Content = json!({"ExitCode":Receipt.ExitCode,"Signal":Receipt.Signal,"Stdout":Receipt.Stdout,"Stderr":Receipt.Stderr,"StdoutTruncated":Receipt.StdoutTruncated,"StderrTruncated":Receipt.StderrTruncated});
    if let Some(Error) = Stopped {
        Content["Error"] = json!(Error);
    }
    let mut Result = Answer(Call, Content);
    Result.IsError = !Status.success();
    Result.Receipt = Some(Receipt.into());
    Ok(Result)
}
fn Unknown(Message: &str) -> ArmillaryProtocol::ComputerFault {
    ArmillaryProtocol::ComputerFault {
        Unknown: Some(true),
        ..Fault("Tool.EffectUnknown", Message)
    }
}
/// A directory as programs expect it: some refuse Windows' canonical form.
fn Shown(Path: &Path) -> PathBuf {
    let Text = Path.to_string_lossy();
    match Text.strip_prefix(r"\\?\") {
        Some(Plain) if !Plain.starts_with("UNC") => Plain.into(),
        _ => Path.into(),
    }
}
