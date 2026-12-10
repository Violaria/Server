//! `Exec` in a folder: a program run as the operator.
use super::{Outcome, answer, fault};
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
const SETTLEMENT: Duration = Duration::from_secs(5);

async fn capture(mut input: impl AsyncRead + Unpin, bound: usize) -> (String, bool) {
    let mut bytes = Vec::new();
    let mut truncated = false;
    let mut buffer = [0; 8192];
    while let Ok(size @ 1..) = input.read(&mut buffer).await {
        let kept = size.min(bound - bytes.len());
        bytes.extend_from_slice(&buffer[..kept]);
        truncated |= kept < size;
    }
    (String::from_utf8_lossy(&bytes).into_owned(), truncated)
}
/// The program a name stands for. Windows finds only `.exe` files by name.
#[cfg(windows)]
fn program(name: &str) -> PathBuf {
    let named = PathBuf::from(name);
    if named.extension().is_none()
        && named.components().count() == 1
        && let Some(paths) = std::env::var_os("PATH")
    {
        for directory in std::env::split_paths(&paths) {
            for extension in ["exe", "cmd", "bat"] {
                let candidate = directory.join(format!("{name}.{extension}"));
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
    }
    named
}
#[cfg(not(windows))]
fn program(name: &str) -> PathBuf {
    name.into()
}
/// PowerShell writes to a pipe in the system's code page unless told otherwise.
fn script(name: &str, arguments: &[String]) -> Vec<String> {
    let mut arguments = arguments.to_vec();
    let shell = Path::new(name)
        .file_stem()
        .is_some_and(|stem| stem.eq_ignore_ascii_case("powershell"));
    if cfg!(windows)
        && shell
        && let Some(at) = arguments.iter().position(|argument| {
            ["-command", "-c"].contains(&argument.to_ascii_lowercase().as_str())
        })
        && let Some(text) = arguments.get_mut(at + 1)
    {
        text.insert_str(0, "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);$ProgressPreference='SilentlyContinue';");
    }
    arguments
}

pub(super) async fn run(
    root: &Path,
    call: &ToolCall,
    preview: &ToolPreview,
    cancelled: impl Future<Output = ()>,
) -> Outcome<ToolResult> {
    let ToolPreview::Command(approved) = preview else {
        return Err(fault("tool.invalidPreview", "Exec needs a command preview"));
    };
    let spec = &approved.command;
    let cwd = root
        .join(super::place(&spec.cwd)?)
        .canonicalize()
        .map_err(|error| fault("exec.cwd", error.to_string()))?;
    if !cwd.starts_with(root) {
        return Err(fault(
            "workspace.pathDenied",
            "Path must stay inside the folder",
        ));
    }
    let mut command = Command::new(program(&spec.program));
    command
        .args(script(&spec.program, &spec.arguments))
        .current_dir(shown(&cwd))
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("ARMILLARY_") {
            command.env_remove(name);
        }
    }
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(windows)]
    command.creation_flags(crate::Shell::CREATE_NO_WINDOW);
    let started = Instant::now();
    let mut child = command
        .spawn()
        .map_err(|error| fault("exec.spawn", format!("{}: {error}", spec.program)))?;
    let mut tree = Tree::of(&child).map_err(|error| fault("exec.spawn", error.to_string()))?;
    let bound = spec.outputLimitBytes as usize;
    let out = tokio::spawn(capture(child.stdout.take().expect("piped"), bound));
    let err = tokio::spawn(capture(child.stderr.take().expect("piped"), bound));
    let stopped = tokio::select! {
        _ = child.wait() => None,
        _ = cancelled => Some(fault("run.cancelled", "Run was cancelled")),
        _ = tokio::time::sleep(Duration::from_secs(spec.timeoutSeconds)) => Some(fault(
            "exec.timeout",
            format!("Command was stopped after its time budget of {} seconds; its output and changes until then are kept", spec.timeoutSeconds),
        )),
    };
    if stopped.is_some() {
        drop(std::mem::replace(&mut tree, Tree::none()));
    } else {
        // Reaping the leader freed its identifier, so nothing is stopped after this.
        tree.release();
    }
    let status = tokio::time::timeout(SETTLEMENT, child.wait())
        .await
        .map_err(|_| unknown("The command did not stop"))?
        .map_err(|error| unknown(&error.to_string()))?;
    let outputs = tokio::time::timeout(SETTLEMENT, async { tokio::join!(out, err) }).await;
    // A process the command left behind keeps the pipes open; its output is not waited for.
    let (out, err) = match outputs {
        Ok((Ok(out), Ok(err))) => (out, err),
        _ => ((String::new(), true), (String::new(), true)),
    };
    #[cfg(unix)]
    let signal = std::os::unix::process::ExitStatusExt::signal(&status).map(|signal| signal as u64);
    #[cfg(not(unix))]
    let signal = None;
    let receipt = CommandReceipt {
        preview: preview.clone(),
        exitCode: status.code().map(|code| u64::from(code as u32)),
        signal,
        stdout: out.0,
        stderr: err.0,
        stdoutTruncated: out.1,
        stderrTruncated: err.1,
        durationMs: started.elapsed().as_millis().to_string(),
    };
    let mut content = json!({"exitCode":receipt.exitCode,"signal":receipt.signal,"stdout":receipt.stdout,"stderr":receipt.stderr,"stdoutTruncated":receipt.stdoutTruncated,"stderrTruncated":receipt.stderrTruncated});
    if let Some(error) = stopped {
        content["error"] = json!(error);
    }
    let mut result = answer(call, content);
    result.isError = !status.success();
    result.receipt = Some(receipt.into());
    Ok(result)
}
fn unknown(message: &str) -> ArmillaryProtocol::ComputerFault {
    ArmillaryProtocol::ComputerFault {
        unknown: Some(true),
        ..fault("tool.effectUnknown", message)
    }
}
/// A directory as programs expect it: some refuse Windows' canonical form.
fn shown(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    match text.strip_prefix(r"\\?\") {
        Some(plain) if !plain.starts_with("UNC") => plain.into(),
        _ => path.into(),
    }
}
