use super::*;
use std::process::Stdio;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::time::{Duration, timeout};

#[cfg(windows)]
pub(super) const NAME: &str = "PowerShell";
#[cfg(not(windows))]
pub(super) const NAME: &str = "Bash";
#[cfg(windows)]
pub(super) const CREATE_NO_WINDOW: u32 = 0x0800_0000;
pub(super) const DESCRIPTION: &str = "Run a shell command on the user's machine in the current project. Requires foreground approval.";

async fn capture(mut input: impl AsyncRead + Unpin) -> io::Result<(String, bool)> {
    let mut bytes = Vec::new();
    let mut truncated = false;
    let mut buffer = [0; 8192];
    loop {
        let size = input.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let kept = size.min(32768 - bytes.len());
        bytes.extend_from_slice(&buffer[..kept]);
        truncated |= kept < size;
    }
    Ok((String::from_utf8_lossy(&bytes).into_owned(), truncated))
}

#[cfg(windows)]
pub(super) fn powershell() -> io::Result<Command> {
    let system =
        std::env::var_os("SystemRoot").ok_or_else(|| invalid("SystemRoot is unavailable"))?;
    let command =
        Command::new(Path::new(&system).join("System32/WindowsPowerShell/v1.0/powershell.exe"));
    Ok(command)
}

pub(super) async fn run(root: &Path, script: &str) -> io::Result<Value> {
    #[cfg(windows)]
    let mut command = {
        let mut command = powershell()?;
        // PowerShell writes to a pipe in the system's code page, which is seldom UTF-8. Its
        // output encoding is the console's, so the command has a console of its own.
        let script = format!(
            "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);$ProgressPreference='SilentlyContinue';{script}"
        );
        command.creation_flags(CREATE_NO_WINDOW).args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            &script,
        ]);
        command
    };
    #[cfg(not(windows))]
    let mut command = {
        let mut command = Command::new("/bin/bash");
        command.args(["--noprofile", "--norc", "-c", script]);
        command
    };
    command.current_dir(root);
    output(command).await
}

/// The processes a command started. Dropping this before the command has ended stops them.
pub(super) struct Tree {
    leader: Option<i32>,
}
impl Tree {
    pub(super) fn of(child: &tokio::process::Child) -> io::Result<Self> {
        let leader = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .filter(|id| *id > 1)
            .ok_or_else(|| io::Error::other("The command has no process identifier"))?;
        Ok(Self {
            leader: Some(leader),
        })
    }
    pub(super) fn none() -> Self {
        Self { leader: None }
    }
    /// The command has ended by itself.
    pub(super) fn release(&mut self) {
        self.leader = None;
    }
}
impl Drop for Tree {
    fn drop(&mut self) {
        let Some(leader) = self.leader else { return };
        // Processes that have already ended leave nothing to stop.
        #[cfg(unix)]
        if let Some(group) = rustix::process::Pid::from_raw(leader) {
            rustix::process::kill_process_group(group, rustix::process::Signal::KILL).ok();
        }
        #[cfg(windows)]
        if let Some(system) = std::env::var_os("SystemRoot") {
            std::process::Command::new(Path::new(&system).join("System32/taskkill.exe"))
                .args(["/T", "/F", "/PID", &leader.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .ok();
        }
    }
}

pub(super) async fn output(mut command: Command) -> io::Result<Value> {
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut tree = Tree::of(&child)?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let (status, out, err) = timeout(Duration::from_secs(60), async {
        let (out, err) = tokio::try_join!(capture(stdout), capture(stderr))?;
        // Reaping the leader frees its identifier, so nothing is stopped after this.
        let status = child.wait().await?;
        tree.leader = None;
        Ok::<_, io::Error>((status, out, err))
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "Command timed out; inspect any local effects",
        )
    })??;
    Ok(json!({"exitCode":status.code(),"stdout":out.0,"stderr":err.0,"truncated":out.1||err.1}))
}
