use super::*;
use std::process::Stdio;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::time::{Duration, timeout};

#[cfg(windows)]
pub(super) const Name: &str = "PowerShell";
#[cfg(not(windows))]
pub(super) const Name: &str = "Bash";
#[cfg(windows)]
pub(super) const CreateNoWindow: u32 = 0x0800_0000;
pub(super) const Description: &str = "Run a shell command on the user's machine in the current project. Requires foreground approval.";

async fn Capture(mut Input: impl AsyncRead + Unpin) -> io::Result<(String, bool)> {
    let mut Bytes = Vec::new();
    let mut Truncated = false;
    let mut Buffer = [0; 8192];
    loop {
        let Size = Input.read(&mut Buffer).await?;
        if Size == 0 {
            break;
        }
        let Kept = Size.min(32768 - Bytes.len());
        Bytes.extend_from_slice(&Buffer[..Kept]);
        Truncated |= Kept < Size;
    }
    Ok((String::from_utf8_lossy(&Bytes).into_owned(), Truncated))
}

#[cfg(windows)]
pub(super) fn Powershell() -> io::Result<Command> {
    let System =
        std::env::var_os("SystemRoot").ok_or_else(|| Invalid("SystemRoot is unavailable"))?;
    let Command =
        Command::new(Path::new(&System).join("System32/WindowsPowerShell/v1.0/powershell.exe"));
    Ok(Command)
}

pub(super) async fn Run(Root: &Path, Script: &str) -> io::Result<Value> {
    #[cfg(windows)]
    let mut Command = {
        let mut Command = Powershell()?;
        // PowerShell writes to a pipe in the system's code page, which is seldom UTF-8. Its
        // output encoding is the console's, so the command has a console of its own.
        let Script = format!(
            "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false);$ProgressPreference='SilentlyContinue';{Script}"
        );
        Command.creation_flags(CreateNoWindow).args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            &Script,
        ]);
        Command
    };
    #[cfg(not(windows))]
    let mut Command = {
        let mut Command = Command::new("/bin/bash");
        Command.args(["--noprofile", "--norc", "-c", Script]);
        Command
    };
    Command.current_dir(Root);
    Output(Command).await
}

/// The processes a command started. Dropping this before the command has ended stops them.
pub(super) struct Tree {
    Leader: Option<i32>,
}
impl Tree {
    pub(super) fn Of(Child: &tokio::process::Child) -> io::Result<Self> {
        let Leader = Child
            .id()
            .and_then(|Id| i32::try_from(Id).ok())
            .filter(|Id| *Id > 1)
            .ok_or_else(|| io::Error::other("The command has no process identifier"))?;
        Ok(Self {
            Leader: Some(Leader),
        })
    }
    pub(super) fn None() -> Self {
        Self { Leader: None }
    }
    /// The command has ended by itself.
    pub(super) fn Release(&mut self) {
        self.Leader = None;
    }
}
impl Drop for Tree {
    fn drop(&mut self) {
        let Some(Leader) = self.Leader else { return };
        // Processes that have already ended leave nothing to stop.
        #[cfg(unix)]
        if let Some(Group) = rustix::process::Pid::from_raw(Leader) {
            rustix::process::kill_process_group(Group, rustix::process::Signal::KILL).ok();
        }
        #[cfg(windows)]
        if let Some(System) = std::env::var_os("SystemRoot") {
            std::process::Command::new(Path::new(&System).join("System32/taskkill.exe"))
                .args(["/T", "/F", "/PID", &Leader.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .ok();
        }
    }
}

pub(super) async fn Output(mut Command: Command) -> io::Result<Value> {
    #[cfg(unix)]
    Command.process_group(0);
    let mut Child = Command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut Tree = Tree::Of(&Child)?;
    let Stdout = Child.stdout.take().expect("piped stdout");
    let Stderr = Child.stderr.take().expect("piped stderr");
    let (Status, Out, Failure) = timeout(Duration::from_secs(60), async {
        let (Out, Failure) = tokio::try_join!(Capture(Stdout), Capture(Stderr))?;
        // Reaping the leader frees its identifier, so nothing is stopped after this.
        let Status = Child.wait().await?;
        Tree.Leader = None;
        Ok::<_, io::Error>((Status, Out, Failure))
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "Command timed out; inspect any local effects",
        )
    })??;
    Ok(
        json!({"ExitCode":Status.code(),"Stdout":Out.0,"Stderr":Failure.0,"Truncated":Out.1||Failure.1}),
    )
}
