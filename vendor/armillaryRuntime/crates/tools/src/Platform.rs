//! What the Runtime needs from its platform, checked when a Host starts rather
//! than discovered call by call.
use ArmillaryCore::{Fault, Result};
use rustix::io::Errno;
use serde_json::json;
use std::io::Read;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[cfg(not(target_os = "linux"))]
compile_error!(
    "The Armillary Runtime (the Host, Armillarium and the embedded Client) supports Linux only. \
     On other systems build the Client with --no-default-features, or use the web client, \
     and connect to a Linux Host."
);

/// The features that run inside the command sandbox.
const SandboxFeatures: [&str; 4] = ["Commands", "Terminals", "Worktrees", "SandboxedWorkers"];
/// How long the sandbox probe may take.
pub(crate) const SandboxProbe: Duration = Duration::from_secs(10);
/// The tail of the launcher's error output a refusal carries.
const DetailBytes: usize = 2048;

/// Whether `errno` from `openat2` means the kernel or its seccomp policy refuses
/// the call itself, not the path.
pub(crate) fn Openat2Refused(Errno: Errno) -> bool {
    matches!(Errno, Errno::NOSYS | Errno::PERM)
}

/// The fault for a workspace that `openat2` could not resolve.
pub(crate) fn WorkspaceUnopened(Errno: Errno) -> Fault {
    if Openat2Refused(Errno) {
        Fault::New(
            "Platform.Unsupported",
            "File tools need openat2 (Linux 5.6 or later), and this kernel or its seccomp policy refuses it",
        )
        .Param("Feature", "Files")
        .Param("Error", Errno.to_string())
    } else {
        Fault::New("Workspace.Missing", Errno.to_string())
    }
}

fn SandboxRefused(Status: String, Detail: &str) -> Fault {
    let Start = Detail.ceil_char_boundary(Detail.len().saturating_sub(DetailBytes));
    Fault::New(
        "Platform.Sandbox",
        "The command sandbox cannot start on this machine: bubblewrap needs unprivileged user namespaces and its --bind-fd and --ro-bind-fd options",
    )
    .Param("Status", Status)
    .Param("Detail", Detail[Start..].trim())
    .Param("Features", json!(SandboxFeatures))
}

/// Starts `launcher` once with the namespaces and descriptor binds that every
/// sandbox uses. It must exit successfully within `deadline`.
pub(crate) fn ProbeSandbox(Launcher: &Path, Deadline: Duration) -> Result<()> {
    let Opened = || {
        std::fs::File::open("/usr")
            .map(OwnedFd::from)
            .map_err(|Error| SandboxRefused("unopened".into(), &Error.to_string()))
    };
    let Passed = [Opened()?, Opened()?];
    let mut Command = Command::new(Launcher);
    Command.args([
        "--unshare-all",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
    ]);
    for Directory in crate::SandboxSystem {
        if Path::new(Directory).exists() {
            Command.args(["--ro-bind", Directory, Directory]);
        }
    }
    Command
        .args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"])
        .arg("--bind-fd")
        .arg(Passed[0].as_raw_fd().to_string())
        .arg("/tmp/bound")
        .arg("--ro-bind-fd")
        .arg(Passed[1].as_raw_fd().to_string())
        .arg("/tmp/readOnly")
        .args(["--", "/bin/sh", "-c", ":"])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut Child = crate::Worktree::SpawnPassing(&mut Command, &Passed)?
        .map_err(|Error| SandboxRefused("unstarted".into(), &Error.to_string()))?;
    drop(Passed);
    let Started = Instant::now();
    let Status = loop {
        match Child.try_wait() {
            Ok(Some(Status)) => break Some(Status),
            Ok(None) if Started.elapsed() < Deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            // Timed out, or the status cannot be read: the probe failed either way.
            Ok(None) | Err(_) => break None,
        }
    };
    // A launcher that exited meanwhile has nothing to kill; it is reaped already.
    if Status.is_none() && Child.kill().is_ok() {
        Child
            .wait()
            .map_err(|Error| SandboxRefused("unreaped".into(), &Error.to_string()))?;
    }
    let mut Detail = Vec::new();
    if let Some(Stderr) = Child.stderr.take()
        && Stderr.take(64 * 1024).read_to_end(&mut Detail).is_err()
    {
        // What the launcher wrote is a diagnosis; an unreadable one is left out.
        Detail.clear();
    }
    let Detail = String::from_utf8_lossy(&Detail);
    match Status {
        Some(Status) if Status.success() => Ok(()),
        Some(Status) => Err(SandboxRefused(Status.to_string(), &Detail)),
        None => Err(SandboxRefused(
            format!("timeout after {} seconds", Deadline.as_secs()),
            &Detail,
        )),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn OnlyARefusedCallIsAPlatformBoundary() {
        for Errno in [Errno::NOSYS, Errno::PERM] {
            assert!(Openat2Refused(Errno));
            let Fault = WorkspaceUnopened(Errno);
            assert_eq!(Fault.Code, "Platform.Unsupported");
            assert_eq!(Fault.Params["feature"], "Files");
        }
        for Errno in [Errno::ACCESS, Errno::NOENT, Errno::LOOP, Errno::XDEV] {
            assert!(!Openat2Refused(Errno));
            assert_eq!(WorkspaceUnopened(Errno).Code, "Workspace.Missing");
        }
    }

    /// A launcher script in its own directory.
    fn Launcher(Script: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let Directory = tempfile::tempdir().unwrap();
        let Path = Directory.path().join("bwrap");
        std::fs::write(&Path, format!("#!/bin/sh\n{Script}\n")).unwrap();
        std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o755)).unwrap();
        (Directory, Path)
    }

    #[test]
    fn TheRealSandboxPassesTheProbe() {
        ProbeSandbox(Path::new("/usr/bin/bwrap"), SandboxProbe).unwrap();
    }

    #[test]
    fn ALauncherThatCannotCreateNamespacesIsRefusedWithItsReason() {
        let (_Directory, Path) =
            Launcher("echo 'bwrap: setting up uid map: Permission denied' >&2; exit 1");
        let Fault = ProbeSandbox(&Path, SandboxProbe).unwrap_err();
        assert_eq!(Fault.Code, "Platform.Sandbox");
        assert_eq!(Fault.Params["Status"], "exit status: 1");
        assert_eq!(
            Fault.Params["Detail"],
            "bwrap: setting up uid map: Permission denied"
        );
        assert_eq!(Fault.Params["Features"], json!(SandboxFeatures));
    }

    #[test]
    fn ALauncherWithoutDescriptorBindsIsRefused() {
        // An older bubblewrap stops at the first option it does not know.
        let (_Directory, Path) = Launcher(
            r#"for argument in "$@"; do [ "$argument" = --ro-bind-fd ] && { echo "bwrap: Unknown option $argument" >&2; exit 1; }; done; exit 0"#,
        );
        let Fault = ProbeSandbox(&Path, SandboxProbe).unwrap_err();
        assert_eq!(Fault.Params["Detail"], "bwrap: Unknown option --ro-bind-fd");
    }

    #[test]
    fn ALauncherThatHangsIsRefusedAtTheDeadline() {
        let (_Directory, Path) = Launcher("exec sleep 30");
        let Started = Instant::now();
        let Fault = ProbeSandbox(&Path, Duration::from_millis(300)).unwrap_err();
        assert!(Started.elapsed() < Duration::from_secs(5));
        assert_eq!(Fault.Code, "Platform.Sandbox");
        assert_eq!(Fault.Params["Status"], "timeout after 0 seconds");
    }

    #[test]
    fn ARefusalKeepsTheEndOfTheLaunchersOutput() {
        let Detail = format!("{}é tail", "x".repeat(4000));
        let Fault = SandboxRefused("exit status: 1".into(), &Detail);
        let Kept = Fault.Params["Detail"].as_str().unwrap();
        assert!(Kept.len() <= DetailBytes && Kept.ends_with("é tail"));
        assert_eq!(Fault.Params["Features"].as_array().unwrap().len(), 4);
    }
}
