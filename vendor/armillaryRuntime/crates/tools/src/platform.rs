//! What the Runtime needs from its platform, checked when a Host starts rather
//! than discovered call by call.
use armillaryCore::{Fault, Result};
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
const SANDBOX_FEATURES: [&str; 4] = ["commands", "terminals", "worktrees", "sandboxedWorkers"];
/// How long the sandbox probe may take.
pub(crate) const SANDBOX_PROBE: Duration = Duration::from_secs(10);
/// The tail of the launcher's error output a refusal carries.
const DETAIL_BYTES: usize = 2048;

/// Whether `errno` from `openat2` means the kernel or its seccomp policy refuses
/// the call itself, not the path.
pub(crate) fn openat2Refused(errno: Errno) -> bool {
    matches!(errno, Errno::NOSYS | Errno::PERM)
}

/// The fault for a workspace that `openat2` could not resolve.
pub(crate) fn workspaceUnopened(errno: Errno) -> Fault {
    if openat2Refused(errno) {
        Fault::new(
            "platform.unsupported",
            "File tools need openat2 (Linux 5.6 or later), and this kernel or its seccomp policy refuses it",
        )
        .param("feature", "files")
        .param("error", errno.to_string())
    } else {
        Fault::new("workspace.missing", errno.to_string())
    }
}

fn sandboxRefused(status: String, detail: &str) -> Fault {
    let start = detail.ceil_char_boundary(detail.len().saturating_sub(DETAIL_BYTES));
    Fault::new(
        "platform.sandbox",
        "The command sandbox cannot start on this machine: bubblewrap needs unprivileged user namespaces and its --bind-fd and --ro-bind-fd options",
    )
    .param("status", status)
    .param("detail", detail[start..].trim())
    .param("features", json!(SANDBOX_FEATURES))
}

/// Starts `launcher` once with the namespaces and descriptor binds that every
/// sandbox uses. It must exit successfully within `deadline`.
pub(crate) fn probeSandbox(launcher: &Path, deadline: Duration) -> Result<()> {
    let opened = || {
        std::fs::File::open("/usr")
            .map(OwnedFd::from)
            .map_err(|error| sandboxRefused("unopened".into(), &error.to_string()))
    };
    let passed = [opened()?, opened()?];
    let mut command = Command::new(launcher);
    command.args([
        "--unshare-all",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
    ]);
    for directory in crate::SANDBOX_SYSTEM {
        if Path::new(directory).exists() {
            command.args(["--ro-bind", directory, directory]);
        }
    }
    command
        .args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"])
        .arg("--bind-fd")
        .arg(passed[0].as_raw_fd().to_string())
        .arg("/tmp/bound")
        .arg("--ro-bind-fd")
        .arg(passed[1].as_raw_fd().to_string())
        .arg("/tmp/readOnly")
        .args(["--", "/bin/sh", "-c", ":"])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = crate::worktree::spawnPassing(&mut command, &passed)?
        .map_err(|error| sandboxRefused("unstarted".into(), &error.to_string()))?;
    drop(passed);
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if started.elapsed() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            // Timed out, or the status cannot be read: the probe failed either way.
            Ok(None) | Err(_) => break None,
        }
    };
    // A launcher that exited meanwhile has nothing to kill; it is reaped already.
    if status.is_none() && child.kill().is_ok() {
        child
            .wait()
            .map_err(|error| sandboxRefused("unreaped".into(), &error.to_string()))?;
    }
    let mut detail = Vec::new();
    if let Some(stderr) = child.stderr.take()
        && stderr.take(64 * 1024).read_to_end(&mut detail).is_err()
    {
        // What the launcher wrote is a diagnosis; an unreadable one is left out.
        detail.clear();
    }
    let detail = String::from_utf8_lossy(&detail);
    match status {
        Some(status) if status.success() => Ok(()),
        Some(status) => Err(sandboxRefused(status.to_string(), &detail)),
        None => Err(sandboxRefused(
            format!("timeout after {} seconds", deadline.as_secs()),
            &detail,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn onlyARefusedCallIsAPlatformBoundary() {
        for errno in [Errno::NOSYS, Errno::PERM] {
            assert!(openat2Refused(errno));
            let fault = workspaceUnopened(errno);
            assert_eq!(fault.code, "platform.unsupported");
            assert_eq!(fault.params["feature"], "files");
        }
        for errno in [Errno::ACCESS, Errno::NOENT, Errno::LOOP, Errno::XDEV] {
            assert!(!openat2Refused(errno));
            assert_eq!(workspaceUnopened(errno).code, "workspace.missing");
        }
    }

    /// A launcher script in its own directory.
    fn launcher(script: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bwrap");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        (directory, path)
    }

    #[test]
    fn theRealSandboxPassesTheProbe() {
        probeSandbox(Path::new("/usr/bin/bwrap"), SANDBOX_PROBE).unwrap();
    }

    #[test]
    fn aLauncherThatCannotCreateNamespacesIsRefusedWithItsReason() {
        let (_directory, path) =
            launcher("echo 'bwrap: setting up uid map: Permission denied' >&2; exit 1");
        let fault = probeSandbox(&path, SANDBOX_PROBE).unwrap_err();
        assert_eq!(fault.code, "platform.sandbox");
        assert_eq!(fault.params["status"], "exit status: 1");
        assert_eq!(
            fault.params["detail"],
            "bwrap: setting up uid map: Permission denied"
        );
        assert_eq!(fault.params["features"], json!(SANDBOX_FEATURES));
    }

    #[test]
    fn aLauncherWithoutDescriptorBindsIsRefused() {
        // An older bubblewrap stops at the first option it does not know.
        let (_directory, path) = launcher(
            r#"for argument in "$@"; do [ "$argument" = --ro-bind-fd ] && { echo "bwrap: Unknown option $argument" >&2; exit 1; }; done; exit 0"#,
        );
        let fault = probeSandbox(&path, SANDBOX_PROBE).unwrap_err();
        assert_eq!(fault.params["detail"], "bwrap: Unknown option --ro-bind-fd");
    }

    #[test]
    fn aLauncherThatHangsIsRefusedAtTheDeadline() {
        let (_directory, path) = launcher("exec sleep 30");
        let started = Instant::now();
        let fault = probeSandbox(&path, Duration::from_millis(300)).unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(fault.code, "platform.sandbox");
        assert_eq!(fault.params["status"], "timeout after 0 seconds");
    }

    #[test]
    fn aRefusalKeepsTheEndOfTheLaunchersOutput() {
        let detail = format!("{}é tail", "x".repeat(4000));
        let fault = sandboxRefused("exit status: 1".into(), &detail);
        let kept = fault.params["detail"].as_str().unwrap();
        assert!(kept.len() <= DETAIL_BYTES && kept.ends_with("é tail"));
        assert_eq!(fault.params["features"].as_array().unwrap().len(), 4);
    }
}
