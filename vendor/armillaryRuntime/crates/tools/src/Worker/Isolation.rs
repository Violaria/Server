//! How a capability worker is isolated: an OS sandbox that holds only what its
//! configuration grants, or a separate process with the Host user's privileges.
use crate::Execution::{Digests, Executable, verify};
use crate::Worktree::Sandboxed;
use crate::{SANDBOX_SYSTEM, Workspace};
use ArmillaryCore::{Fault, Result};
use ArmillaryProtocol::ToolIsolation;
use serde::{Deserialize, Serialize};
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};

/// Bytes of the private `/tmp` of a worker sandbox.
const SANDBOX_TEMPORARY_BYTES: u64 = 256 * 1024 * 1024;
/// Where a granted workspace appears inside a worker sandbox.
pub const SANDBOX_WORKSPACE: &str = "/workspace";
/// Host files a worker with network access needs for names and TLS.
const NETWORK_FILES: [&str; 5] = [
    "/etc/resolv.conf",
    "/etc/hosts",
    "/etc/nsswitch.conf",
    "/etc/ssl",
    "/etc/ca-certificates",
];

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum WorkerIsolation {
    /// Bubblewrap with read-only system directories, the worker's own directory
    /// read-only, a private `/tmp`, and only the access listed here.
    Sandbox {
        #[serde(default)]
        network: bool,
        #[serde(default)]
        workspace: WorkspaceAccess,
        /// Absolute paths bound read-only at their real paths.
        #[serde(default)]
        readOnly: Vec<PathBuf>,
        /// Character devices under `/dev`.
        #[serde(default)]
        devices: Vec<PathBuf>,
    },
    /// A separate process with the Host user's privileges.
    Process {},
}
impl WorkerIsolation {
    pub fn kind(&self) -> ToolIsolation {
        match self {
            Self::Sandbox { .. } => ToolIsolation::Sandbox,
            Self::Process {} => ToolIsolation::Process,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkspaceAccess {
    #[default]
    None,
    Read,
    Write,
}

/// What the Host gives worker sandboxes: the pinned launcher of `execution` and
/// the paths no worker may see.
#[derive(Clone)]
pub struct WorkerSandbox {
    pub launcher: Executable,
    /// The Host data directory, the configured workspaces and the worktree root.
    pub protected: Vec<PathBuf>,
}

/// A checked sandbox: canonical paths, ready to build commands from.
pub(super) struct Plan {
    directory: PathBuf,
    network: bool,
    workspace: WorkspaceAccess,
    readOnly: Vec<PathBuf>,
    devices: Vec<PathBuf>,
}
impl Plan {
    pub(super) fn bindsWorkspace(&self) -> bool {
        self.workspace != WorkspaceAccess::None
    }
}

fn refused(config: &Program<'_>, field: &str, message: &str) -> Fault {
    Fault::new("worker.config", message)
        .param("worker", config.id)
        .param("field", field.to_string())
}

fn canonical(config: &Program<'_>, field: &str, path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err(refused(config, field, "Worker paths must be absolute"));
    }
    path.canonicalize()
        .map_err(|_| refused(config, field, "Worker path does not exist"))
}

/// The program a sandbox is built for, as its configuration names it.
pub(super) struct Program<'a> {
    pub id: &'a str,
    pub program: &'a Path,
    pub arguments: &'a [String],
    pub directory: &'a Path,
    pub isolation: &'a WorkerIsolation,
    pub hasSideEffect: bool,
}

/// Checks a worker's isolation against what the Host offers; a sandbox becomes a plan.
pub(super) fn plan(config: &Program<'_>, sandbox: Option<&WorkerSandbox>) -> Result<Option<Plan>> {
    let WorkerIsolation::Sandbox {
        network,
        workspace,
        readOnly,
        devices,
    } = config.isolation
    else {
        return Ok(None);
    };
    if std::env::consts::OS != "linux" {
        return Err(refused(
            config,
            "isolation",
            "A worker sandbox requires Linux",
        ));
    }
    let Some(sandbox) = sandbox else {
        return Err(refused(
            config,
            "isolation",
            "A worker sandbox requires execution to be configured",
        ));
    };
    if *workspace == WorkspaceAccess::Write && !config.hasSideEffect {
        return Err(refused(
            config,
            "isolation.workspace",
            "Workspace write access requires a capability with a side effect",
        ));
    }
    let directory = canonical(config, "directory", config.directory)?;
    let readOnly = readOnly
        .iter()
        .map(|path| canonical(config, "isolation.readOnly", path))
        .collect::<Result<Vec<_>>>()?;
    let protected = sandbox
        .protected
        .iter()
        .filter_map(|path| path.canonicalize().ok())
        .collect::<Vec<_>>();
    for (field, path) in std::iter::once(("directory", &directory))
        .chain(readOnly.iter().map(|path| ("isolation.readOnly", path)))
    {
        if protected
            .iter()
            .any(|kept| path.starts_with(kept) || kept.starts_with(path))
        {
            return Err(refused(
                config,
                field,
                "Worker path exposes the Host data directory, a secret file, a workspace or the worktree root",
            ));
        }
    }
    let devices = devices
        .iter()
        .map(|path| {
            use std::os::unix::fs::FileTypeExt;
            let device = canonical(config, "isolation.devices", path)?;
            let character = device
                .metadata()
                .is_ok_and(|metadata| metadata.file_type().is_char_device());
            if !device.starts_with("/dev") || !character {
                return Err(refused(
                    config,
                    "isolation.devices",
                    "Worker devices must be character devices under /dev",
                ));
            }
            Ok(device)
        })
        .collect::<Result<Vec<_>>>()?;
    let program = canonical(config, "program", config.program)?;
    let visible = SANDBOX_SYSTEM
        .iter()
        .filter_map(|system| Path::new(system).canonicalize().ok())
        .chain([directory.clone()])
        .chain(readOnly.iter().cloned())
        .any(|root| program.starts_with(root));
    if !visible {
        return Err(refused(
            config,
            "program",
            "Worker program is not visible inside its sandbox",
        ));
    }
    Ok(Some(Plan {
        directory,
        network: *network,
        workspace: *workspace,
        readOnly,
        devices,
    }))
}

/// The bubblewrap command that runs `config`'s program under `plan`.
pub(super) fn command(
    config: &Program<'_>,
    plan: &Plan,
    launcher: &Executable,
    digests: &Digests,
    workspace: &Workspace,
) -> Result<Sandboxed> {
    verify(launcher, digests)?;
    let mut command = tokio::process::Command::new(&launcher.path);
    command.args(["--unshare-all"]);
    if plan.network {
        command.arg("--share-net");
    }
    command.args([
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
    ]);
    for directory in SANDBOX_SYSTEM {
        if Path::new(directory).exists() {
            command.args(["--ro-bind", directory, directory]);
        }
    }
    if plan.network {
        for file in NETWORK_FILES {
            if Path::new(file).exists() {
                command.args(["--ro-bind", file, file]);
            }
        }
    }
    // The private /tmp comes first so that bound paths under /tmp stay visible.
    command.args([
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--size",
        &SANDBOX_TEMPORARY_BYTES.to_string(),
        "--tmpfs",
        "/tmp",
    ]);
    for device in &plan.devices {
        command.arg("--dev-bind").arg(device).arg(device);
    }
    command
        .arg("--ro-bind")
        .arg(&plan.directory)
        .arg(&plan.directory);
    for path in &plan.readOnly {
        command.arg("--ro-bind").arg(path).arg(path);
    }
    let mut passed = Vec::new();
    if plan.bindsWorkspace() {
        let descriptor =
            OwnedFd::from(workspace.directory.try_clone().map_err(|_| {
                Fault::new("worker.workspace", "Workspace descriptor is unavailable")
            })?);
        let option = if plan.workspace == WorkspaceAccess::Write {
            "--bind-fd"
        } else {
            "--ro-bind-fd"
        };
        command
            .arg(option)
            .arg(descriptor.as_raw_fd().to_string())
            .arg(SANDBOX_WORKSPACE);
        passed.push(descriptor);
    }
    for (key, value) in [
        ("PATH", "/usr/bin:/bin"),
        ("LANG", "C.UTF-8"),
        ("HOME", "/tmp"),
    ] {
        command.args(["--setenv", key, value]);
    }
    command
        .arg("--chdir")
        .arg(&plan.directory)
        .arg("--")
        .arg(config.program)
        .args(config.arguments)
        .env_clear();
    Ok(Sandboxed { command, passed })
}
