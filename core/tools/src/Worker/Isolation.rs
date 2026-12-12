//! How a capability worker is isolated: an OS sandbox that holds only what its
//! configuration grants, or a separate process with the Host user's privileges.
use crate::Execution::{Digests, Executable, Verify};
use crate::Worktree::Sandboxed;
use crate::{SandboxSystem, Workspace};
use ArmillaryProtocol::ToolIsolation;
use ArmillaryServerPorts::{Fault, Result};
use serde::{Deserialize, Serialize};
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};

/// Bytes of the private `/tmp` of a worker sandbox.
const SandboxTemporaryBytes: u64 = 256 * 1024 * 1024;
/// Where a granted workspace appears inside a worker sandbox.
pub const SandboxWorkspace: &str = "/workspace";
/// Host files a worker with network access needs for names and TLS.
const NetworkFiles: [&str; 5] = [
    "/etc/resolv.conf",
    "/etc/hosts",
    "/etc/nsswitch.conf",
    "/etc/ssl",
    "/etc/ca-certificates",
];

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "Kind", deny_unknown_fields)]
pub enum WorkerIsolation {
    /// Bubblewrap with read-only system directories, the worker's own directory
    /// read-only, a private `/tmp`, and only the access listed here.
    Sandbox {
        #[serde(default)]
        Network: bool,
        #[serde(default)]
        Workspace: WorkspaceAccess,
        /// Absolute paths bound read-only at their real paths.
        #[serde(default)]
        ReadOnly: Vec<PathBuf>,
        /// Character devices under `/dev`.
        #[serde(default)]
        Devices: Vec<PathBuf>,
    },
    /// A separate process with the Host user's privileges.
    Process {},
}
impl WorkerIsolation {
    pub fn Kind(&self) -> ToolIsolation {
        match self {
            Self::Sandbox { .. } => ToolIsolation::Sandbox,
            Self::Process {} => ToolIsolation::Process,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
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
    pub Launcher: Executable,
    /// The Host data directory, the configured workspaces and the worktree root.
    pub Protected: Vec<PathBuf>,
}

/// A checked sandbox: canonical paths, ready to build commands from.
pub(super) struct Plan {
    Directory: PathBuf,
    Network: bool,
    Workspace: WorkspaceAccess,
    ReadOnly: Vec<PathBuf>,
    Devices: Vec<PathBuf>,
}
impl Plan {
    pub(super) fn BindsWorkspace(&self) -> bool {
        self.Workspace != WorkspaceAccess::None
    }
}

fn Refused(Config: &Program<'_>, Field: &str, Message: &str) -> Fault {
    Fault::New("Worker.Config", Message)
        .Param("Worker", Config.Id)
        .Param("Field", Field.to_string())
}

fn Canonical(Config: &Program<'_>, Field: &str, Path: &Path) -> Result<PathBuf> {
    if !Path.is_absolute() {
        return Err(Refused(Config, Field, "Worker paths must be absolute"));
    }
    Path.canonicalize()
        .map_err(|_| Refused(Config, Field, "Worker path does not exist"))
}

/// The program a sandbox is built for, as its configuration names it.
pub(super) struct Program<'a> {
    pub Id: &'a str,
    pub Program: &'a Path,
    pub Arguments: &'a [String],
    pub Directory: &'a Path,
    pub Isolation: &'a WorkerIsolation,
    pub HasSideEffect: bool,
}

/// Checks a worker's isolation against what the Host offers; a sandbox becomes a plan.
pub(super) fn Plan(Config: &Program<'_>, Sandbox: Option<&WorkerSandbox>) -> Result<Option<Plan>> {
    let WorkerIsolation::Sandbox {
        Network,
        Workspace,
        ReadOnly,
        Devices,
    } = Config.Isolation
    else {
        return Ok(None);
    };
    if std::env::consts::OS != "linux" {
        return Err(Refused(
            Config,
            "isolation",
            "A worker sandbox requires Linux",
        ));
    }
    let Some(Sandbox) = Sandbox else {
        return Err(Refused(
            Config,
            "isolation",
            "A worker sandbox requires execution to be configured",
        ));
    };
    if *Workspace == WorkspaceAccess::Write && !Config.HasSideEffect {
        return Err(Refused(
            Config,
            "Isolation.Workspace",
            "Workspace write access requires a capability with a side effect",
        ));
    }
    let Directory = Canonical(Config, "directory", Config.Directory)?;
    let ReadOnly = ReadOnly
        .iter()
        .map(|Path| Canonical(Config, "Isolation.ReadOnly", Path))
        .collect::<Result<Vec<_>>>()?;
    let Protected = Sandbox
        .Protected
        .iter()
        .filter_map(|Path| Path.canonicalize().ok())
        .collect::<Vec<_>>();
    for (Field, Path) in std::iter::once(("directory", &Directory))
        .chain(ReadOnly.iter().map(|Path| ("Isolation.ReadOnly", Path)))
    {
        if Protected
            .iter()
            .any(|Kept| Path.starts_with(Kept) || Kept.starts_with(Path))
        {
            return Err(Refused(
                Config,
                Field,
                "Worker path exposes the Host data directory, a secret file, a workspace or the worktree root",
            ));
        }
    }
    let Devices = Devices
        .iter()
        .map(|Path| {
            use std::os::unix::fs::FileTypeExt;
            let Device = Canonical(Config, "Isolation.Devices", Path)?;
            let Character = Device
                .metadata()
                .is_ok_and(|Metadata| Metadata.file_type().is_char_device());
            if !Device.starts_with("/dev") || !Character {
                return Err(Refused(
                    Config,
                    "Isolation.Devices",
                    "Worker devices must be character devices under /dev",
                ));
            }
            Ok(Device)
        })
        .collect::<Result<Vec<_>>>()?;
    let Program = Canonical(Config, "program", Config.Program)?;
    let Visible = SandboxSystem
        .iter()
        .filter_map(|System| Path::new(System).canonicalize().ok())
        .chain([Directory.clone()])
        .chain(ReadOnly.iter().cloned())
        .any(|Root| Program.starts_with(Root));
    if !Visible {
        return Err(Refused(
            Config,
            "program",
            "Worker program is not visible inside its sandbox",
        ));
    }
    Ok(Some(Plan {
        Directory,
        Network: *Network,
        Workspace: *Workspace,
        ReadOnly,
        Devices,
    }))
}

/// The bubblewrap command that runs `config`'s program under `plan`, with the
/// Workspace the plan binds where the Host has it.
pub(super) fn Command(
    Config: &Program<'_>,
    Plan: &Plan,
    Launcher: &Executable,
    Digests: &Digests,
    Workspace: Option<&Workspace>,
) -> Result<Sandboxed> {
    Verify(Launcher, Digests)?;
    let mut Command = tokio::process::Command::new(&Launcher.Path);
    Command.args(["--unshare-all"]);
    if Plan.Network {
        Command.arg("--share-net");
    }
    Command.args([
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
    ]);
    for Directory in SandboxSystem {
        if Path::new(Directory).exists() {
            Command.args(["--ro-bind", Directory, Directory]);
        }
    }
    if Plan.Network {
        for File in NetworkFiles {
            if Path::new(File).exists() {
                Command.args(["--ro-bind", File, File]);
            }
        }
    }
    // The private /tmp comes first so that bound paths under /tmp stay visible.
    Command.args([
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--size",
        &SandboxTemporaryBytes.to_string(),
        "--tmpfs",
        "/tmp",
    ]);
    for Device in &Plan.Devices {
        Command.arg("--dev-bind").arg(Device).arg(Device);
    }
    Command
        .arg("--ro-bind")
        .arg(&Plan.Directory)
        .arg(&Plan.Directory);
    for Path in &Plan.ReadOnly {
        Command.arg("--ro-bind").arg(Path).arg(Path);
    }
    let mut Passed = Vec::new();
    if let Some(Workspace) = Workspace
        && Plan.BindsWorkspace()
    {
        let Descriptor =
            OwnedFd::from(Workspace.Directory.try_clone().map_err(|_| {
                Fault::New("Worker.Workspace", "Workspace descriptor is unavailable")
            })?);
        let Option = if Plan.Workspace == WorkspaceAccess::Write {
            "--bind-fd"
        } else {
            "--ro-bind-fd"
        };
        Command
            .arg(Option)
            .arg(Descriptor.as_raw_fd().to_string())
            .arg(SandboxWorkspace);
        Passed.push(Descriptor);
    }
    for (Key, Value) in [
        ("PATH", "/usr/bin:/bin"),
        ("LANG", "C.UTF-8"),
        ("HOME", "/tmp"),
    ] {
        Command.args(["--setenv", Key, Value]);
    }
    Command
        .arg("--chdir")
        .arg(&Plan.Directory)
        .arg("--")
        .arg(Config.Program)
        .args(Config.Arguments)
        .env_clear();
    Ok(Sandboxed { Command, Passed })
}
