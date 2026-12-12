//! Git worktrees as Session directories.
//!
//! A worktree's `.git` file names its administrative directory inside the base
//! repository's git directory by absolute path, so a worktree Session's sandboxes
//! also bind that git directory. The `.git` entry lies inside the base workspace,
//! which other Sessions' commands can change, so it is never bound by path: it is
//! opened without following links, checked against the identity recorded when the
//! worktree was created, and passed to the sandbox as a descriptor.
//!
//! Git that the Host runs for worktrees runs in the same sandbox as commands, so
//! hooks, filters and configured programs of a repository never run with Host
//! privileges.
use crate::Execution::{Digests, Executable, Verify};
use ArmillaryServerPorts::{Fault, Result};
use rustix::fs::{Mode, OFlags};
use rustix::io::FdFlags;
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::AsyncReadExt;

/// Sandboxes start one at a time: a descriptor passed to one sandbox is
/// inheritable only while that sandbox starts, so no other sandbox receives it.
static SandboxSpawn: Mutex<()> = Mutex::new(());
const GitSeconds: u64 = 60;
const GitOutputBytes: u64 = 1_048_576;

fn Missing() -> Fault {
    Fault::New(
        "Worktree.Missing",
        "The base repository's git directory is missing or was replaced",
    )
}
fn GitFault(Message: impl Into<String>) -> Fault {
    Fault::New("Worktree.Git", Message.into())
}

/// The git directory of a worktree's base repository, as it was when the worktree
/// was created.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitDirectory {
    pub Path: PathBuf,
    pub Device: u64,
    pub Inode: u64,
}
impl GitDirectory {
    /// Identifies `<base>/.git`, which must be a directory and not a link.
    pub fn Identify(Base: &Path) -> Result<Self> {
        let Path = Base.join(".git");
        let Opened = Open(&Path)?;
        let Stat = rustix::fs::fstat(&Opened).map_err(|_| Missing())?;
        Ok(Self {
            Path,
            Device: Stat.st_dev,
            Inode: Stat.st_ino,
        })
    }
    /// Opens the directory without following a link at its last component and
    /// checks that it is the recorded one.
    pub fn Open(&self) -> Result<OwnedFd> {
        let Opened = Open(&self.Path)?;
        let Stat = rustix::fs::fstat(&Opened).map_err(|_| Missing())?;
        if Stat.st_dev != self.Device || Stat.st_ino != self.Inode {
            return Err(Missing());
        }
        Ok(Opened)
    }
}
fn Open(Path: &Path) -> Result<OwnedFd> {
    rustix::fs::open(
        Path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| Missing())
}

/// A sandbox command with the descriptors it binds.
pub(crate) struct Sandboxed {
    pub Command: tokio::process::Command,
    pub Passed: Vec<OwnedFd>,
}
impl Sandboxed {
    /// Starts the sandbox; its descriptors are inheritable only while it starts.
    pub fn Spawn(&mut self) -> Result<tokio::process::Child> {
        let Started = Exclusively(|| {
            for Descriptor in &self.Passed {
                Inheritable(Descriptor, true)?;
            }
            let Child = self.Command.spawn();
            for Descriptor in &self.Passed {
                Inheritable(Descriptor, false)?;
            }
            Ok(Child)
        })?;
        // The descriptors are now the child's; the parent's copies are not needed.
        self.Passed.clear();
        Started.map_err(|_| Fault::New("Exec.Spawn", "Could not start the sandbox"))
    }
}
/// Starts a standard-library `command` that binds `passed`, which are
/// inheritable only while it starts.
pub(crate) fn SpawnPassing(
    Command: &mut std::process::Command,
    Passed: &[OwnedFd],
) -> Result<std::io::Result<std::process::Child>> {
    Exclusively(|| {
        for Descriptor in Passed {
            Inheritable(Descriptor, true)?;
        }
        let Child = Command.spawn();
        for Descriptor in Passed {
            Inheritable(Descriptor, false)?;
        }
        Ok(Child)
    })
}
/// Runs `start` while no sandbox can start, for any process the Host starts that
/// must not inherit a sandbox's descriptor.
pub(crate) fn Exclusively<T>(Start: impl FnOnce() -> Result<T>) -> Result<T> {
    let _Guard = match SandboxSpawn.lock() {
        Ok(Guard) => Guard,
        // A panic while spawning leaves no descriptor inheritable that matters here:
        // the next start sets and clears its own.
        Err(Poisoned) => Poisoned.into_inner(),
    };
    Start()
}
fn Inheritable(Descriptor: &OwnedFd, Value: bool) -> Result<()> {
    let Flags = if Value {
        FdFlags::empty()
    } else {
        FdFlags::CLOEXEC
    };
    rustix::io::fcntl_setfd(Descriptor, Flags)
        .map_err(|_| Fault::New("Exec.Spawn", "Could not pass a descriptor to the sandbox"))
}
/// Binds `directory` read-write at its recorded path inside a sandbox, after the
/// sandbox's private `/tmp`, from a verified descriptor.
pub(crate) fn BindGitDirectory(Sandboxed: &mut Sandboxed, Directory: &GitDirectory) -> Result<()> {
    let Opened = Directory.Open()?;
    Sandboxed
        .Command
        .arg("--bind-fd")
        .arg(Opened.as_raw_fd().to_string())
        .arg(&Directory.Path);
    Sandboxed.Passed.push(Opened);
    Ok(())
}

/// Counts of work a removal would discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeChanges {
    pub Files: u64,
    pub Commits: u64,
}

/// What git reported for a worktree that was added.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddedWorktree {
    pub BaseCommit: String,
    /// The worktree's administrative directory inside the base git directory.
    pub AdminDirectory: PathBuf,
}

/// Git for worktrees, run by the Host inside the command sandbox.
pub struct WorktreeGit {
    Launcher: Executable,
    Git: Executable,
    Digests: Digests,
}
impl WorktreeGit {
    pub fn New(Launcher: Executable, Git: Executable) -> Result<Self> {
        let Digests = Digests::default();
        Verify(&Launcher, &Digests)?;
        Verify(&Git, &Digests)?;
        Ok(Self {
            Launcher,
            Git,
            Digests,
        })
    }
    /// Runs git with only `binds` (absolute paths, read-write) besides the system
    /// directories, and returns its standard output.
    async fn Run(&self, Binds: &[&Path], Arguments: &[OsString]) -> Result<String> {
        Verify(&self.Launcher, &self.Digests)?;
        Verify(&self.Git, &self.Digests)?;
        let mut Command = tokio::process::Command::new(&self.Launcher.Path);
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
        // The private /tmp comes first so that bound paths under /tmp stay visible.
        Command.args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]);
        for Bind in Binds {
            Command.arg("--bind").arg(Bind).arg(Bind);
        }
        for (Key, Value) in [
            ("HOME", "/tmp"),
            ("PATH", "/usr/bin:/bin"),
            ("LANG", "C.UTF-8"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_TERMINAL_PROMPT", "0"),
        ] {
            Command.args(["--setenv", Key, Value]);
        }
        Command
            .arg("--chdir")
            .arg("/")
            .arg("--")
            .arg(&self.Git.Path)
            .args(Arguments)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        let mut Sandboxed = Sandboxed {
            Command,
            Passed: vec![],
        };
        let mut Child = Sandboxed.Spawn()?;
        let Stdout = Child
            .stdout
            .take()
            .ok_or_else(|| GitFault("git has no output"))?;
        let Stderr = Child
            .stderr
            .take()
            .ok_or_else(|| GitFault("git has no output"))?;
        let Finished = tokio::time::timeout(Duration::from_secs(GitSeconds), async {
            let mut Out = Vec::new();
            let mut Failure = Vec::new();
            let mut Stdout = Stdout.take(GitOutputBytes);
            let mut Stderr = Stderr.take(GitOutputBytes);
            let (Read, ReadError, Status) = tokio::join!(
                Stdout.read_to_end(&mut Out),
                Stderr.read_to_end(&mut Failure),
                Child.wait()
            );
            Ok::<_, std::io::Error>((Read.map(|_| Out)?, ReadError.map(|_| Failure)?, Status?))
        })
        .await
        .map_err(|_| GitFault("git exceeded its time budget"))?
        .map_err(|Error| GitFault(Error.to_string()))?;
        let (Out, Failure, Status) = Finished;
        if !Status.success() {
            let Text = String::from_utf8_lossy(&Failure);
            let Tail: String = Text
                .chars()
                .rev()
                .take(2000)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            return Err(GitFault(format!("git failed: {}", Tail.trim())));
        }
        String::from_utf8(Out).map_err(|_| GitFault("git output is not UTF-8"))
    }
    /// The commit `HEAD` names in the base repository.
    pub async fn Head(&self, Base: &Path) -> Result<String> {
        let Git = Base.join(".git");
        let Out = self
            .Run(
                &[Base],
                &[
                    GitDirectory(&Git),
                    WorkTree(Base),
                    "rev-parse".into(),
                    "--verify".into(),
                    "HEAD^{commit}".into(),
                ],
            )
            .await
            .map_err(|_| {
                Fault::New(
                    "Worktree.NotRepository",
                    "The workspace's repository has no commit to start a worktree from",
                )
            })?;
        Commit(Out.trim())
    }
    /// Whether the base repository has a local branch `branch`.
    pub async fn HasBranch(&self, Base: &Path, Branch: &str) -> Result<bool> {
        let Git = Base.join(".git");
        let Out = self
            .Run(
                &[Base],
                &[
                    GitDirectory(&Git),
                    "for-each-ref".into(),
                    "--format=%(refname)".into(),
                    format!("refs/heads/{Branch}").into(),
                ],
            )
            .await?;
        Ok(!Out.trim().is_empty())
    }
    /// Adds a worktree at `path` on the new branch `branch` from `baseCommit`.
    /// `root` is the directory that will contain `path`.
    pub async fn Add(
        &self,
        Base: &Path,
        Root: &Path,
        Path: &Path,
        Branch: &str,
        BaseCommit: &str,
    ) -> Result<AddedWorktree> {
        let Git = Base.join(".git");
        self.Run(
            &[Base, Root],
            &[
                GitDirectory(&Git),
                WorkTree(Base),
                "worktree".into(),
                "add".into(),
                "--quiet".into(),
                "-b".into(),
                Branch.into(),
                Path.into(),
                BaseCommit.into(),
            ],
        )
        .await?;
        let Link = std::fs::read_to_string(Path.join(".git"))
            .map_err(|_| GitFault("The new worktree has no git link"))?;
        let AdminDirectory = PathBuf::from(
            Link.strip_prefix("gitdir: ")
                .map(str::trim_end)
                .ok_or_else(|| GitFault("The new worktree's git link is malformed"))?,
        );
        if AdminDirectory.parent() != Some(&Git.join("worktrees")) {
            return Err(GitFault(
                "The new worktree's git directory is not inside the base repository",
            ));
        }
        Ok(AddedWorktree {
            BaseCommit: BaseCommit.into(),
            AdminDirectory,
        })
    }
    /// Uncommitted files and commits on `branch` that no other local branch
    /// reaches, or `None` when git cannot tell.
    pub async fn Changes(
        &self,
        Base: &Path,
        Root: &Path,
        Path: &Path,
        AdminDirectory: &Path,
        Branch: &str,
    ) -> Option<WorktreeChanges> {
        let Git = Base.join(".git");
        let Status = self
            .Run(
                &[Base, Root],
                &[
                    GitDirectory(AdminDirectory),
                    WorkTree(Path),
                    "status".into(),
                    "--porcelain=v1".into(),
                    "-z".into(),
                    "--untracked-files=all".into(),
                ],
            )
            .await
            .ok()?;
        let Commits = self
            .Run(
                &[Base],
                &[
                    GitDirectory(&Git),
                    "rev-list".into(),
                    "--count".into(),
                    format!("refs/heads/{Branch}").into(),
                    "--not".into(),
                    format!("--exclude={Branch}").into(),
                    "--branches".into(),
                ],
            )
            .await
            .ok()?;
        Some(WorktreeChanges {
            Files: StatusEntries(&Status),
            Commits: Commits.trim().parse().ok()?,
        })
    }
    /// Removes the worktree at `path` (also when its directory is gone) and its
    /// branch.
    pub async fn Remove(&self, Base: &Path, Root: &Path, Path: &Path, Branch: &str) -> Result<()> {
        let Git = Base.join(".git");
        if Path.exists() {
            self.Run(
                &[Base, Root],
                &[
                    GitDirectory(&Git),
                    WorkTree(Base),
                    "worktree".into(),
                    "remove".into(),
                    "--force".into(),
                    "--force".into(),
                    Path.into(),
                ],
            )
            .await?;
        } else {
            self.Run(
                &[Base],
                &[
                    GitDirectory(&Git),
                    WorkTree(Base),
                    "worktree".into(),
                    "prune".into(),
                ],
            )
            .await?;
        }
        if self.HasBranch(Base, Branch).await? {
            self.Run(
                &[Base],
                &[
                    GitDirectory(&Git),
                    "branch".into(),
                    "--quiet".into(),
                    "-D".into(),
                    Branch.into(),
                ],
            )
            .await?;
        }
        Ok(())
    }
}
fn GitDirectory(Path: &Path) -> OsString {
    let mut Argument = OsString::from("--git-dir=");
    Argument.push(Path);
    Argument
}
fn WorkTree(Path: &Path) -> OsString {
    let mut Argument = OsString::from("--work-tree=");
    Argument.push(Path);
    Argument
}
fn Commit(Text: &str) -> Result<String> {
    if (Text.len() == 40 || Text.len() == 64)
        && Text
            .bytes()
            .all(|Byte| Byte.is_ascii_digit() || (b'a'..=b'f').contains(&Byte))
    {
        Ok(Text.into())
    } else {
        Err(GitFault("git returned an unexpected commit"))
    }
}
/// Entries of `git status --porcelain=v1 -z`: a rename or copy carries its
/// source path as an extra field.
fn StatusEntries(Text: &str) -> u64 {
    let mut Fields = Text.split('\0').filter(|Field| !Field.is_empty());
    let mut Count = 0;
    while let Some(Entry) = Fields.next() {
        Count += 1;
        if Entry.starts_with('R') || Entry.starts_with('C') {
            Fields.next();
        }
    }
    Count
}

#[cfg(test)]
mod Tests;
