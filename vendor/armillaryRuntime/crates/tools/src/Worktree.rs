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
use crate::Execution::{Digests, Executable, verify};
use ArmillaryCore::{Fault, Result};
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
static SANDBOX_SPAWN: Mutex<()> = Mutex::new(());
const GIT_SECONDS: u64 = 60;
const GIT_OUTPUT_BYTES: u64 = 1_048_576;

fn missing() -> Fault {
    Fault::new(
        "worktree.missing",
        "The base repository's git directory is missing or was replaced",
    )
}
fn gitFault(message: impl Into<String>) -> Fault {
    Fault::new("worktree.git", message.into())
}

/// The git directory of a worktree's base repository, as it was when the worktree
/// was created.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GitDirectory {
    pub path: PathBuf,
    pub device: u64,
    pub inode: u64,
}
impl GitDirectory {
    /// Identifies `<base>/.git`, which must be a directory and not a link.
    pub fn identify(base: &Path) -> Result<Self> {
        let path = base.join(".git");
        let opened = open(&path)?;
        let stat = rustix::fs::fstat(&opened).map_err(|_| missing())?;
        Ok(Self {
            path,
            device: stat.st_dev,
            inode: stat.st_ino,
        })
    }
    /// Opens the directory without following a link at its last component and
    /// checks that it is the recorded one.
    pub fn open(&self) -> Result<OwnedFd> {
        let opened = open(&self.path)?;
        let stat = rustix::fs::fstat(&opened).map_err(|_| missing())?;
        if stat.st_dev != self.device || stat.st_ino != self.inode {
            return Err(missing());
        }
        Ok(opened)
    }
}
fn open(path: &Path) -> Result<OwnedFd> {
    rustix::fs::open(
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| missing())
}

/// A sandbox command with the descriptors it binds.
pub(crate) struct Sandboxed {
    pub command: tokio::process::Command,
    pub passed: Vec<OwnedFd>,
}
impl Sandboxed {
    /// Starts the sandbox; its descriptors are inheritable only while it starts.
    pub fn spawn(&mut self) -> Result<tokio::process::Child> {
        let started = exclusively(|| {
            for descriptor in &self.passed {
                inheritable(descriptor, true)?;
            }
            let child = self.command.spawn();
            for descriptor in &self.passed {
                inheritable(descriptor, false)?;
            }
            Ok(child)
        })?;
        // The descriptors are now the child's; the parent's copies are not needed.
        self.passed.clear();
        started.map_err(|_| Fault::new("exec.spawn", "Could not start the sandbox"))
    }
}
/// Starts a standard-library `command` that binds `passed`, which are
/// inheritable only while it starts.
pub(crate) fn spawnPassing(
    command: &mut std::process::Command,
    passed: &[OwnedFd],
) -> Result<std::io::Result<std::process::Child>> {
    exclusively(|| {
        for descriptor in passed {
            inheritable(descriptor, true)?;
        }
        let child = command.spawn();
        for descriptor in passed {
            inheritable(descriptor, false)?;
        }
        Ok(child)
    })
}
/// Runs `start` while no sandbox can start, for any process the Host starts that
/// must not inherit a sandbox's descriptor.
pub(crate) fn exclusively<T>(start: impl FnOnce() -> Result<T>) -> Result<T> {
    let _guard = match SANDBOX_SPAWN.lock() {
        Ok(guard) => guard,
        // A panic while spawning leaves no descriptor inheritable that matters here:
        // the next start sets and clears its own.
        Err(poisoned) => poisoned.into_inner(),
    };
    start()
}
fn inheritable(descriptor: &OwnedFd, value: bool) -> Result<()> {
    let flags = if value {
        FdFlags::empty()
    } else {
        FdFlags::CLOEXEC
    };
    rustix::io::fcntl_setfd(descriptor, flags)
        .map_err(|_| Fault::new("exec.spawn", "Could not pass a descriptor to the sandbox"))
}
/// Binds `directory` read-write at its recorded path inside a sandbox, after the
/// sandbox's private `/tmp`, from a verified descriptor.
pub(crate) fn bindGitDirectory(sandboxed: &mut Sandboxed, directory: &GitDirectory) -> Result<()> {
    let opened = directory.open()?;
    sandboxed
        .command
        .arg("--bind-fd")
        .arg(opened.as_raw_fd().to_string())
        .arg(&directory.path);
    sandboxed.passed.push(opened);
    Ok(())
}

/// Counts of work a removal would discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeChanges {
    pub files: u64,
    pub commits: u64,
}

/// What git reported for a worktree that was added.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddedWorktree {
    pub baseCommit: String,
    /// The worktree's administrative directory inside the base git directory.
    pub adminDirectory: PathBuf,
}

/// Git for worktrees, run by the Host inside the command sandbox.
pub struct WorktreeGit {
    launcher: Executable,
    git: Executable,
    digests: Digests,
}
impl WorktreeGit {
    pub fn new(launcher: Executable, git: Executable) -> Result<Self> {
        let digests = Digests::default();
        verify(&launcher, &digests)?;
        verify(&git, &digests)?;
        Ok(Self {
            launcher,
            git,
            digests,
        })
    }
    /// Runs git with only `binds` (absolute paths, read-write) besides the system
    /// directories, and returns its standard output.
    async fn run(&self, binds: &[&Path], arguments: &[OsString]) -> Result<String> {
        verify(&self.launcher, &self.digests)?;
        verify(&self.git, &self.digests)?;
        let mut command = tokio::process::Command::new(&self.launcher.path);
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
        // The private /tmp comes first so that bound paths under /tmp stay visible.
        command.args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]);
        for bind in binds {
            command.arg("--bind").arg(bind).arg(bind);
        }
        for (key, value) in [
            ("HOME", "/tmp"),
            ("PATH", "/usr/bin:/bin"),
            ("LANG", "C.UTF-8"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_TERMINAL_PROMPT", "0"),
        ] {
            command.args(["--setenv", key, value]);
        }
        command
            .arg("--chdir")
            .arg("/")
            .arg("--")
            .arg(&self.git.path)
            .args(arguments)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        let mut sandboxed = Sandboxed {
            command,
            passed: vec![],
        };
        let mut child = sandboxed.spawn()?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| gitFault("git has no output"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| gitFault("git has no output"))?;
        let finished = tokio::time::timeout(Duration::from_secs(GIT_SECONDS), async {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut stdout = stdout.take(GIT_OUTPUT_BYTES);
            let mut stderr = stderr.take(GIT_OUTPUT_BYTES);
            let (read, readError, status) = tokio::join!(
                stdout.read_to_end(&mut out),
                stderr.read_to_end(&mut err),
                child.wait()
            );
            Ok::<_, std::io::Error>((read.map(|_| out)?, readError.map(|_| err)?, status?))
        })
        .await
        .map_err(|_| gitFault("git exceeded its time budget"))?
        .map_err(|error| gitFault(error.to_string()))?;
        let (out, err, status) = finished;
        if !status.success() {
            let text = String::from_utf8_lossy(&err);
            let tail: String = text
                .chars()
                .rev()
                .take(2000)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            return Err(gitFault(format!("git failed: {}", tail.trim())));
        }
        String::from_utf8(out).map_err(|_| gitFault("git output is not UTF-8"))
    }
    /// The commit `HEAD` names in the base repository.
    pub async fn head(&self, base: &Path) -> Result<String> {
        let git = base.join(".git");
        let out = self
            .run(
                &[base],
                &[
                    gitDirectory(&git),
                    workTree(base),
                    "rev-parse".into(),
                    "--verify".into(),
                    "HEAD^{commit}".into(),
                ],
            )
            .await
            .map_err(|_| {
                Fault::new(
                    "worktree.notRepository",
                    "The workspace's repository has no commit to start a worktree from",
                )
            })?;
        commit(out.trim())
    }
    /// Whether the base repository has a local branch `branch`.
    pub async fn hasBranch(&self, base: &Path, branch: &str) -> Result<bool> {
        let git = base.join(".git");
        let out = self
            .run(
                &[base],
                &[
                    gitDirectory(&git),
                    "for-each-ref".into(),
                    "--format=%(refname)".into(),
                    format!("refs/heads/{branch}").into(),
                ],
            )
            .await?;
        Ok(!out.trim().is_empty())
    }
    /// Adds a worktree at `path` on the new branch `branch` from `baseCommit`.
    /// `root` is the directory that will contain `path`.
    pub async fn add(
        &self,
        base: &Path,
        root: &Path,
        path: &Path,
        branch: &str,
        baseCommit: &str,
    ) -> Result<AddedWorktree> {
        let git = base.join(".git");
        self.run(
            &[base, root],
            &[
                gitDirectory(&git),
                workTree(base),
                "worktree".into(),
                "add".into(),
                "--quiet".into(),
                "-b".into(),
                branch.into(),
                path.into(),
                baseCommit.into(),
            ],
        )
        .await?;
        let link = std::fs::read_to_string(path.join(".git"))
            .map_err(|_| gitFault("The new worktree has no git link"))?;
        let adminDirectory = PathBuf::from(
            link.strip_prefix("gitdir: ")
                .map(str::trim_end)
                .ok_or_else(|| gitFault("The new worktree's git link is malformed"))?,
        );
        if adminDirectory.parent() != Some(&git.join("worktrees")) {
            return Err(gitFault(
                "The new worktree's git directory is not inside the base repository",
            ));
        }
        Ok(AddedWorktree {
            baseCommit: baseCommit.into(),
            adminDirectory,
        })
    }
    /// Uncommitted files and commits on `branch` that no other local branch
    /// reaches, or `None` when git cannot tell.
    pub async fn changes(
        &self,
        base: &Path,
        root: &Path,
        path: &Path,
        adminDirectory: &Path,
        branch: &str,
    ) -> Option<WorktreeChanges> {
        let git = base.join(".git");
        let status = self
            .run(
                &[base, root],
                &[
                    gitDirectory(adminDirectory),
                    workTree(path),
                    "status".into(),
                    "--porcelain=v1".into(),
                    "-z".into(),
                    "--untracked-files=all".into(),
                ],
            )
            .await
            .ok()?;
        let commits = self
            .run(
                &[base],
                &[
                    gitDirectory(&git),
                    "rev-list".into(),
                    "--count".into(),
                    format!("refs/heads/{branch}").into(),
                    "--not".into(),
                    format!("--exclude={branch}").into(),
                    "--branches".into(),
                ],
            )
            .await
            .ok()?;
        Some(WorktreeChanges {
            files: statusEntries(&status),
            commits: commits.trim().parse().ok()?,
        })
    }
    /// Removes the worktree at `path` (also when its directory is gone) and its
    /// branch.
    pub async fn remove(&self, base: &Path, root: &Path, path: &Path, branch: &str) -> Result<()> {
        let git = base.join(".git");
        if path.exists() {
            self.run(
                &[base, root],
                &[
                    gitDirectory(&git),
                    workTree(base),
                    "worktree".into(),
                    "remove".into(),
                    "--force".into(),
                    "--force".into(),
                    path.into(),
                ],
            )
            .await?;
        } else {
            self.run(
                &[base],
                &[
                    gitDirectory(&git),
                    workTree(base),
                    "worktree".into(),
                    "prune".into(),
                ],
            )
            .await?;
        }
        if self.hasBranch(base, branch).await? {
            self.run(
                &[base],
                &[
                    gitDirectory(&git),
                    "branch".into(),
                    "--quiet".into(),
                    "-D".into(),
                    branch.into(),
                ],
            )
            .await?;
        }
        Ok(())
    }
}
fn gitDirectory(path: &Path) -> OsString {
    let mut argument = OsString::from("--git-dir=");
    argument.push(path);
    argument
}
fn workTree(path: &Path) -> OsString {
    let mut argument = OsString::from("--work-tree=");
    argument.push(path);
    argument
}
fn commit(text: &str) -> Result<String> {
    if (text.len() == 40 || text.len() == 64)
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(text.into())
    } else {
        Err(gitFault("git returned an unexpected commit"))
    }
}
/// Entries of `git status --porcelain=v1 -z`: a rename or copy carries its
/// source path as an extra field.
fn statusEntries(text: &str) -> u64 {
    let mut fields = text.split('\0').filter(|field| !field.is_empty());
    let mut count = 0;
    while let Some(entry) = fields.next() {
        count += 1;
        if entry.starts_with('R') || entry.starts_with('C') {
            fields.next();
        }
    }
    count
}

#[cfg(test)]
mod Tests;
