//! Git worktrees that Sessions take as their directory.
//!
//! A new Session names a worktree of its workspace. The Host adds it with the
//! sandboxed git on a new branch `armillary/<name>` from the base's `HEAD`, or
//! attaches a kept one that no open Session holds. Removal is explicit and
//! refuses to discard work unless asked to.
use crate::*;
use ArmillaryCore::Principals::Resource;
use ArmillaryProtocol::{
    SessionActivity, SessionMove, SessionView, SessionWorktreeRequest, WorktreeChanges,
    WorktreeList, WorktreeRemoval, WorktreeRemoveRequest, WorktreeState,
};
use ArmillaryStore::{NewWorktree, WorktreeRecord};
use ArmillaryTools::{GitDirectory, WorktreeGit};
use std::os::unix::fs::DirBuilderExt;

/// Worktrees whose change state one list computes.
const LIST_CHANGES: usize = 32;
const LIST_LIMIT: u32 = 100;

pub(crate) struct Worktrees {
    git: WorktreeGit,
    root: PathBuf,
    limit: u32,
    tools: Arc<Tools>,
}
fn unavailable(message: &str) -> Fault {
    Fault::new("worktree.unavailable", message)
}
fn missing() -> Fault {
    Fault::new(
        "worktree.missing",
        "The worktree directory is missing or was replaced",
    )
}
fn validName(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=48).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(byte))
}
/// `s-` and the first eight hex digits of the Session ID.
fn defaultName(session: &str) -> String {
    let digits: String = session
        .trim_start_matches("once-")
        .chars()
        .filter(char::is_ascii_hexdigit)
        .take(8)
        .collect::<String>()
        .to_ascii_lowercase();
    format!("s-{digits}")
}
fn gitDirectory(record: &WorktreeRecord) -> GitDirectory {
    GitDirectory {
        path: PathBuf::from(&record.gitDir),
        device: record.gitDevice,
        inode: record.gitInode,
    }
}

impl Worktrees {
    pub(crate) fn open(config: &HostConfig, tools: Arc<Tools>) -> Result<Option<Arc<Self>>> {
        let Some(worktrees) = &config.worktrees else {
            return Ok(None);
        };
        let execution = config
            .execution
            .as_ref()
            .ok_or_else(|| unavailable("Worktrees require execution configuration"))?;
        let invalid = |message: &str| Fault::new("worktree.config", message);
        let root = match &worktrees.root {
            Some(root) => root.clone(),
            None => config.dataDir.join("worktrees"),
        };
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root)
            .map_err(|error| invalid(&error.to_string()))?;
        let root = root
            .canonicalize()
            .map_err(|error| invalid(&error.to_string()))?;
        for workspace in tools.workspaces.values() {
            if root.starts_with(&workspace.path) || workspace.path.starts_with(&root) {
                return Err(invalid(
                    "The worktree root and the workspaces must not contain each other",
                ));
            }
        }
        Ok(Some(Arc::new(Self {
            git: WorktreeGit::new(execution.launcher.clone(), worktrees.git.clone())?,
            root,
            limit: worktrees.maxPerWorkspace,
            tools,
        })))
    }
    fn base(&self, workspace: &str) -> Result<PathBuf> {
        Ok(self
            .tools
            .workspaces
            .get(workspace)
            .ok_or_else(|| unavailable("The worktree's workspace is not configured"))?
            .path
            .clone())
    }
    /// The directory holding a workspace's worktrees.
    fn directory(&self, workspace: &str) -> Result<PathBuf> {
        if workspace.is_empty()
            || workspace == "."
            || workspace == ".."
            || workspace.contains('/')
            || workspace.contains('\0')
        {
            return Err(unavailable(
                "This workspace ID cannot name a worktree directory",
            ));
        }
        Ok(self.root.join(workspace))
    }
    /// Opens a recorded worktree and makes it the directory of Sessions that
    /// name it.
    fn register(&self, record: &WorktreeRecord) -> Result<()> {
        let identity = record.identity.ok_or_else(missing)?;
        let workspace = ArmillaryTools::Workspace::openWorktree(
            Path::new(&record.path),
            identity,
            gitDirectory(record),
        )?;
        self.tools.registerWorktree(&record.id, workspace)
    }
    async fn changes(&self, record: &WorktreeRecord) -> Option<WorktreeChanges> {
        let base = self.base(&record.workspaceId).ok()?;
        let directory = self.directory(&record.workspaceId).ok()?;
        let admin = record.adminDir.as_ref()?;
        let changes = self
            .git
            .changes(
                &base,
                &directory,
                Path::new(&record.path),
                Path::new(admin),
                &record.branch,
            )
            .await?;
        Some(WorktreeChanges {
            files: changes.files,
            commits: changes.commits,
        })
    }
    async fn remove(&self, record: &WorktreeRecord) -> Result<()> {
        self.tools.forgetWorktree(&record.id)?;
        let base = self.base(&record.workspaceId)?;
        let directory = self.directory(&record.workspaceId)?;
        // The base's git directory must still be the one the worktree belongs to.
        gitDirectory(record).open()?;
        self.git
            .remove(&base, &directory, Path::new(&record.path), &record.branch)
            .await
    }
}

impl Host {
    fn worktreeService(&self) -> Result<&Arc<Worktrees>> {
        self.worktrees
            .as_ref()
            .ok_or_else(|| unavailable("This Host does not manage worktrees"))
    }
    /// The worktree a new Session of `workspace` takes: a kept one of that name
    /// that no open Session holds, or a new one. Returns its ID.
    pub(crate) async fn sessionWorktree(
        &self,
        workspace: &str,
        session: &str,
        request: &SessionWorktreeRequest,
    ) -> Result<String> {
        let service = self.worktreeService()?;
        let name = match &request.name {
            Some(name) => name.clone(),
            None => defaultName(session),
        };
        if !validName(&name) {
            return Err(Fault::new("worktree.name", "Invalid worktree name").param("name", name));
        }
        if let Some(existing) = self.store.liveWorktree(workspace, &name).await? {
            if let Some(holder) = &existing.sessionId {
                return Err(
                    Fault::new("worktree.busy", "An open Session uses the worktree")
                        .param("sessionId", holder.as_str()),
                );
            }
            if existing.state != WorktreeState::Ready {
                return Err(Fault::new(
                    "worktree.state",
                    "The worktree is being created or removed",
                ));
            }
            service.register(&existing)?;
            return Ok(existing.id);
        }
        let base = service.base(workspace)?;
        let git = GitDirectory::identify(&base).map_err(|_| {
            if std::fs::symlink_metadata(base.join(".git")).is_err() {
                Fault::new(
                    "worktree.notRepository",
                    "The workspace is not the top level of a git repository",
                )
            } else {
                Fault::new(
                    "worktree.unsupportedRepository",
                    "The workspace's .git is not a directory: linked worktrees, submodules and links are not supported",
                )
            }
        })?;
        let directory = service.directory(workspace)?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)
            .map_err(|error| Fault::new("worktree.git", error.to_string()))?;
        let branch = format!("armillary/{name}");
        if service.git.hasBranch(&base, &branch).await? {
            return Err(Fault::new(
                "worktree.branchExists",
                "The repository already has this branch",
            )
            .param("branch", branch));
        }
        let baseCommit = service.git.head(&base).await?;
        let path = directory.join(&name);
        let record = self
            .store
            .beginWorktree(
                &NewWorktree {
                    id: id(),
                    workspaceId: workspace.into(),
                    name,
                    path: path.display().to_string(),
                    branch,
                    baseCommit,
                    gitDir: git.path.display().to_string(),
                    gitDevice: git.device,
                    gitInode: git.inode,
                },
                service.limit,
            )
            .await?;
        let added = async {
            let added = service
                .git
                .add(&base, &directory, &path, &record.branch, &record.baseCommit)
                .await?;
            let identity = ArmillaryTools::Workspace::open(&path)?.identity()?;
            self.store
                .recordWorktreeDirectory(
                    &record.id,
                    &added.adminDirectory.display().to_string(),
                    identity,
                )
                .await?;
            service.register(&self.store.worktree(&record.id).await?)
        }
        .await;
        if let Err(error) = added {
            self.failWorktree(&record, &error).await;
            return Err(error);
        }
        Ok(record.id)
    }
    /// Gives an idle Session the worktree it names, or its workspace. The
    /// worktree it leaves is kept.
    pub async fn moveSession(
        &self,
        caller: &Caller,
        session: &str,
        request: SessionMove,
    ) -> Result<SessionView> {
        ArmillaryProtocol::ValidateDocument("SessionMove", &json!(&request))
            .map_err(|_| Fault::new("request.invalid", "Invalid Session move"))?;
        let _command = self.sessions.lock(session).await;
        self.reach(caller, session).await?;
        let view = self.store.session(session).await?;
        if view.activity != SessionActivity::Idle {
            return Err(Fault::new(
                "session.busy",
                "Work of the Session is unfinished in its current directory",
            ));
        }
        let Some(request) = &request.worktree else {
            return match view.worktree {
                Some(_) => self.store.moveSession(session, None).await,
                None => Ok(view),
            };
        };
        if let (Some(held), Some(name)) = (&view.worktree, &request.name)
            && &held.name == name
        {
            return Ok(view);
        }
        let worktree = self
            .sessionWorktree(&view.workspaceId, session, request)
            .await?;
        let moved = self.store.moveSession(session, Some(&worktree)).await;
        if let Err(error) = &moved {
            self.abandonWorktree(&worktree, error).await;
        }
        moved
    }
    /// Undoes a worktree whose Session was not created: a new one is removed,
    /// a kept one stays as it was.
    pub(crate) async fn abandonWorktree(&self, id: &str, error: &Fault) {
        if let Ok(record) = self.store.worktree(id).await
            && record.state == WorktreeState::Creating
        {
            self.failWorktree(&record, error).await;
        }
    }
    /// Removes what git added for a worktree that could not be created and
    /// records why it failed.
    async fn failWorktree(&self, record: &WorktreeRecord, error: &Fault) {
        let mut reason = error.message.clone();
        if let Some(service) = &self.worktrees
            && let Err(cleanup) = service.remove(record).await
        {
            reason = format!("{reason}; cleanup: {}", cleanup.message);
        }
        if let Err(failed) = self
            .store
            .setWorktreeState(
                &record.id,
                &[WorktreeState::Creating],
                WorktreeState::Failed,
                Some(&reason),
            )
            .await
        {
            eprintln!(
                "worktree {}: could not record the failure: {}",
                record.id, failed.message
            );
        }
    }
    /// Worktrees of a workspace with their holding Session and, for ready
    /// ones, what removing them would discard.
    pub async fn worktrees(&self, caller: &Caller, workspace: &str) -> Result<WorktreeList> {
        caller.require(Resource::Workspaces, workspace, || {
            Fault::new("workspace.notFound", "Workspace does not exist")
                .param("workspace", workspace)
        })?;
        let service = self.worktreeService()?;
        let mut items = vec![];
        let mut computed = 0;
        for record in self.store.worktrees(workspace, LIST_LIMIT).await? {
            let changes = if record.state == WorktreeState::Ready && computed < LIST_CHANGES {
                computed += 1;
                service.changes(&record).await
            } else {
                None
            };
            items.push(record.view(changes));
        }
        Ok(WorktreeList { items })
    }
    /// Removes a worktree no open Session holds, with its directory and
    /// branch. Uncommitted files, commits no other local branch reaches, or an
    /// unknown state are discarded only when the request says so.
    pub async fn removeWorktree(
        &self,
        caller: &Caller,
        id: &str,
        request: WorktreeRemoveRequest,
    ) -> Result<WorktreeRemoval> {
        let service = self.worktreeService()?;
        let record = self.store.worktree(id).await?;
        if !caller.allows(Resource::Workspaces, &record.workspaceId) {
            return Err(Fault::new("worktree.notFound", "Worktree does not exist"));
        }
        // From here no Session can take the worktree.
        let record = self.store.beginWorktreeRemoval(id).await?;
        let changes = service.changes(&record).await;
        let discard = request.discardChanges == Some(true);
        let dirty = changes
            .as_ref()
            .is_none_or(|changes| changes.files > 0 || changes.commits > 0);
        if dirty && !discard {
            self.store
                .setWorktreeState(id, &[WorktreeState::Removing], WorktreeState::Ready, None)
                .await?;
            let fault = Fault::new(
                "worktree.changes",
                "The worktree has work that removal would discard",
            );
            return Err(match changes {
                Some(changes) => fault
                    .param("files", changes.files)
                    .param("commits", changes.commits),
                None => fault.param("state", "unknown"),
            });
        }
        if let Err(error) = service.remove(&record).await {
            self.store
                .setWorktreeState(
                    id,
                    &[WorktreeState::Removing],
                    WorktreeState::Ready,
                    Some(&error.message),
                )
                .await?;
            return Err(error);
        }
        let removed = self
            .store
            .setWorktreeState(id, &[WorktreeState::Removing], WorktreeState::Removed, None)
            .await?;
        Ok(WorktreeRemoval {
            worktree: removed.view(None),
            discarded: if discard { changes } else { None },
        })
    }
    /// Finishes worktrees a stopped Host left creating or removing, and opens
    /// those of open Sessions.
    pub(crate) async fn recoverWorktrees(&self) -> Result<()> {
        let Some(service) = &self.worktrees else {
            return Ok(());
        };
        for record in self.store.worktreesIn(WorktreeState::Creating).await? {
            self.failWorktree(
                &record,
                &Fault::new(
                    "worktree.git",
                    "The Host stopped while creating the worktree",
                ),
            )
            .await;
        }
        for record in self.store.worktreesIn(WorktreeState::Removing).await? {
            let (state, error) = match service.remove(&record).await {
                Ok(()) => (WorktreeState::Removed, None),
                Err(error) => (WorktreeState::Ready, Some(error.message)),
            };
            self.store
                .setWorktreeState(
                    &record.id,
                    &[WorktreeState::Removing],
                    state,
                    error.as_deref(),
                )
                .await?;
        }
        for record in self.store.worktreesIn(WorktreeState::Ready).await? {
            // A worktree that cannot be opened leaves its Session without tools.
            if record.sessionId.is_some()
                && let Err(error) = service.register(&record)
            {
                eprintln!("worktree {}: {}", record.id, error.message);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn namesFollowThePatternAndDefaultToTheSession() {
        assert!(validName("feature-1.x_y"));
        assert!(!validName("Feature"));
        assert!(!validName("-a"));
        assert!(!validName(&"a".repeat(49)));
        assert!(!validName("a/b"));
        assert_eq!(defaultName("0A1b2c3d-e5f6-7890"), "s-0a1b2c3d");
        assert_eq!(defaultName("once-89abcdef0123"), "s-89abcdef");
    }
}
