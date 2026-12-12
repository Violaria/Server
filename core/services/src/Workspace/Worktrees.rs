//! Git worktrees that Sessions take as their directory.
//!
//! A new Session names a worktree of its workspace. The Host adds it with the
//! sandboxed git on a new branch `armillary/<name>` from the base's `HEAD`, or
//! attaches a kept one that no open Session holds. Removal is explicit and
//! refuses to discard work unless asked to.
use super::*;
use ArmillaryProtocol::{
    SessionActivity, SessionMove, SessionView, SessionWorktreeRequest, WorktreeChanges,
    WorktreeList, WorktreeRemoval, WorktreeRemoveRequest, WorktreeState,
};
use ArmillaryServerPorts::Principals::Resource;
use ArmillaryStore::{NewWorktree, WorktreeRecord};
use ArmillaryTools::{GitDirectory, WorktreeGit};
use std::os::unix::fs::DirBuilderExt;

/// Worktrees whose change state one list computes.
const ListChanges: usize = 32;
const ListLimit: u32 = 100;

pub(crate) struct Worktrees {
    Git: WorktreeGit,
    Root: PathBuf,
    Limit: u32,
    Tools: Arc<Tools>,
}
fn Unavailable(Message: &str) -> Fault {
    Fault::New("Worktree.Unavailable", Message)
}
fn Missing() -> Fault {
    Fault::New(
        "Worktree.Missing",
        "The worktree directory is missing or was replaced",
    )
}
fn ValidName(Name: &str) -> bool {
    let Bytes = Name.as_bytes();
    (1..=48).contains(&Bytes.len())
        && (Bytes[0].is_ascii_lowercase() || Bytes[0].is_ascii_digit())
        && Bytes
            .iter()
            .all(|Byte| Byte.is_ascii_lowercase() || Byte.is_ascii_digit() || b"._-".contains(Byte))
}
/// `s-` and the first eight hex digits of the Session ID.
fn DefaultName(Session: &str) -> String {
    let Digits: String = Session
        .trim_start_matches("once-")
        .chars()
        .filter(char::is_ascii_hexdigit)
        .take(8)
        .collect::<String>()
        .to_ascii_lowercase();
    format!("s-{Digits}")
}
fn GitDirectory(Record: &WorktreeRecord) -> GitDirectory {
    GitDirectory {
        Path: PathBuf::from(&Record.GitDir),
        Device: Record.GitDevice,
        Inode: Record.GitInode,
    }
}

impl Worktrees {
    pub(crate) fn Open(Config: &HostConfig, Tools: Arc<Tools>) -> Result<Option<Arc<Self>>> {
        let Some(Worktrees) = &Config.Worktrees else {
            return Ok(None);
        };
        let Execution = Config
            .Execution
            .as_ref()
            .ok_or_else(|| Unavailable("Worktrees require execution configuration"))?;
        let Invalid = |Message: &str| Fault::New("Worktree.Config", Message);
        let Root = match &Worktrees.Root {
            Some(Root) => Root.clone(),
            None => Config.DataDir.join("worktrees"),
        };
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&Root)
            .map_err(|Error| Invalid(&Error.to_string()))?;
        let Root = Root
            .canonicalize()
            .map_err(|Error| Invalid(&Error.to_string()))?;
        for Workspace in Tools.Workspaces.values() {
            if Root.starts_with(&Workspace.Path) || Workspace.Path.starts_with(&Root) {
                return Err(Invalid(
                    "The worktree root and the workspaces must not contain each other",
                ));
            }
        }
        Ok(Some(Arc::new(Self {
            Git: WorktreeGit::New(Execution.Launcher.clone(), Worktrees.Git.clone())?,
            Root,
            Limit: Worktrees.MaxPerWorkspace,
            Tools,
        })))
    }
    fn Base(&self, Workspace: &str) -> Result<PathBuf> {
        Ok(self
            .Tools
            .Workspaces
            .get(Workspace)
            .ok_or_else(|| Unavailable("The worktree's workspace is not configured"))?
            .Path
            .clone())
    }
    /// The directory holding a workspace's worktrees.
    fn Directory(&self, Workspace: &str) -> Result<PathBuf> {
        if Workspace.is_empty()
            || Workspace == "."
            || Workspace == ".."
            || Workspace.contains('/')
            || Workspace.contains('\0')
        {
            return Err(Unavailable(
                "This workspace ID cannot name a worktree directory",
            ));
        }
        Ok(self.Root.join(Workspace))
    }
    /// Opens a recorded worktree and makes it the directory of Sessions that
    /// name it.
    fn Register(&self, Record: &WorktreeRecord) -> Result<()> {
        let Identity = Record.Identity.ok_or_else(Missing)?;
        let Workspace = ArmillaryTools::Workspace::OpenWorktree(
            Path::new(&Record.Path),
            Identity,
            GitDirectory(Record),
        )?;
        self.Tools.RegisterWorktree(&Record.Id, Workspace)
    }
    async fn Changes(&self, Record: &WorktreeRecord) -> Option<WorktreeChanges> {
        let Base = self.Base(&Record.WorkspaceId).ok()?;
        let Directory = self.Directory(&Record.WorkspaceId).ok()?;
        let Admin = Record.AdminDir.as_ref()?;
        let Changes = self
            .Git
            .Changes(
                &Base,
                &Directory,
                Path::new(&Record.Path),
                Path::new(Admin),
                &Record.Branch,
            )
            .await?;
        Some(WorktreeChanges {
            Files: Changes.Files,
            Commits: Changes.Commits,
        })
    }
    async fn Remove(&self, Record: &WorktreeRecord) -> Result<()> {
        self.Tools.ForgetWorktree(&Record.Id)?;
        let Base = self.Base(&Record.WorkspaceId)?;
        let Directory = self.Directory(&Record.WorkspaceId)?;
        // The base's git directory must still be the one the worktree belongs to.
        GitDirectory(Record).Open()?;
        self.Git
            .Remove(&Base, &Directory, Path::new(&Record.Path), &Record.Branch)
            .await
    }
}

impl WorkspaceService {
    fn WorktreeService(&self) -> Result<&Arc<Worktrees>> {
        self.Worktrees
            .as_ref()
            .ok_or_else(|| Unavailable("This Host does not manage worktrees"))
    }
    /// The worktree a new Session of `workspace` takes: a kept one of that name
    /// that no open Session holds, or a new one. Returns its ID.
    pub(crate) async fn SessionWorktree(
        &self,
        Workspace: &str,
        Session: &str,
        Request: &SessionWorktreeRequest,
    ) -> Result<String> {
        let Service = self.WorktreeService()?;
        let Name = match &Request.Name {
            Some(Name) => Name.clone(),
            None => DefaultName(Session),
        };
        if !ValidName(&Name) {
            return Err(Fault::New("Worktree.Name", "Invalid worktree name").Param("Name", Name));
        }
        if let Some(Existing) = self.Store.LiveWorktree(Workspace, &Name).await? {
            if let Some(Holder) = &Existing.SessionId {
                return Err(
                    Fault::New("Worktree.Busy", "An open Session uses the worktree")
                        .Param("SessionId", Holder.as_str()),
                );
            }
            if Existing.State != WorktreeState::Ready {
                return Err(Fault::New(
                    "Worktree.State",
                    "The worktree is being created or removed",
                ));
            }
            Service.Register(&Existing)?;
            return Ok(Existing.Id);
        }
        let Base = Service.Base(Workspace)?;
        let Git = GitDirectory::Identify(&Base).map_err(|_| {
            if std::fs::symlink_metadata(Base.join(".git")).is_err() {
                Fault::New(
                    "Worktree.NotRepository",
                    "The workspace is not the top level of a git repository",
                )
            } else {
                Fault::New(
                    "Worktree.UnsupportedRepository",
                    "The workspace's .git is not a directory: linked worktrees, submodules and links are not supported",
                )
            }
        })?;
        let Directory = Service.Directory(Workspace)?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&Directory)
            .map_err(|Error| Fault::New("Worktree.Git", Error.to_string()))?;
        let Branch = format!("armillary/{Name}");
        if Service.Git.HasBranch(&Base, &Branch).await? {
            return Err(Fault::New(
                "Worktree.BranchExists",
                "The repository already has this branch",
            )
            .Param("Branch", Branch));
        }
        let BaseCommit = Service.Git.Head(&Base).await?;
        let Path = Directory.join(&Name);
        let Record = self
            .Store
            .BeginWorktree(
                &NewWorktree {
                    Id: Id(),
                    WorkspaceId: Workspace.into(),
                    Name,
                    Path: Path.display().to_string(),
                    Branch,
                    BaseCommit,
                    GitDir: Git.Path.display().to_string(),
                    GitDevice: Git.Device,
                    GitInode: Git.Inode,
                },
                Service.Limit,
            )
            .await?;
        let Added = async {
            let Added = Service
                .Git
                .Add(&Base, &Directory, &Path, &Record.Branch, &Record.BaseCommit)
                .await?;
            let Identity = ArmillaryTools::Workspace::Open(&Path)?.Identity()?;
            self.Store
                .RecordWorktreeDirectory(
                    &Record.Id,
                    &Added.AdminDirectory.display().to_string(),
                    Identity,
                )
                .await?;
            Service.Register(&self.Store.Worktree(&Record.Id).await?)
        }
        .await;
        if let Err(Error) = Added {
            self.FailWorktree(&Record, &Error).await;
            return Err(Error);
        }
        Ok(Record.Id)
    }
    /// Gives an idle Session the worktree it names, or its workspace. The
    /// worktree it leaves is kept.
    pub async fn MoveSession(
        &self,
        Caller: &Caller,
        Session: &str,
        Request: SessionMove,
    ) -> Result<SessionView> {
        ArmillaryProtocol::ValidateDocument("SessionMove", &json!(&Request))
            .map_err(|_| Fault::New("Request.Invalid", "Invalid Session move"))?;
        let _Command = self.Sessions.Lock(Session).await;
        self.Identity.Reach(Caller, Session).await?;
        let View = self.Store.Session(Session).await?;
        if View.Activity != SessionActivity::Idle {
            return Err(Fault::New(
                "Session.Busy",
                "Work of the Session is unfinished in its current directory",
            ));
        }
        let Some(Request) = &Request.Worktree else {
            return match View.Worktree {
                Some(_) => self.Store.MoveSession(Session, None).await,
                None => Ok(View),
            };
        };
        if let (Some(Held), Some(Name)) = (&View.Worktree, &Request.Name)
            && &Held.Name == Name
        {
            return Ok(View);
        }
        let Worktree = self
            .SessionWorktree(&View.WorkspaceId, Session, Request)
            .await?;
        let Moved = self.Store.MoveSession(Session, Some(&Worktree)).await;
        if let Err(Error) = &Moved {
            self.AbandonWorktree(&Worktree, Error).await;
        }
        Moved
    }
    /// Undoes a worktree whose Session was not created: a new one is removed,
    /// a kept one stays as it was.
    pub(crate) async fn AbandonWorktree(&self, Id: &str, Error: &Fault) {
        if let Ok(Record) = self.Store.Worktree(Id).await
            && Record.State == WorktreeState::Creating
        {
            self.FailWorktree(&Record, Error).await;
        }
    }
    /// Removes what git added for a worktree that could not be created and
    /// records why it failed.
    async fn FailWorktree(&self, Record: &WorktreeRecord, Error: &Fault) {
        let mut Reason = Error.Message.clone();
        if let Some(Service) = &self.Worktrees
            && let Err(Cleanup) = Service.Remove(Record).await
        {
            Reason = format!("{Reason}; cleanup: {}", Cleanup.Message);
        }
        if let Err(Failed) = self
            .Store
            .SetWorktreeState(
                &Record.Id,
                &[WorktreeState::Creating],
                WorktreeState::Failed,
                Some(&Reason),
            )
            .await
        {
            eprintln!(
                "worktree {}: could not record the failure: {}",
                Record.Id, Failed.Message
            );
        }
    }
    /// Worktrees of a workspace with their holding Session and, for ready
    /// ones, what removing them would discard.
    pub async fn Worktrees(&self, Caller: &Caller, Workspace: &str) -> Result<WorktreeList> {
        Caller.Require(Resource::Workspaces, Workspace, || {
            Fault::New("Workspace.NotFound", "Workspace does not exist")
                .Param("Workspace", Workspace)
        })?;
        let Service = self.WorktreeService()?;
        let mut Items = vec![];
        let mut Computed = 0;
        for Record in self.Store.Worktrees(Workspace, ListLimit).await? {
            let Changes = if Record.State == WorktreeState::Ready && Computed < ListChanges {
                Computed += 1;
                Service.Changes(&Record).await
            } else {
                None
            };
            Items.push(Record.View(Changes));
        }
        Ok(WorktreeList { Items })
    }
    /// Removes a worktree no open Session holds, with its directory and
    /// branch. Uncommitted files, commits no other local branch reaches, or an
    /// unknown state are discarded only when the request says so.
    pub async fn RemoveWorktree(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: WorktreeRemoveRequest,
    ) -> Result<WorktreeRemoval> {
        let Service = self.WorktreeService()?;
        let Record = self.Store.Worktree(Id).await?;
        if !Caller.Allows(Resource::Workspaces, &Record.WorkspaceId) {
            return Err(Fault::New("Worktree.NotFound", "Worktree does not exist"));
        }
        // From here no Session can take the worktree.
        let Record = self.Store.BeginWorktreeRemoval(Id).await?;
        let Changes = Service.Changes(&Record).await;
        let Discard = Request.DiscardChanges == Some(true);
        let Dirty = Changes
            .as_ref()
            .is_none_or(|Changes| Changes.Files > 0 || Changes.Commits > 0);
        if Dirty && !Discard {
            self.Store
                .SetWorktreeState(Id, &[WorktreeState::Removing], WorktreeState::Ready, None)
                .await?;
            let Fault = Fault::New(
                "Worktree.Changes",
                "The worktree has work that removal would discard",
            );
            return Err(match Changes {
                Some(Changes) => Fault
                    .Param("Files", Changes.Files)
                    .Param("Commits", Changes.Commits),
                None => Fault.Param("State", "Unknown"),
            });
        }
        if let Err(Error) = Service.Remove(&Record).await {
            self.Store
                .SetWorktreeState(
                    Id,
                    &[WorktreeState::Removing],
                    WorktreeState::Ready,
                    Some(&Error.Message),
                )
                .await?;
            return Err(Error);
        }
        let Removed = self
            .Store
            .SetWorktreeState(Id, &[WorktreeState::Removing], WorktreeState::Removed, None)
            .await?;
        Ok(WorktreeRemoval {
            Worktree: Removed.View(None),
            Discarded: if Discard { Changes } else { None },
        })
    }
    /// Finishes worktrees a stopped Host left creating or removing, and opens
    /// those of open Sessions.
    pub(crate) async fn RecoverWorktrees(&self) -> Result<()> {
        let Some(Service) = &self.Worktrees else {
            return Ok(());
        };
        for Record in self.Store.WorktreesIn(WorktreeState::Creating).await? {
            self.FailWorktree(
                &Record,
                &Fault::New(
                    "Worktree.Git",
                    "The Host stopped while creating the worktree",
                ),
            )
            .await;
        }
        for Record in self.Store.WorktreesIn(WorktreeState::Removing).await? {
            let (State, Error) = match Service.Remove(&Record).await {
                Ok(()) => (WorktreeState::Removed, None),
                Err(Error) => (WorktreeState::Ready, Some(Error.Message)),
            };
            self.Store
                .SetWorktreeState(
                    &Record.Id,
                    &[WorktreeState::Removing],
                    State,
                    Error.as_deref(),
                )
                .await?;
        }
        for Record in self.Store.WorktreesIn(WorktreeState::Ready).await? {
            // A worktree that cannot be opened leaves its Session without tools.
            if Record.SessionId.is_some()
                && let Err(Error) = Service.Register(&Record)
            {
                eprintln!("worktree {}: {}", Record.Id, Error.Message);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn NamesFollowThePatternAndDefaultToTheSession() {
        assert!(ValidName("feature-1.x_y"));
        assert!(!ValidName("Feature"));
        assert!(!ValidName("-a"));
        assert!(!ValidName(&"a".repeat(49)));
        assert!(!ValidName("a/b"));
        assert_eq!(DefaultName("0A1b2c3d-e5f6-7890"), "s-0a1b2c3d");
        assert_eq!(DefaultName("once-89abcdef0123"), "s-89abcdef");
    }
}
