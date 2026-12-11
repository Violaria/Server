//! Git worktrees that Sessions use as their directory.
//!
//! A record is `creating` while git adds the worktree, `ready` once its directory
//! is recorded, `removing` while git removes it, and finally `removed` or
//! `failed`. An open Session that names the worktree holds it; the index
//! `worktreeHolder` admits one.
use super::*;
use ArmillaryProtocol::{WorktreeChanges, WorktreeState, WorktreeView};

/// What the Host records for a worktree.
#[derive(Clone, Debug, PartialEq)]
pub struct WorktreeRecord {
    pub Id: String,
    pub WorkspaceId: String,
    pub Name: String,
    pub Path: String,
    pub Branch: String,
    pub BaseCommit: String,
    /// The base repository's git directory and its identity at creation.
    pub GitDir: String,
    pub GitDevice: u64,
    pub GitInode: u64,
    /// The worktree's administrative directory inside `gitDir`, once added.
    pub AdminDir: Option<String>,
    /// The worktree directory's device and inode, once added.
    pub Identity: Option<(u64, u64)>,
    pub State: WorktreeState,
    pub Error: Option<String>,
    pub CreatedAt: String,
    pub UpdatedAt: String,
    /// The open Session that holds the worktree.
    pub SessionId: Option<String>,
}
impl WorktreeRecord {
    pub fn View(&self, Changes: Option<WorktreeChanges>) -> WorktreeView {
        WorktreeView {
            Id: self.Id.clone(),
            WorkspaceId: self.WorkspaceId.clone(),
            Name: self.Name.clone(),
            Branch: self.Branch.clone(),
            BaseCommit: self.BaseCommit.clone(),
            Path: self.Path.clone(),
            State: self.State.clone(),
            CreatedAt: self.CreatedAt.clone(),
            UpdatedAt: self.UpdatedAt.clone(),
            SessionId: self.SessionId.clone(),
            Changes,
            Error: self.Error.clone(),
        }
    }
}

/// A worktree about to be added by git.
#[derive(Clone, Debug, PartialEq)]
pub struct NewWorktree {
    pub Id: String,
    pub WorkspaceId: String,
    pub Name: String,
    pub Path: String,
    pub Branch: String,
    pub BaseCommit: String,
    pub GitDir: String,
    pub GitDevice: u64,
    pub GitInode: u64,
}

macro_rules! WorktreeColumns {
    () => {
        "Id,WorkspaceId,Name,Path,Branch,BaseCommit,GitDir,GitDevice,GitInode,AdminDir,Device,Inode,State,Error,CreatedAt,UpdatedAt,\
(SELECT s.Id FROM Sessions s WHERE s.WorktreeId=Worktrees.Id AND s.State<>'Closed') AS SessionId"
    };
}
const Now: &str = "strftime('%Y-%m-%dT%H:%M:%fZ','now')";

fn StateName(State: &WorktreeState) -> &'static str {
    match State {
        WorktreeState::Creating => "Creating",
        WorktreeState::Ready => "Ready",
        WorktreeState::Removing => "Removing",
        WorktreeState::Removed => "Removed",
        WorktreeState::Failed => "Failed",
    }
}
fn Unsigned(Row: &SqliteRow, Column: &str) -> Result<u64> {
    u64::try_from(Row.try_get::<i64, _>(Column).map_err(Database)?).map_err(Database)
}
fn Signed(Value: u64) -> Result<i64> {
    i64::try_from(Value).map_err(Database)
}
fn WorktreeRow(Row: &SqliteRow) -> Result<WorktreeRecord> {
    let Device: Option<i64> = Row.try_get("Device").map_err(Database)?;
    let Inode: Option<i64> = Row.try_get("Inode").map_err(Database)?;
    let Identity = match (Device, Inode) {
        (Some(Device), Some(Inode)) => Some((
            u64::try_from(Device).map_err(Database)?,
            u64::try_from(Inode).map_err(Database)?,
        )),
        _ => None,
    };
    Ok(WorktreeRecord {
        Id: Row.try_get("Id").map_err(Database)?,
        WorkspaceId: Row.try_get("WorkspaceId").map_err(Database)?,
        Name: Row.try_get("Name").map_err(Database)?,
        Path: Row.try_get("Path").map_err(Database)?,
        Branch: Row.try_get("Branch").map_err(Database)?,
        BaseCommit: Row.try_get("BaseCommit").map_err(Database)?,
        GitDir: Row.try_get("GitDir").map_err(Database)?,
        GitDevice: Unsigned(Row, "GitDevice")?,
        GitInode: Unsigned(Row, "GitInode")?,
        AdminDir: Row.try_get("AdminDir").map_err(Database)?,
        Identity,
        State: Decode(&Encode(
            &Row.try_get::<String, _>("State").map_err(Database)?,
        )?)?,
        Error: Row.try_get("Error").map_err(Database)?,
        CreatedAt: Row.try_get("CreatedAt").map_err(Database)?,
        UpdatedAt: Row.try_get("UpdatedAt").map_err(Database)?,
        SessionId: Row.try_get("SessionId").map_err(Database)?,
    })
}
fn NotFound() -> Fault {
    Fault::New("Worktree.NotFound", "Worktree does not exist")
}
fn WrongState(Record: &WorktreeRecord) -> Fault {
    Fault::New(
        "Worktree.State",
        "The worktree is not in a state that allows this",
    )
    .Param("State", StateName(&Record.State))
}

impl Store {
    pub async fn Worktree(&self, Id: &str) -> Result<WorktreeRecord> {
        let Row = sqlx::query(concat!(
            "SELECT ",
            WorktreeColumns!(),
            " FROM Worktrees WHERE Id=?"
        ))
        .bind(Id)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
        WorktreeRow(&Row)
    }
    /// The live worktree of `workspace` with this name.
    pub async fn LiveWorktree(
        &self,
        Workspace: &str,
        Name: &str,
    ) -> Result<Option<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            WorktreeColumns!(),
            " FROM Worktrees WHERE WorkspaceId=? AND Name=? AND State IN ('Creating','Ready','Removing')"
        ))
        .bind(Workspace)
        .bind(Name)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .as_ref()
        .map(WorktreeRow)
        .transpose()
    }
    /// Worktrees of `workspace`: live and failed ones first, then removed ones,
    /// each newest first, at most `limit`.
    pub async fn Worktrees(&self, Workspace: &str, Limit: u32) -> Result<Vec<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            WorktreeColumns!(),
            " FROM Worktrees WHERE WorkspaceId=? ORDER BY State='Removed', CreatedAt DESC, Id LIMIT ?"
        ))
        .bind(Workspace)
        .bind(i64::from(Limit))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        .iter()
        .map(WorktreeRow)
        .collect()
    }
    /// Worktrees in `state`, for recovery at Host start.
    pub async fn WorktreesIn(&self, State: WorktreeState) -> Result<Vec<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            WorktreeColumns!(),
            " FROM Worktrees WHERE State=? ORDER BY CreatedAt,Id"
        ))
        .bind(StateName(&State))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        .iter()
        .map(WorktreeRow)
        .collect()
    }
    /// Records a worktree that git is about to add. A workspace has at most
    /// `limit` live worktrees, and a live name is taken once.
    pub async fn BeginWorktree(&self, New: &NewWorktree, Limit: u32) -> Result<WorktreeRecord> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Live: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM Worktrees WHERE WorkspaceId=? AND State IN ('Creating','Ready','Removing')",
        )
        .bind(&New.WorkspaceId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Live >= i64::from(Limit) {
            return Err(Fault::New(
                "Worktree.Limit",
                "The workspace has as many worktrees as allowed",
            )
            .Param("Limit", Limit));
        }
        sqlx::query("INSERT INTO Worktrees(Id,WorkspaceId,Name,Path,Branch,BaseCommit,GitDir,GitDevice,GitInode,State) VALUES(?,?,?,?,?,?,?,?,?,'Creating')")
            .bind(&New.Id)
            .bind(&New.WorkspaceId)
            .bind(&New.Name)
            .bind(&New.Path)
            .bind(&New.Branch)
            .bind(&New.BaseCommit)
            .bind(&New.GitDir)
            .bind(Signed(New.GitDevice)?)
            .bind(Signed(New.GitInode)?)
            .execute(&mut **Transaction)
            .await
            .map_err(|Error| match Error.as_database_error().map(|Error| Error.kind()) {
                Some(sqlx::error::ErrorKind::UniqueViolation) => Fault::New(
                    "Worktree.Busy",
                    "Another worktree of this workspace has this name",
                ),
                _ => Database(Error),
            })?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Worktree(&New.Id).await
    }
    /// Records the directory git added; the worktree stays `creating` until a
    /// Session takes it.
    pub async fn RecordWorktreeDirectory(
        &self,
        Id: &str,
        AdminDir: &str,
        Identity: (u64, u64),
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated = sqlx::query(&format!(
            "UPDATE Worktrees SET AdminDir=?, Device=?, Inode=?, UpdatedAt={Now} WHERE Id=? AND State='Creating'"
        ))
        .bind(AdminDir)
        .bind(Signed(Identity.0)?)
        .bind(Signed(Identity.1)?)
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?
        .rows_affected();
        if Updated != 1 {
            return Err(WrongState(&self.Worktree(Id).await?));
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Moves a worktree from one of `from` to `to`, recording `error`.
    pub async fn SetWorktreeState(
        &self,
        Id: &str,
        From: &[WorktreeState],
        To: WorktreeState,
        Error: Option<&str>,
    ) -> Result<WorktreeRecord> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current = self.WorktreeIn(&mut Transaction, Id).await?;
        if !From.contains(&Current.State) {
            return Err(WrongState(&Current));
        }
        sqlx::query(&format!(
            "UPDATE Worktrees SET State=?, Error=?, UpdatedAt={Now} WHERE Id=?"
        ))
        .bind(StateName(&To))
        .bind(Error)
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Worktree(Id).await
    }
    /// Starts removing a `ready` worktree that no open Session holds.
    pub async fn BeginWorktreeRemoval(&self, Id: &str) -> Result<WorktreeRecord> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current = self.WorktreeIn(&mut Transaction, Id).await?;
        if let Some(Session) = &Current.SessionId {
            return Err(
                Fault::New("Worktree.Busy", "An open Session uses the worktree")
                    .Param("SessionId", Session.as_str()),
            );
        }
        if Current.State != WorktreeState::Ready {
            return Err(WrongState(&Current));
        }
        sqlx::query(&format!(
            "UPDATE Worktrees SET State='Removing', Error=NULL, UpdatedAt={Now} WHERE Id=?"
        ))
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Worktree(Id).await
    }
    async fn WorktreeIn(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Id: &str,
    ) -> Result<WorktreeRecord> {
        let Row = sqlx::query(concat!(
            "SELECT ",
            WorktreeColumns!(),
            " FROM Worktrees WHERE Id=?"
        ))
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
        WorktreeRow(&Row)
    }
}

/// Takes the worktree for a Session being inserted in the caller's transaction:
/// a `creating` worktree with its directory recorded, or a `ready` one, becomes
/// `ready`. The Session insert then fails on `worktreeHolder` if another open
/// Session holds it.
pub(crate) async fn TakeWorktree(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    Workspace: &str,
) -> Result<()> {
    let Updated = sqlx::query(&format!(
        "UPDATE Worktrees SET State='Ready', UpdatedAt={Now} WHERE Id=? AND WorkspaceId=? AND (State='Ready' OR (State='Creating' AND AdminDir IS NOT NULL))"
    ))
    .bind(Id)
    .bind(Workspace)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?
    .rows_affected();
    if Updated != 1 {
        return Err(Fault::New(
            "Worktree.State",
            "The worktree is not ready for a Session",
        ));
    }
    Ok(())
}
/// The fault for a Session insert that `worktreeHolder` refused.
pub(crate) fn HolderFault(Error: sqlx::Error) -> Fault {
    match Error.as_database_error() {
        Some(Found)
            if Found.kind() == sqlx::error::ErrorKind::UniqueViolation
                && Found.message().contains("Sessions.WorktreeId") =>
        {
            Fault::New("Worktree.Busy", "An open Session uses the worktree")
        }
        _ => Database(Error),
    }
}
