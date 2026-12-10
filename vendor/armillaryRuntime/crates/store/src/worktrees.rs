//! Git worktrees that Sessions use as their directory.
//!
//! A record is `creating` while git adds the worktree, `ready` once its directory
//! is recorded, `removing` while git removes it, and finally `removed` or
//! `failed`. An open Session that names the worktree holds it; the index
//! `worktreeHolder` admits one.
use super::*;
use armillaryProtocol::{WorktreeChanges, WorktreeState, WorktreeView};

/// What the Host records for a worktree.
#[derive(Clone, Debug, PartialEq)]
pub struct WorktreeRecord {
    pub id: String,
    pub workspaceId: String,
    pub name: String,
    pub path: String,
    pub branch: String,
    pub baseCommit: String,
    /// The base repository's git directory and its identity at creation.
    pub gitDir: String,
    pub gitDevice: u64,
    pub gitInode: u64,
    /// The worktree's administrative directory inside `gitDir`, once added.
    pub adminDir: Option<String>,
    /// The worktree directory's device and inode, once added.
    pub identity: Option<(u64, u64)>,
    pub state: WorktreeState,
    pub error: Option<String>,
    pub createdAt: String,
    pub updatedAt: String,
    /// The open Session that holds the worktree.
    pub sessionId: Option<String>,
}
impl WorktreeRecord {
    pub fn view(&self, changes: Option<WorktreeChanges>) -> WorktreeView {
        WorktreeView {
            id: self.id.clone(),
            workspaceId: self.workspaceId.clone(),
            name: self.name.clone(),
            branch: self.branch.clone(),
            baseCommit: self.baseCommit.clone(),
            path: self.path.clone(),
            state: self.state.clone(),
            createdAt: self.createdAt.clone(),
            updatedAt: self.updatedAt.clone(),
            sessionId: self.sessionId.clone(),
            changes,
            error: self.error.clone(),
        }
    }
}

/// A worktree about to be added by git.
#[derive(Clone, Debug, PartialEq)]
pub struct NewWorktree {
    pub id: String,
    pub workspaceId: String,
    pub name: String,
    pub path: String,
    pub branch: String,
    pub baseCommit: String,
    pub gitDir: String,
    pub gitDevice: u64,
    pub gitInode: u64,
}

macro_rules! worktreeColumns {
    () => {
        "id,workspaceId,name,path,branch,baseCommit,gitDir,gitDevice,gitInode,adminDir,device,inode,state,error,createdAt,updatedAt,\
(SELECT s.id FROM sessions s WHERE s.worktreeId=worktrees.id AND s.state<>'closed') AS sessionId"
    };
}
const NOW: &str = "strftime('%Y-%m-%dT%H:%M:%fZ','now')";

fn stateName(state: &WorktreeState) -> &'static str {
    match state {
        WorktreeState::Creating => "creating",
        WorktreeState::Ready => "ready",
        WorktreeState::Removing => "removing",
        WorktreeState::Removed => "removed",
        WorktreeState::Failed => "failed",
    }
}
fn unsigned(row: &SqliteRow, column: &str) -> Result<u64> {
    u64::try_from(row.try_get::<i64, _>(column).map_err(database)?).map_err(database)
}
fn signed(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(database)
}
fn worktreeRow(row: &SqliteRow) -> Result<WorktreeRecord> {
    let device: Option<i64> = row.try_get("device").map_err(database)?;
    let inode: Option<i64> = row.try_get("inode").map_err(database)?;
    let identity = match (device, inode) {
        (Some(device), Some(inode)) => Some((
            u64::try_from(device).map_err(database)?,
            u64::try_from(inode).map_err(database)?,
        )),
        _ => None,
    };
    Ok(WorktreeRecord {
        id: row.try_get("id").map_err(database)?,
        workspaceId: row.try_get("workspaceId").map_err(database)?,
        name: row.try_get("name").map_err(database)?,
        path: row.try_get("path").map_err(database)?,
        branch: row.try_get("branch").map_err(database)?,
        baseCommit: row.try_get("baseCommit").map_err(database)?,
        gitDir: row.try_get("gitDir").map_err(database)?,
        gitDevice: unsigned(row, "gitDevice")?,
        gitInode: unsigned(row, "gitInode")?,
        adminDir: row.try_get("adminDir").map_err(database)?,
        identity,
        state: decode(&encode(
            &row.try_get::<String, _>("state").map_err(database)?,
        )?)?,
        error: row.try_get("error").map_err(database)?,
        createdAt: row.try_get("createdAt").map_err(database)?,
        updatedAt: row.try_get("updatedAt").map_err(database)?,
        sessionId: row.try_get("sessionId").map_err(database)?,
    })
}
fn notFound() -> Fault {
    Fault::new("worktree.notFound", "Worktree does not exist")
}
fn wrongState(record: &WorktreeRecord) -> Fault {
    Fault::new(
        "worktree.state",
        "The worktree is not in a state that allows this",
    )
    .param("state", stateName(&record.state))
}

impl Store {
    pub async fn worktree(&self, id: &str) -> Result<WorktreeRecord> {
        let row = sqlx::query(concat!(
            "SELECT ",
            worktreeColumns!(),
            " FROM worktrees WHERE id=?"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
        worktreeRow(&row)
    }
    /// The live worktree of `workspace` with this name.
    pub async fn liveWorktree(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<Option<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            worktreeColumns!(),
            " FROM worktrees WHERE workspaceId=? AND name=? AND state IN ('creating','ready','removing')"
        ))
        .bind(workspace)
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .as_ref()
        .map(worktreeRow)
        .transpose()
    }
    /// Worktrees of `workspace`: live and failed ones first, then removed ones,
    /// each newest first, at most `limit`.
    pub async fn worktrees(&self, workspace: &str, limit: u32) -> Result<Vec<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            worktreeColumns!(),
            " FROM worktrees WHERE workspaceId=? ORDER BY state='removed', createdAt DESC, id LIMIT ?"
        ))
        .bind(workspace)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(worktreeRow)
        .collect()
    }
    /// Worktrees in `state`, for recovery at Host start.
    pub async fn worktreesIn(&self, state: WorktreeState) -> Result<Vec<WorktreeRecord>> {
        sqlx::query(concat!(
            "SELECT ",
            worktreeColumns!(),
            " FROM worktrees WHERE state=? ORDER BY createdAt,id"
        ))
        .bind(stateName(&state))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(worktreeRow)
        .collect()
    }
    /// Records a worktree that git is about to add. A workspace has at most
    /// `limit` live worktrees, and a live name is taken once.
    pub async fn beginWorktree(&self, new: &NewWorktree, limit: u32) -> Result<WorktreeRecord> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let live: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM worktrees WHERE workspaceId=? AND state IN ('creating','ready','removing')",
        )
        .bind(&new.workspaceId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if live >= i64::from(limit) {
            return Err(Fault::new(
                "worktree.limit",
                "The workspace has as many worktrees as allowed",
            )
            .param("limit", limit));
        }
        sqlx::query("INSERT INTO worktrees(id,workspaceId,name,path,branch,baseCommit,gitDir,gitDevice,gitInode,state) VALUES(?,?,?,?,?,?,?,?,?,'creating')")
            .bind(&new.id)
            .bind(&new.workspaceId)
            .bind(&new.name)
            .bind(&new.path)
            .bind(&new.branch)
            .bind(&new.baseCommit)
            .bind(&new.gitDir)
            .bind(signed(new.gitDevice)?)
            .bind(signed(new.gitInode)?)
            .execute(&mut **transaction)
            .await
            .map_err(|error| match error.as_database_error().map(|error| error.kind()) {
                Some(sqlx::error::ErrorKind::UniqueViolation) => Fault::new(
                    "worktree.busy",
                    "Another worktree of this workspace has this name",
                ),
                _ => database(error),
            })?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.worktree(&new.id).await
    }
    /// Records the directory git added; the worktree stays `creating` until a
    /// Session takes it.
    pub async fn recordWorktreeDirectory(
        &self,
        id: &str,
        adminDir: &str,
        identity: (u64, u64),
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query(&format!(
            "UPDATE worktrees SET adminDir=?, device=?, inode=?, updatedAt={NOW} WHERE id=? AND state='creating'"
        ))
        .bind(adminDir)
        .bind(signed(identity.0)?)
        .bind(signed(identity.1)?)
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?
        .rows_affected();
        if updated != 1 {
            return Err(wrongState(&self.worktree(id).await?));
        }
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Moves a worktree from one of `from` to `to`, recording `error`.
    pub async fn setWorktreeState(
        &self,
        id: &str,
        from: &[WorktreeState],
        to: WorktreeState,
        error: Option<&str>,
    ) -> Result<WorktreeRecord> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current = self.worktreeIn(&mut transaction, id).await?;
        if !from.contains(&current.state) {
            return Err(wrongState(&current));
        }
        sqlx::query(&format!(
            "UPDATE worktrees SET state=?, error=?, updatedAt={NOW} WHERE id=?"
        ))
        .bind(stateName(&to))
        .bind(error)
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.worktree(id).await
    }
    /// Starts removing a `ready` worktree that no open Session holds.
    pub async fn beginWorktreeRemoval(&self, id: &str) -> Result<WorktreeRecord> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current = self.worktreeIn(&mut transaction, id).await?;
        if let Some(session) = &current.sessionId {
            return Err(
                Fault::new("worktree.busy", "An open Session uses the worktree")
                    .param("sessionId", session.as_str()),
            );
        }
        if current.state != WorktreeState::Ready {
            return Err(wrongState(&current));
        }
        sqlx::query(&format!(
            "UPDATE worktrees SET state='removing', error=NULL, updatedAt={NOW} WHERE id=?"
        ))
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.worktree(id).await
    }
    async fn worktreeIn(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        id: &str,
    ) -> Result<WorktreeRecord> {
        let row = sqlx::query(concat!(
            "SELECT ",
            worktreeColumns!(),
            " FROM worktrees WHERE id=?"
        ))
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
        worktreeRow(&row)
    }
}

/// Takes the worktree for a Session being inserted in the caller's transaction:
/// a `creating` worktree with its directory recorded, or a `ready` one, becomes
/// `ready`. The Session insert then fails on `worktreeHolder` if another open
/// Session holds it.
pub(crate) async fn takeWorktree(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
    workspace: &str,
) -> Result<()> {
    let updated = sqlx::query(&format!(
        "UPDATE worktrees SET state='ready', updatedAt={NOW} WHERE id=? AND workspaceId=? AND (state='ready' OR (state='creating' AND adminDir IS NOT NULL))"
    ))
    .bind(id)
    .bind(workspace)
    .execute(&mut **transaction)
    .await
    .map_err(database)?
    .rows_affected();
    if updated != 1 {
        return Err(Fault::new(
            "worktree.state",
            "The worktree is not ready for a Session",
        ));
    }
    Ok(())
}
/// The fault for a Session insert that `worktreeHolder` refused.
pub(crate) fn holderFault(error: sqlx::Error) -> Fault {
    match error.as_database_error() {
        Some(found)
            if found.kind() == sqlx::error::ErrorKind::UniqueViolation
                && found.message().contains("sessions.worktreeId") =>
        {
            Fault::new("worktree.busy", "An open Session uses the worktree")
        }
        _ => database(error),
    }
}
