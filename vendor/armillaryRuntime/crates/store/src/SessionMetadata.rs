//! What an operator changes about an existing Session: its name, its tags and
//! the directory it works in.
use super::*;
use ArmillaryProtocol::SessionLabels;

impl Store {
    pub async fn LabelSession(&self, Id: &str, Labels: &SessionLabels) -> Result<SessionView> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE Sessions SET Name=?, Tags=? WHERE Id=?")
            .bind(&Labels.Name)
            .bind(
                (!Labels.Tags.is_empty())
                    .then(|| Encode(&Labels.Tags))
                    .transpose()?,
            )
            .bind(Id)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        let _Guard = Tx.Commit().await.map_err(Database)?;
        self.Session(Id).await
    }
    /// Gives an active Session another directory while nothing of it is
    /// unfinished: what is running keeps the directory it began in.
    pub async fn MoveSession(&self, Id: &str, Worktree: Option<&str>) -> Result<SessionView> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query(
            "SELECT State,WorkspaceId,
              EXISTS(SELECT 1 FROM Runs WHERE SessionId=?1 AND State IN ('Queued','Running','AwaitingPermission','ReconcileRequired'))
              OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=?1 AND State NOT IN ('Completed','Failed','Cancelled'))
              OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=?1 AND State IN ('Queued','Running','Waiting','ReconcileRequired')) AS Busy
              FROM Sessions WHERE Id=?1",
        )
        .bind(Id)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if Row.get::<String, _>("State") != "Active" {
            return Err(Fault::New("Session.NotActive", "Session is not active"));
        }
        if Row.get::<bool, _>("Busy") {
            return Err(Fault::New(
                "Session.Busy",
                "Work of the Session is unfinished in its current directory",
            ));
        }
        if let Some(Worktree) = Worktree {
            let Workspace: String = Row.get("WorkspaceId");
            crate::Worktrees::TakeWorktree(&mut Tx, Worktree, &Workspace).await?;
        }
        sqlx::query("UPDATE Sessions SET WorktreeId=? WHERE Id=?")
            .bind(Worktree)
            .bind(Id)
            .execute(&mut **Tx)
            .await
            .map_err(crate::Worktrees::HolderFault)?;
        EventTransaction(
            &mut Tx,
            Id,
            None,
            None,
            "Extension.Session.Moved",
            serde_json::json!({ "WorktreeId": Worktree }),
        )
        .await?;
        let _Guard = Tx.Commit().await.map_err(Database)?;
        self.Session(Id).await
    }
}
