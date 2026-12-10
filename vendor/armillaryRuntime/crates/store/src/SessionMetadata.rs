//! What an operator changes about an existing Session: its name, its tags and
//! the directory it works in.
use super::*;
use ArmillaryProtocol::SessionLabels;

impl Store {
    pub async fn labelSession(&self, id: &str, labels: &SessionLabels) -> Result<SessionView> {
        let mut tx = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE Sessions SET Name=?, Tags=? WHERE Id=?")
            .bind(&labels.name)
            .bind(
                (!labels.tags.is_empty())
                    .then(|| encode(&labels.tags))
                    .transpose()?,
            )
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(database)?;
        let _guard = tx.commit().await.map_err(database)?;
        self.session(id).await
    }
    /// Gives an active Session another directory while nothing of it is
    /// unfinished: what is running keeps the directory it began in.
    pub async fn moveSession(&self, id: &str, worktree: Option<&str>) -> Result<SessionView> {
        let mut tx = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query(
            "SELECT State,WorkspaceId,
              EXISTS(SELECT 1 FROM Runs WHERE SessionId=?1 AND State IN ('queued','running','awaitingPermission','reconcileRequired'))
              OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=?1 AND State NOT IN ('completed','failed','cancelled'))
              OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=?1 AND State IN ('queued','running','waiting','reconcileRequired')) AS Busy
              FROM Sessions WHERE Id=?1",
        )
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if row.get::<String, _>("State") != "active" {
            return Err(Fault::new("session.notActive", "Session is not active"));
        }
        if row.get::<bool, _>("Busy") {
            return Err(Fault::new(
                "session.busy",
                "Work of the Session is unfinished in its current directory",
            ));
        }
        if let Some(worktree) = worktree {
            let workspace: String = row.get("WorkspaceId");
            crate::Worktrees::takeWorktree(&mut tx, worktree, &workspace).await?;
        }
        sqlx::query("UPDATE Sessions SET WorktreeId=? WHERE Id=?")
            .bind(worktree)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::Worktrees::holderFault)?;
        eventTransaction(
            &mut tx,
            id,
            None,
            None,
            "extension.session.moved",
            serde_json::json!({ "worktreeId": worktree }),
        )
        .await?;
        let _guard = tx.commit().await.map_err(database)?;
        self.session(id).await
    }
}
