//! What an operator changes about an existing Session: its name, its tags and
//! the directory it works in.
use super::*;
use armillaryProtocol::SessionLabels;

impl Store {
    pub async fn labelSession(&self, id: &str, labels: &SessionLabels) -> Result<SessionView> {
        let mut tx = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE sessions SET name=?, tags=? WHERE id=?")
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
            "SELECT state,workspaceId,
              EXISTS(SELECT 1 FROM runs WHERE sessionId=?1 AND state IN ('queued','running','awaitingPermission','reconcileRequired'))
              OR EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=?1 AND state NOT IN ('completed','failed','cancelled'))
              OR EXISTS(SELECT 1 FROM jobs WHERE sessionId=?1 AND state IN ('queued','running','waiting','reconcileRequired')) AS busy
              FROM sessions WHERE id=?1",
        )
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if row.get::<String, _>("state") != "active" {
            return Err(Fault::new("session.notActive", "Session is not active"));
        }
        if row.get::<bool, _>("busy") {
            return Err(Fault::new(
                "session.busy",
                "Work of the Session is unfinished in its current directory",
            ));
        }
        if let Some(worktree) = worktree {
            let workspace: String = row.get("workspaceId");
            crate::worktrees::takeWorktree(&mut tx, worktree, &workspace).await?;
        }
        sqlx::query("UPDATE sessions SET worktreeId=? WHERE id=?")
            .bind(worktree)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::worktrees::holderFault)?;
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
