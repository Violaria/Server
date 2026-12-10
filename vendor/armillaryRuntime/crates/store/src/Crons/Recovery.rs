use super::*;
impl Store {
    pub async fn recoverCrons(&self, now: u64) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let rows=sqlx::query("SELECT c.* FROM SessionCrons c WHERE c.State IN ('scheduled','missed','blocked') ORDER BY c.Ordinal").fetch_all(&mut **transaction).await.map_err(database)?;
        let mut owners = std::collections::BTreeSet::new();
        for row in rows {
            let task = rowView(&row)?;
            let owner: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
                .bind(&task.sessionId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
            let state = if matches!(owner.as_str(), "closing" | "closed") {
                "deleted"
            } else if !task.durable {
                "stopped"
            } else if task.expiresAtUnixMs != 0 && task.expiresAtUnixMs <= now {
                "expired"
            } else if task.state == "scheduled"
                && !task.recurring
                && task.nextDueUnixMs.is_some_and(|due| due < now)
            {
                "missed"
            } else {
                &task.state
            };
            if state != task.state {
                let next = if state == "missed" {
                    task.nextDueUnixMs.map(|due| due as i64)
                } else {
                    None
                };
                sqlx::query("UPDATE SessionCrons SET State=?,NextMs=? WHERE Id=?")
                    .bind(state)
                    .bind(next)
                    .bind(&task.id)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
                stateEvent(&mut transaction, &task.sessionId, &task.id, state).await?;
            }
            if task.durable
                && matches!(state, "scheduled" | "missed" | "blocked")
                && owner == "active"
            {
                owners.insert(task.sessionId);
            }
        }
        for session in owners {
            sqlx::query("UPDATE Sessions SET State='paused' WHERE Id=? AND State='active'")
                .bind(&session)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            eventTransaction(
                &mut transaction,
                &session,
                None,
                None,
                "session.state",
                json!({"state":"paused"}),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
