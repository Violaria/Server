//! Filing is independent of execution. Only a closed session can release its owned records.
use super::*;

/// What an anonymous Session is refused: anything that would outlive it.
pub(crate) fn anonymousRefusal() -> Fault {
    Fault::new(
        "session.anonymous",
        "An anonymous Session keeps no memory, crons or triggers",
    )
}
/// Whether `session` is anonymous; a missing Session is not.
pub(crate) async fn anonymousTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<bool> {
    Ok(
        sqlx::query_scalar::<_, bool>("SELECT anonymous FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .unwrap_or(false),
    )
}

impl Store {
    /// Whether `session` is anonymous.
    pub async fn anonymousSession(&self, session: &str) -> Result<bool> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let anonymous = anonymousTransaction(&mut transaction, session).await?;
        transaction.commit().await.map_err(database)?;
        Ok(anonymous)
    }
    pub async fn fileSession(&self, id: &str, archived: bool) -> Result<SessionView> {
        let mut tx = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE sessions SET archived=? WHERE id=?")
            .bind(archived)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(database)?;
        if archived {
            Self::putAwayOutcomes(&mut tx, id).await?;
        }
        let _guard = tx.commit().await.map_err(database)?;
        self.session(id).await
    }

    pub async fn deleteSession(&self, id: &str) -> Result<()> {
        self.removeSession(id, false).await.map(drop)
    }

    /// Deletes a closed anonymous Session so nothing of it can be read again:
    /// its gateway calls keep their accounting under an anonymous owner and
    /// lose their results and recovery projections, the removed rows are
    /// overwritten, the write-ahead log is checkpointed, and artifact files no
    /// other record uses are removed.
    pub async fn eraseAnonymousSession(&self, id: &str) -> Result<()> {
        let hashes = self.removeSession(id, true).await?;
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.pool)
            .await
            .map_err(database)?;
        for hash in hashes {
            let used: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM artifacts WHERE sha256=?)")
                    .bind(&hash)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(database)?;
            if !used {
                match tokio::fs::remove_file(self.dataDir.join("artifacts").join(&hash)).await {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(Fault::new("artifact.storage", error.to_string()));
                    }
                    _ => (),
                }
            }
        }
        Ok(())
    }

    /// The anonymous Sessions on record, open or closed.
    pub async fn anonymousSessions(&self) -> Result<Vec<SessionView>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            sessionColumns!(),
            " FROM sessions WHERE anonymous ORDER BY createdAt"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter().map(crate::sessions::sessionRow).collect()
    }

    /// Removes a closed Session's records and returns the artifact files they named.
    async fn removeSession(&self, id: &str, erase: bool) -> Result<Vec<String>> {
        let mut tx = self.write.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
            .bind(id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("closed") => (),
            _ => {
                return Err(Fault::new(
                    "session.invalidTransition",
                    "Close the session before deletion",
                ));
            }
        }
        // An uncertain attempt of a closed Session stays uncertain: nothing of the
        // Session can settle it. Its ledger row keeps the accounting, so it holds
        // the Session back only while a remote operation may still report.
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId
              WHERE json_extract(c.body,'$.spec.intent.owner.sessionId')=?1 AND a.state NOT IN ('settled','cancelled')
              AND NOT (a.state='uncertain' AND NOT EXISTS(SELECT 1 FROM gatewayRemoteOperations o WHERE o.attemptId=a.id)))
              OR EXISTS(SELECT 1 FROM jobs WHERE sessionId=?1 AND state='reconcileRequired')
              OR EXISTS(SELECT 1 FROM runs WHERE sessionId=?1 AND state='reconcileRequired')
              OR EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=?1 AND state='reconcileRequired')
              OR EXISTS(SELECT 1 FROM triggerFires WHERE sessionId=?1 AND state='pending')"
        ).bind(id).fetch_one(&mut **tx).await.map_err(database)?;
        if pending {
            return Err(Fault::new(
                "session.invalidTransition",
                "Resolve outstanding work before deletion",
            ));
        }
        let hashes: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT sha256 FROM artifacts WHERE sessionId=?")
                .bind(id)
                .fetch_all(&mut **tx)
                .await
                .map_err(database)?;
        if erase {
            let anonymous: bool = sqlx::query_scalar("SELECT anonymous FROM sessions WHERE id=?")
                .bind(id)
                .fetch_one(&mut **tx)
                .await
                .map_err(database)?;
            if !anonymous {
                return Err(Fault::new(
                    "session.invalidTransition",
                    "Session is not anonymous",
                ));
            }
            // Overwrites what this transaction removes, in the file and its log.
            sqlx::query("PRAGMA secure_delete=ON")
                .execute(&mut **tx)
                .await
                .map_err(database)?;
            for statement in include_str!("sessionErasure.sql")
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                sqlx::query(statement)
                    .bind(id)
                    .execute(&mut **tx)
                    .await
                    .map_err(database)?;
            }
        }
        // Each statement binds the same Session ID. FK enforcement stays on throughout.
        for statement in include_str!("sessionRemoval.sql")
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sqlx::query(statement)
                .bind(id)
                .execute(&mut **tx)
                .await
                .map_err(database)?;
        }
        if erase {
            sqlx::query("PRAGMA secure_delete=OFF")
                .execute(&mut **tx)
                .await
                .map_err(database)?;
        }
        tx.commit().await.map_err(database)?;
        Ok(hashes)
    }
}
