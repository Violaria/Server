//! Filing is independent of execution. Only a closed session can release its owned records.
use super::*;

/// What an anonymous Session is refused: anything that would outlive it.
pub(crate) fn AnonymousRefusal() -> Fault {
    Fault::New(
        "Session.Anonymous",
        "An anonymous Session keeps no memory, crons or triggers",
    )
}
/// Whether `session` is anonymous; a missing Session is not.
pub(crate) async fn AnonymousTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<bool> {
    Ok(
        sqlx::query_scalar::<_, bool>("SELECT Anonymous FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .unwrap_or(false),
    )
}

impl Store {
    /// Whether `session` is anonymous.
    pub async fn AnonymousSession(&self, Session: &str) -> Result<bool> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Anonymous = AnonymousTransaction(&mut Transaction, Session).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Anonymous)
    }
    pub async fn FileSession(&self, Id: &str, Archived: bool) -> Result<SessionView> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE Sessions SET Archived=? WHERE Id=?")
            .bind(Archived)
            .bind(Id)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        if Archived {
            Self::PutAwayOutcomes(&mut Tx, Id).await?;
        }
        let _Guard = Tx.Commit().await.map_err(Database)?;
        self.Session(Id).await
    }

    pub async fn DeleteSession(&self, Id: &str) -> Result<()> {
        self.RemoveSession(Id, false).await.map(drop)
    }

    /// Deletes a closed anonymous Session so nothing of it can be read again:
    /// its gateway calls keep their accounting under an anonymous owner and
    /// lose their results and recovery projections, the removed rows are
    /// overwritten, the write-ahead log is checkpointed, and artifact files no
    /// other record uses are removed.
    pub async fn EraseAnonymousSession(&self, Id: &str) -> Result<()> {
        let Hashes = self.RemoveSession(Id, true).await?;
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        for Hash in Hashes {
            let Used: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Artifacts WHERE Sha256=?)")
                    .bind(&Hash)
                    .fetch_one(&self.Pool)
                    .await
                    .map_err(Database)?;
            if !Used {
                match tokio::fs::remove_file(self.DataDir.join("artifacts").join(&Hash)).await {
                    Err(Error) if Error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(Fault::New("Artifact.Storage", Error.to_string()));
                    }
                    _ => (),
                }
            }
        }
        Ok(())
    }

    /// The anonymous Sessions on record, open or closed.
    pub async fn AnonymousSessions(&self) -> Result<Vec<SessionView>> {
        let Rows = sqlx::query(concat!(
            "SELECT ",
            SessionColumns!(),
            " FROM Sessions WHERE Anonymous ORDER BY CreatedAt"
        ))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Rows.iter().map(crate::Sessions::SessionRow).collect()
    }

    /// Removes a closed Session's records and returns the artifact files they named.
    async fn RemoveSession(&self, Id: &str, Erase: bool) -> Result<Vec<String>> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let State: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Id)
            .fetch_optional(&mut **Tx)
            .await
            .map_err(Database)?;
        match State.as_deref() {
            None => return Err(Fault::New("Session.NotFound", "Session does not exist")),
            Some("Closed") => (),
            _ => {
                return Err(Fault::New(
                    "Session.InvalidTransition",
                    "Close the session before deletion",
                ));
            }
        }
        // An uncertain attempt of a closed Session stays uncertain: nothing of the
        // Session can settle it. Its ledger row keeps the accounting, so it holds
        // the Session back only while a remote operation may still report.
        let Pending: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId
              WHERE json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?1 AND a.State NOT IN ('Settled','Cancelled')
              AND NOT (a.State='Uncertain' AND NOT EXISTS(SELECT 1 FROM GatewayRemoteOperations o WHERE o.AttemptId=a.Id)))
              OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=?1 AND State='ReconcileRequired')
              OR EXISTS(SELECT 1 FROM Runs WHERE SessionId=?1 AND State='ReconcileRequired')
              OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=?1 AND State='ReconcileRequired')
              OR EXISTS(SELECT 1 FROM TriggerFires WHERE SessionId=?1 AND State='Pending')"
        ).bind(Id).fetch_one(&mut **Tx).await.map_err(Database)?;
        if Pending {
            return Err(Fault::New(
                "Session.InvalidTransition",
                "Resolve outstanding work before deletion",
            ));
        }
        let Hashes: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT Sha256 FROM Artifacts WHERE SessionId=?")
                .bind(Id)
                .fetch_all(&mut **Tx)
                .await
                .map_err(Database)?;
        if Erase {
            let Anonymous: bool = sqlx::query_scalar("SELECT Anonymous FROM Sessions WHERE Id=?")
                .bind(Id)
                .fetch_one(&mut **Tx)
                .await
                .map_err(Database)?;
            if !Anonymous {
                return Err(Fault::New(
                    "Session.InvalidTransition",
                    "Session is not anonymous",
                ));
            }
            // Overwrites what this transaction removes, in the file and its log.
            sqlx::query("PRAGMA secure_delete=ON")
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
            for Statement in include_str!("sessionErasure.sql")
                .split(';')
                .map(str::trim)
                .filter(|S| !S.is_empty())
            {
                sqlx::query(Statement)
                    .bind(Id)
                    .execute(&mut **Tx)
                    .await
                    .map_err(Database)?;
            }
        }
        // Each statement binds the same Session ID. FK enforcement stays on throughout.
        for Statement in include_str!("sessionRemoval.sql")
            .split(';')
            .map(str::trim)
            .filter(|S| !S.is_empty())
        {
            sqlx::query(Statement)
                .bind(Id)
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
        }
        if Erase {
            sqlx::query("PRAGMA secure_delete=OFF")
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
        }
        Tx.Commit().await.map_err(Database)?;
        Ok(Hashes)
    }
}
