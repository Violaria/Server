use super::*;

pub(crate) async fn status(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<Option<AutomaticCompactionState>> {
    let row=sqlx::query("SELECT s.ConsecutiveFailures,a.Body FROM AutomaticCompactionState s JOIN AutomaticCompactionAttempts a ON a.SessionId=s.SessionId WHERE s.SessionId=? ORDER BY a.Ordinal DESC LIMIT 1")
        .bind(session).fetch_optional(&mut **transaction).await.map_err(database)?;
    row.map(|row| {
        Ok(AutomaticCompactionState {
            consecutiveFailures: row.get::<i64, _>("ConsecutiveFailures") as u64,
            lastAttempt: decode(row.get("Body"))?,
        })
    })
    .transpose()
}
pub(crate) async fn emitStatus(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<()> {
    if let Some(state) = status(transaction, session).await? {
        eventTransaction(
            transaction,
            session,
            Some(run),
            None,
            "extension.compaction.automatic",
            json!(state),
        )
        .await?;
    }
    Ok(())
}
pub(crate) async fn attempt(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
    id: &str,
) -> Result<AutomaticCompactionAttempt> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM AutomaticCompactionAttempts WHERE Id=? AND RunId=?")
            .bind(id)
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    decode(
        &body
            .ok_or_else(|| Fault::new("compaction.attempt", "Automatic attempt does not exist"))?,
    )
}
pub(crate) async fn save(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &AutomaticCompactionAttempt,
) -> Result<()> {
    sqlx::query("UPDATE AutomaticCompactionAttempts SET State=?,Body=? WHERE Id=?")
        .bind(&attempt.state)
        .bind(encode(attempt)?)
        .bind(&attempt.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
pub(crate) async fn fail(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
    id: &str,
    error: &Fault,
    interrupted: bool,
) -> Result<()> {
    let mut attempt = attempt(transaction, run, id).await?;
    if attempt.state != "started" {
        return Ok(());
    }
    crate::SummaryJournal::abandon(transaction, run).await?;
    attempt.state = if interrupted { "interrupted" } else { "failed" }.into();
    attempt.errorCode = Some(error.code.clone());
    let account = format!("summary:{}", attempt.id);
    crate::Budgets::state(transaction, &account).await?;
    crate::Budgets::close(transaction, &account).await?;
    attempt.chargedOutputTokens = crate::Budgets::state(transaction, &account)
        .await?
        .chargedTokens();
    save(transaction, &attempt).await?;
    sqlx::query("UPDATE AutomaticCompactionState SET ConsecutiveFailures=MIN(ConsecutiveFailures+1,9007199254740991) WHERE SessionId=?")
        .bind(&attempt.sessionId).execute(&mut **transaction).await.map_err(database)?;
    emitStatus(transaction, &attempt.sessionId, run).await
}
/// Run terminal transitions also settle any interrupted automatic reservation.
pub(crate) async fn settleRun(transaction: &mut Transaction<'_, Sqlite>, run: &str) -> Result<()> {
    let ids:Vec<String>=sqlx::query_scalar("SELECT Id FROM AutomaticCompactionAttempts WHERE RunId=? AND State='started' ORDER BY Ordinal")
        .bind(run).fetch_all(&mut **transaction).await.map_err(database)?;
    for id in ids {
        fail(
            transaction,
            run,
            &id,
            &Fault::new(
                "run.interrupted",
                "Run ended before automatic sampling settled",
            ),
            true,
        )
        .await?;
    }
    Ok(())
}
impl StoreJournal {
    pub(crate) async fn beginAutomatic(
        &self,
        attempt: &AutomaticCompactionAttempt,
    ) -> Result<bool> {
        ValidateDocument("AutomaticCompactionAttempt", &json!(attempt))
            .map_err(|error| Fault::new("compaction.attempt", error))?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let row=sqlx::query("SELECT r.State,r.Snapshot,r.Request,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        if matches!(row.get::<&str, _>("SessionState"), "paused" | "pausing")
            && row.get::<i64, _>("Cancelled") == 0
        {
            return Err(Fault::new(
                "compaction.paused",
                "Session paused before automatic reservation",
            ));
        }
        if row.get::<i64, _>("Cancelled") != 0 || row.get::<String, _>("SessionState") != "active" {
            return Err(Fault::cancelled());
        }
        let snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
        let snapshot = crate::Compaction::selectedSnapshot(
            &mut transaction,
            &snapshot,
            &self.sessionId,
            &self.runId,
            attempt.modelSelectionId.as_deref(),
        )
        .await?;
        let request: RunRequest = decode(row.get("Request"))?;
        let policy = snapshot
            .recipe
            .compaction
            .as_ref()
            .and_then(|policy| policy.automatic.as_ref())
            .ok_or_else(|| Fault::new("compaction.disabled", "Session has no automatic policy"))?;
        if row.get::<String, _>("State") != "running"
            || attempt.runId != self.runId
            || attempt.sessionId != self.sessionId
            || attempt.state != "started"
            || attempt.chargedOutputTokens != attempt.reservedOutputTokens
            || attempt.reservedOutputTokens
                > ArmillaryCore::Compaction::summaryBudget(
                    &snapshot,
                    snapshot.recipe.budget.maxOutputTokens,
                    true,
                )
            || attempt.inputTokens < attempt.thresholdTokens
            || request.workflow.is_some()
            || request.compaction.is_some()
        {
            return Err(Fault::new(
                "compaction.state",
                "Automatic attempt does not own a normal running Session",
            ));
        }
        let failures: Option<i64> = sqlx::query_scalar(
            "SELECT ConsecutiveFailures FROM AutomaticCompactionState WHERE SessionId=?",
        )
        .bind(&self.sessionId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM AutomaticCompactionAttempts WHERE RunId=?")
                .bind(&self.runId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        // A Session without a state row has not failed yet.
        if failures.unwrap_or(0) as u64 >= policy.maxConsecutiveFailures
            || count as u64 >= policy.maxAttemptsPerRun
        {
            return Ok(false);
        }
        let started:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AutomaticCompactionAttempts WHERE RunId=? AND State='started')")
            .bind(&self.runId).fetch_one(&mut **transaction).await.map_err(database)?;
        if started {
            return Err(Fault::new(
                "compaction.attempt",
                "Automatic sampling is already pending",
            ));
        }
        let source = Compaction::projection(&mut transaction, &self.sessionId).await?;
        if ArmillaryCore::Compaction::sourceDigest(&source) != attempt.sourceDigest {
            return Err(Fault::new(
                "compaction.stale",
                "Automatic source changed before reservation",
            ));
        }
        sqlx::query("INSERT OR IGNORE INTO AutomaticCompactionState(SessionId) VALUES(?)")
            .bind(&self.sessionId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query("INSERT INTO AutomaticCompactionAttempts(Id,SessionId,RunId,State,Body) VALUES(?,?,?,'started',?)")
            .bind(&attempt.id).bind(&self.sessionId).bind(&self.runId).bind(encode(attempt)?).execute(&mut **transaction).await.map_err(database)?;
        let parent =
            crate::Budgets::runAccount(&mut transaction, &self.sessionId, &self.runId).await?;
        let deadline = crate::Budgets::state(&mut transaction, &parent)
            .await?
            .deadlineAt;
        crate::Budgets::delegate(
            &mut transaction,
            &parent,
            &format!("summary:{}", attempt.id),
            &self.sessionId,
            attempt.reservedOutputTokens,
            0,
            deadline,
        )
        .await?;
        emitStatus(&mut transaction, &self.sessionId, &self.runId).await?;
        transaction.commit().await.map_err(database)?;
        Ok(true)
    }
    pub(crate) async fn failAutomatic(&self, id: &str, error: &Fault) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        fail(&mut transaction, &self.runId, id, error, false).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
