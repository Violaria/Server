//! Known remote main turns can resume the original Run, never create a replacement.
use super::*;
use ArmillaryCore::SamplingReservation;
fn conflict() -> Fault {
    Fault::new(
        "run.recoveryConflict",
        "Original Run no longer matches its remote operation checkpoint",
    )
}
async fn pending(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
) -> Result<Option<(SamplingReservation, String)>> {
    let rows = sqlx::query("SELECT b.Id,b.ReservedTokens,a.Id AS AttemptId,EXISTS(SELECT 1 FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=a.Id AND json_extract(o.Body,'$.cancelReason') IS NULL) AS Known FROM BudgetSamples b LEFT JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id WHERE b.Owner=? AND b.Kind='main' AND b.OutputTokens IS NULL LIMIT 2")
        .bind(format!("run:{run}")).fetch_all(&mut **transaction).await.map_err(database)?;
    if rows.len() != 1 || !rows[0].get::<bool, _>("Known") {
        return Ok(None);
    }
    let row = &rows[0];
    Ok(Some((
        SamplingReservation {
            id: row.get("Id"),
            tokens: row.get::<i64, _>("ReservedTokens") as u64,
        },
        row.get("AttemptId"),
    )))
}
impl StoreJournal {
    pub(crate) async fn pendingRemoteSample(&self) -> Result<Option<SamplingReservation>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let sample = pending(&mut transaction, &self.runId).await?;
        transaction.rollback().await.map_err(database)?;
        Ok(sample.map(|sample| sample.0))
    }
}
impl Store {
    /// Bounded scan. Claim rechecks the complete state under the write lock.
    pub async fn recoverableRemoteRuns(
        &self,
        after: i64,
        limit: u64,
    ) -> Result<Vec<(i64, String, String)>> {
        if after < 0 || !(1..=100).contains(&limit) {
            return Err(invalid("Invalid remote recovery page"));
        }
        sqlx::query_as("SELECT r.rowid,r.SessionId,r.Id FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.rowid>? AND (EXISTS(SELECT 1 FROM RunApprovalTurns t WHERE t.RunId=r.Id AND t.NeedsWorker=1 AND t.RunId IN (SELECT RunId FROM RecoverableApprovalTurns)) OR (s.State='active' AND r.State='interrupted' AND (EXISTS(SELECT 1 FROM BudgetSamples b JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id JOIN GatewayRemoteOperations o ON o.AttemptId=a.Id JOIN GatewayOperationContexts c ON c.AttemptId=a.Id JOIN GatewayOperationRequests q ON q.AttemptId=a.Id WHERE b.Owner='run:'||r.Id AND b.Kind='main' AND b.OutputTokens IS NULL AND json_extract(o.Body,'$.cancelReason') IS NULL AND c.DeadlineMs>?) OR EXISTS(SELECT 1 FROM SummaryPrograms p WHERE p.RunId=r.Id AND p.State='active')))) ORDER BY r.rowid LIMIT ?")
            .bind(after).bind(crate::MemoryFederation::nowMs() as i64).bind(limit as i64).fetch_all(&self.pool).await.map_err(database)
    }
    pub async fn recoverRemoteRun(&self, session: &str, run: &str) -> Result<RunView> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let row = sqlx::query(concat!(
            "SELECT ",
            runColumns!(),
            ", (SELECT State FROM Sessions WHERE Id=Runs.SessionId) AS SessionState",
            " FROM Runs WHERE Id=? AND SessionId=?"
        ))
        .bind(run)
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(conflict)?;
        let parked = sqlx::query("UPDATE RunApprovalTurns SET NeedsWorker=0 WHERE NeedsWorker=1 AND RunId=? AND RunId IN (SELECT t.RunId FROM RecoverableApprovalTurns t WHERE t.SessionId=?)")
            .bind(run).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if parked == 1 {
            sqlx::query("UPDATE Runs SET State='queued',Error=NULL WHERE Id=?")
                .bind(run)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            eventTransaction(
                &mut transaction,
                session,
                Some(run),
                None,
                "run.state",
                json!({"runId":run,"state":"queued","reason":"approvalRecovery"}),
            )
            .await?;
            let mut claimed = runRow(&row)?;
            claimed.state = RunState::Queued;
            claimed.error = None;
            transaction.commit().await.map_err(database)?;
            return Ok(claimed);
        }
        let original: RunRequest = decode(row.get("Request"))?;
        let summary = summaryCheckpoint(&mut transaction, session, run).await?;
        if row.get::<&str, _>("State") != "interrupted"
            || row.get::<&str, _>("SessionState") != "active"
            || original.workflow.is_some()
            || (original.compaction.is_some() && !summary)
        {
            return Err(conflict());
        }
        let latest: String =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(session)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=? AND State IN ('queued','running','awaitingPermission','reconcileRequired')) OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=? AND State='reconcileRequired') OR EXISTS(SELECT 1 FROM Calls WHERE RunId=? AND Result IS NULL) OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=? AND State='reconcileRequired') OR EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?)")
            .bind(session).bind(session).bind(run).bind(session).bind(run).fetch_one(&mut **transaction).await.map_err(database)?;
        if latest != run || blocked {
            return Err(conflict());
        }
        let mut recoveredAttempt = None;
        if summary {
            if pending(&mut transaction, run).await?.is_some() {
                return Err(conflict());
            }
        } else {
            let (_, id) = pending(&mut transaction, run).await?.ok_or_else(conflict)?;
            let attempt = attemptTransaction(&mut transaction, &id).await?;
            let call = callTransaction(&mut transaction, &attempt.callId).await?;
            if call.spec.intent.purpose != GatewayPurpose::Generate
                || !matches!(&call.spec.intent.owner, GatewayCallOwner::Run(owner) if owner.sessionId == session && owner.runId == run)
                || !matches!(
                    attempt.state,
                    GatewayAttemptState::Dispatched
                        | GatewayAttemptState::Streaming
                        | GatewayAttemptState::Uncertain
                )
            {
                return Err(conflict());
            }
            let terminal: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=? AND json_type(Body,'$.payload.remoteTermination') IS NOT NULL)")
            .bind(&id).fetch_one(&mut **transaction).await.map_err(database)?;
            if terminal {
                return Err(conflict());
            }
            OperationContext::check(&mut transaction, &call, &attempt)
                .await?
                .ok_or_else(conflict)?;
            Execution::checkWorkspace(&mut transaction, &call).await?;
            currentTarget(&mut transaction, &attempt.decision).await?;
            recoveredAttempt = Some(id);
        }
        let account = crate::Budgets::runAccount(&mut transaction, session, run).await?;
        crate::Budgets::state(&mut transaction, &account)
            .await?
            .deadline()?;
        let closed: bool = sqlx::query_scalar("SELECT Closed FROM AgentBudgetAccounts WHERE Id=?")
            .bind(account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if closed {
            return Err(conflict());
        }
        sqlx::query("UPDATE Runs SET State='queued',Error=NULL WHERE Id=?")
            .bind(run)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(&mut transaction, session, Some(run), None, "run.state", json!({"runId":run,"state":"queued","reason":if summary {"summaryProgramRecovery"} else {"remoteOperationRecovery"},"attemptId":recoveredAttempt})).await?;
        let mut view = runRow(&row)?;
        view.state = RunState::Queued;
        view.error = None;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
}

async fn summaryCheckpoint(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<bool> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SummaryPrograms WHERE RunId=? AND State='active'")
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let Some(body) = body else { return Ok(false) };
    let program: ArmillaryCore::SummaryProgram = decode(&body)?;
    if program.original.sessionId != session
        || program.original.runId != run
        || program.sourceDigest
            != ArmillaryCore::Compaction::sourceDigest(
                &crate::Compaction::projection(transaction, session).await?,
            )
    {
        return Err(conflict());
    }
    if let Some(id) = &program.automaticId {
        let open: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AutomaticCompactionAttempts s JOIN AgentBudgetAccounts a ON a.Id='summary:'||s.Id WHERE s.Id=? AND s.RunId=? AND s.State='started' AND a.Closed=0)")
            .bind(id).bind(run).fetch_one(&mut **transaction).await.map_err(database)?;
        if !open {
            return Err(conflict());
        }
    }
    if let Some(step) = &program.pending {
        let row = sqlx::query("SELECT b.OutputTokens,a.Id AS AttemptId FROM BudgetSamples b LEFT JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id WHERE b.Owner=? AND b.Id=? AND b.Kind='summary' AND b.ReservedTokens=?")
            .bind(format!("run:{run}")).bind(&step.sampleId).bind(step.tokens as i64).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(conflict)?;
        if let Some(id) = row.get::<Option<String>, _>("AttemptId") {
            let attempt = attemptTransaction(transaction, &id).await?;
            if attempt.state == GatewayAttemptState::Cancelled
                && attempt.dispatchedAtUnixMs.is_none()
                && row.get::<Option<i64>, _>("OutputTokens") == Some(0)
            {
                return Ok(true);
            }
            if attempt.state == GatewayAttemptState::Prepared
                && attempt.dispatchedAtUnixMs.is_none()
            {
                return Ok(true);
            }
            let known: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=? AND json_extract(o.Body,'$.cancelReason') IS NULL) AND NOT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=? AND json_type(Body,'$.payload.remoteTermination') IS NOT NULL)")
                .bind(&id).bind(&id).fetch_one(&mut **transaction).await.map_err(database)?;
            if !known || row.get::<Option<i64>, _>("OutputTokens").is_some() {
                return Err(conflict());
            }
            let call = callTransaction(transaction, &attempt.callId).await?;
            if call.spec.intent.purpose != GatewayPurpose::Summarize
                || !matches!(&call.spec.intent.owner,GatewayCallOwner::Run(owner) if owner.sessionId==session && owner.runId==run)
            {
                return Err(conflict());
            }
            OperationContext::check(transaction, &call, &attempt)
                .await?
                .ok_or_else(conflict)?;
            Execution::checkWorkspace(transaction, &call).await?;
            currentTarget(transaction, &attempt.decision).await?;
        } else if row.get::<Option<i64>, _>("OutputTokens").is_some() {
            return Err(conflict());
        }
    }
    Ok(true)
}
