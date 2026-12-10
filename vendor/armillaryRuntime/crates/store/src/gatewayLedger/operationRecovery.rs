//! Known remote main turns can resume the original Run, never create a replacement.
use super::*;
use armillaryCore::SamplingReservation;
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
    let rows = sqlx::query("SELECT b.id,b.reservedTokens,a.id AS attemptId,EXISTS(SELECT 1 FROM gatewayRemoteOperations o JOIN gatewayOperationContexts c ON c.attemptId=o.attemptId JOIN gatewayOperationRequests q ON q.attemptId=o.attemptId WHERE o.attemptId=a.id AND json_extract(o.body,'$.cancelReason') IS NULL) AS known FROM budgetSamples b LEFT JOIN gatewayAttempts a ON a.budgetAccount=b.accountId AND a.budgetSample=b.id WHERE b.owner=? AND b.kind='main' AND b.outputTokens IS NULL LIMIT 2")
        .bind(format!("run:{run}")).fetch_all(&mut **transaction).await.map_err(database)?;
    if rows.len() != 1 || !rows[0].get::<bool, _>("known") {
        return Ok(None);
    }
    let row = &rows[0];
    Ok(Some((
        SamplingReservation {
            id: row.get("id"),
            tokens: row.get::<i64, _>("reservedTokens") as u64,
        },
        row.get("attemptId"),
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
        sqlx::query_as("SELECT r.rowid,r.sessionId,r.id FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.rowid>? AND (EXISTS(SELECT 1 FROM runApprovalTurns t WHERE t.runId=r.id AND t.needsWorker=1 AND t.runId IN (SELECT runId FROM recoverableApprovalTurns)) OR (s.state='active' AND r.state='interrupted' AND (EXISTS(SELECT 1 FROM budgetSamples b JOIN gatewayAttempts a ON a.budgetAccount=b.accountId AND a.budgetSample=b.id JOIN gatewayRemoteOperations o ON o.attemptId=a.id JOIN gatewayOperationContexts c ON c.attemptId=a.id JOIN gatewayOperationRequests q ON q.attemptId=a.id WHERE b.owner='run:'||r.id AND b.kind='main' AND b.outputTokens IS NULL AND json_extract(o.body,'$.cancelReason') IS NULL AND c.deadlineMs>?) OR EXISTS(SELECT 1 FROM summaryPrograms p WHERE p.runId=r.id AND p.state='active')))) ORDER BY r.rowid LIMIT ?")
            .bind(after).bind(crate::memoryFederation::nowMs() as i64).bind(limit as i64).fetch_all(&self.pool).await.map_err(database)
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
            ", (SELECT state FROM sessions WHERE id=runs.sessionId) AS sessionState",
            " FROM runs WHERE id=? AND sessionId=?"
        ))
        .bind(run)
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(conflict)?;
        let parked = sqlx::query("UPDATE runApprovalTurns SET needsWorker=0 WHERE needsWorker=1 AND runId=? AND runId IN (SELECT t.runId FROM recoverableApprovalTurns t WHERE t.sessionId=?)")
            .bind(run).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if parked == 1 {
            sqlx::query("UPDATE runs SET state='queued',error=NULL WHERE id=?")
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
        let original: RunRequest = decode(row.get("request"))?;
        let summary = summaryCheckpoint(&mut transaction, session, run).await?;
        if row.get::<&str, _>("state") != "interrupted"
            || row.get::<&str, _>("sessionState") != "active"
            || original.workflow.is_some()
            || (original.compaction.is_some() && !summary)
        {
            return Err(conflict());
        }
        let latest: String =
            sqlx::query_scalar("SELECT id FROM runs WHERE sessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(session)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runs WHERE sessionId=? AND state IN ('queued','running','awaitingPermission','reconcileRequired')) OR EXISTS(SELECT 1 FROM jobs WHERE sessionId=? AND state='reconcileRequired') OR EXISTS(SELECT 1 FROM calls WHERE runId=? AND result IS NULL) OR EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=? AND state='reconcileRequired') OR EXISTS(SELECT 1 FROM runCancelIntents WHERE runId=?)")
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
            let terminal: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayResponses WHERE attemptId=? AND json_type(body,'$.payload.remoteTermination') IS NOT NULL)")
            .bind(&id).fetch_one(&mut **transaction).await.map_err(database)?;
            if terminal {
                return Err(conflict());
            }
            operationContext::check(&mut transaction, &call, &attempt)
                .await?
                .ok_or_else(conflict)?;
            execution::checkWorkspace(&mut transaction, &call).await?;
            currentTarget(&mut transaction, &attempt.decision).await?;
            recoveredAttempt = Some(id);
        }
        let account = crate::budgets::runAccount(&mut transaction, session, run).await?;
        crate::budgets::state(&mut transaction, &account)
            .await?
            .deadline()?;
        let closed: bool = sqlx::query_scalar("SELECT closed FROM agentBudgetAccounts WHERE id=?")
            .bind(account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if closed {
            return Err(conflict());
        }
        sqlx::query("UPDATE runs SET state='queued',error=NULL WHERE id=?")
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
        sqlx::query_scalar("SELECT body FROM summaryPrograms WHERE runId=? AND state='active'")
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let Some(body) = body else { return Ok(false) };
    let program: armillaryCore::SummaryProgram = decode(&body)?;
    if program.original.sessionId != session
        || program.original.runId != run
        || program.sourceDigest
            != armillaryCore::compaction::sourceDigest(
                &crate::compaction::projection(transaction, session).await?,
            )
    {
        return Err(conflict());
    }
    if let Some(id) = &program.automaticId {
        let open: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM automaticCompactionAttempts s JOIN agentBudgetAccounts a ON a.id='summary:'||s.id WHERE s.id=? AND s.runId=? AND s.state='started' AND a.closed=0)")
            .bind(id).bind(run).fetch_one(&mut **transaction).await.map_err(database)?;
        if !open {
            return Err(conflict());
        }
    }
    if let Some(step) = &program.pending {
        let row = sqlx::query("SELECT b.outputTokens,a.id AS attemptId FROM budgetSamples b LEFT JOIN gatewayAttempts a ON a.budgetAccount=b.accountId AND a.budgetSample=b.id WHERE b.owner=? AND b.id=? AND b.kind='summary' AND b.reservedTokens=?")
            .bind(format!("run:{run}")).bind(&step.sampleId).bind(step.tokens as i64).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(conflict)?;
        if let Some(id) = row.get::<Option<String>, _>("attemptId") {
            let attempt = attemptTransaction(transaction, &id).await?;
            if attempt.state == GatewayAttemptState::Cancelled
                && attempt.dispatchedAtUnixMs.is_none()
                && row.get::<Option<i64>, _>("outputTokens") == Some(0)
            {
                return Ok(true);
            }
            if attempt.state == GatewayAttemptState::Prepared
                && attempt.dispatchedAtUnixMs.is_none()
            {
                return Ok(true);
            }
            let known: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayRemoteOperations o JOIN gatewayOperationContexts c ON c.attemptId=o.attemptId JOIN gatewayOperationRequests q ON q.attemptId=o.attemptId WHERE o.attemptId=? AND json_extract(o.body,'$.cancelReason') IS NULL) AND NOT EXISTS(SELECT 1 FROM gatewayResponses WHERE attemptId=? AND json_type(body,'$.payload.remoteTermination') IS NOT NULL)")
                .bind(&id).bind(&id).fetch_one(&mut **transaction).await.map_err(database)?;
            if !known || row.get::<Option<i64>, _>("outputTokens").is_some() {
                return Err(conflict());
            }
            let call = callTransaction(transaction, &attempt.callId).await?;
            if call.spec.intent.purpose != GatewayPurpose::Summarize
                || !matches!(&call.spec.intent.owner,GatewayCallOwner::Run(owner) if owner.sessionId==session && owner.runId==run)
            {
                return Err(conflict());
            }
            operationContext::check(transaction, &call, &attempt)
                .await?
                .ok_or_else(conflict)?;
            execution::checkWorkspace(transaction, &call).await?;
            currentTarget(transaction, &attempt.decision).await?;
        } else if row.get::<Option<i64>, _>("outputTokens").is_some() {
            return Err(conflict());
        }
    }
    Ok(true)
}
