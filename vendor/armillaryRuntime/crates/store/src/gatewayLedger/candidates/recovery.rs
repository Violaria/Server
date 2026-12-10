use super::*;
use armillaryCore::{SamplingReservation, compaction::sourceDigest};

fn rejected() -> Fault {
    Fault::new(
        "run.recoveryConflict",
        "Run no longer matches its unpublished candidate checkpoint",
    )
}
fn fingerprint(run: &str, key: &str, request: &RunCandidateRecoveryRequest) -> Result<String> {
    crate::requireIdempotencyKey(key)?;
    validate("RunCandidateRecoveryRequest", &json!(request))
        .map_err(|_| Fault::new("request.invalid", "Invalid candidate recovery request"))?;
    Ok(digest(
        encode(&json!({"runId":run,"request":request}))?.as_bytes(),
    ))
}
async fn prior(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    key: &str,
    hash: &str,
) -> Result<Option<RunView>> {
    let row = sqlx::query(
        "SELECT requestHash,body FROM runCandidateRecoveries WHERE sessionId=? AND operationId=?",
    )
    .bind(session)
    .bind(key)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    row.map(|row| {
        if row.get::<&str, _>("requestHash") != hash {
            return Err(Fault::new(
                "idempotency.conflict",
                "Recovery key belongs to another request",
            ));
        }
        decode(row.get("body"))
    })
    .transpose()
}
async fn pending(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
) -> Result<Option<(SamplingReservation, String)>> {
    let rows = sqlx::query("SELECT b.id,b.reservedTokens,a.id AS attemptId,s.attemptId AS candidateAttempt FROM budgetSamples b LEFT JOIN gatewayAttempts a ON a.budgetAccount=b.accountId AND a.budgetSample=b.id LEFT JOIN modelCandidateSelections s ON s.attemptId=a.id WHERE b.owner=? AND b.kind='main' AND b.outputTokens IS NULL LIMIT 2")
        .bind(format!("run:{run}")).fetch_all(&mut **transaction).await.map_err(database)?;
    if rows.len() > 1 {
        return Err(rejected());
    }
    rows.first()
        .map(|rows| {
            let attempt: Option<String> = rows.get("candidateAttempt");
            Ok((
                SamplingReservation {
                    id: rows.get("id"),
                    tokens: rows.get::<i64, _>("reservedTokens") as u64,
                },
                attempt.ok_or_else(rejected)?,
            ))
        })
        .transpose()
}

impl StoreJournal {
    pub(crate) async fn pendingCandidateSample(&self) -> Result<Option<SamplingReservation>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        Ok(pending(&mut transaction, &self.runId)
            .await?
            .map(|value| value.0))
    }
}

impl Store {
    pub async fn lookupRunCandidateRecovery(
        &self,
        session: &str,
        run: &str,
        key: &str,
        request: &RunCandidateRecoveryRequest,
    ) -> Result<Option<RunView>> {
        let hash = fingerprint(run, key, request)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        prior(&mut transaction, session, key, &hash).await
    }
    pub async fn runRequest(&self, session: &str, run: &str) -> Result<RunRequest> {
        let body: Option<String> =
            sqlx::query_scalar("SELECT request FROM runs WHERE sessionId=? AND id=?")
                .bind(session)
                .bind(run)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        decode(
            &body
                .ok_or_else(|| Fault::new("run.notFound", "Run does not exist in this Session"))?,
        )
    }
    /// Resume only a captured candidate turn. This does not create input, refill a
    /// budget, change a model, or make an unknown external effect repeatable.
    pub async fn recoverRunCandidates(
        &self,
        session: &str,
        run: &str,
        key: &str,
        request: &RunCandidateRecoveryRequest,
    ) -> Result<(RunView, bool)> {
        let hash = fingerprint(run, key, request)?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        if let Some(saved) = prior(&mut transaction, session, key, &hash).await? {
            return Ok((saved, false));
        }
        let row = sqlx::query(concat!(
            "SELECT ", runColumns!(),
            ", (SELECT state FROM sessions WHERE id=runs.sessionId) AS sessionState, EXISTS(SELECT 1 FROM runCancelIntents WHERE runId=runs.id) AS cancelled",
            " FROM runs WHERE id=? AND sessionId=?"
        ))
            .bind(run).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(|| Fault::new("run.notFound", "Run does not exist in this Session"))?;
        if row.get::<&str, _>("state") != "interrupted"
            || row.get::<&str, _>("sessionState") != "active"
            || row.get::<bool, _>("cancelled")
        {
            return Err(rejected());
        }
        let original: RunRequest = decode(row.get("request"))?;
        if original.workflow.is_some() || original.compaction.is_some() {
            return Err(rejected());
        }
        let latest: String =
            sqlx::query_scalar("SELECT id FROM runs WHERE sessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(session)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runs WHERE sessionId=? AND state IN ('queued','running','awaitingPermission','reconcileRequired')) OR EXISTS(SELECT 1 FROM jobs WHERE sessionId=? AND state='reconcileRequired') OR EXISTS(SELECT 1 FROM calls WHERE runId=? AND result IS NULL) OR EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=? AND state='reconcileRequired')")
            .bind(session).bind(session).bind(run).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
        if latest != run || blocked {
            return Err(rejected());
        }
        let account = crate::budgets::runAccount(&mut transaction, session, run).await?;
        crate::budgets::state(&mut transaction, &account)
            .await?
            .deadline()?;
        let (_, attempt) = pending(&mut transaction, run).await?.ok_or_else(rejected)?;
        if attempt != request.attemptId {
            return Err(rejected());
        }
        let selection = load(&mut transaction, &attempt)
            .await?
            .ok_or_else(rejected)?;
        if selection.resultDigest != request.resultDigest {
            return Err(conflict());
        }
        let anchor: Option<String> = sqlx::query_scalar(
            "SELECT sourceDigest FROM modelCandidateRunAnchors WHERE attemptId=? AND runId=?",
        )
        .bind(&attempt)
        .bind(run)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        let source = crate::compaction::projection(&mut transaction, session).await?;
        if anchor.as_deref() != Some(sourceDigest(&source).as_str()) {
            return Err(rejected());
        }
        // A missing or modified response cannot turn recovery into fresh inference.
        let outcome = receipt(&mut transaction, &attempt).await?;
        if responseDigest(&outcome.receipt())? != request.resultDigest {
            return Err(conflict());
        }
        sqlx::query("UPDATE runs SET state='queued',error=NULL WHERE id=?")
            .bind(run)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let mut view = runRow(&row)?;
        view.state = RunState::Queued;
        view.error = None;
        sqlx::query("INSERT INTO runCandidateRecoveries(sessionId,operationId,requestHash,body) VALUES(?,?,?,?)")
            .bind(session).bind(key).bind(hash).bind(encode(&view)?).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            Some(run),
            None,
            "run.state",
            json!({"runId":run,"state":"queued","reason":"candidateRecovery","attemptId":attempt}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok((view, true))
    }
}
