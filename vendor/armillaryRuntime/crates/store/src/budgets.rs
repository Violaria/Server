//! One transaction ledger for main Runs, summary scopes and delegated executions.
//! Accounts record only their own samples; parents hold child allowances/costs.
use super::*;
use armillaryCore::{BudgetState, ModelOutput, SamplingKind, SamplingReservation};
use chrono::{DateTime, SecondsFormat, Utc};

fn now() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}
fn kindName(kind: SamplingKind) -> &'static str {
    match kind {
        SamplingKind::Main => "main",
        SamplingKind::Summary => "summary",
    }
}
pub(crate) async fn state(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
) -> Result<BudgetState> {
    let row = sqlx::query("SELECT * FROM agentBudgetAccounts WHERE id=?")
        .bind(account)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("budget.missing", "Execution has no durable budget account"))?;
    Ok(BudgetState {
        limitTokens: row.get::<i64, _>("limitTokens") as u64,
        ownTokens: row.get::<i64, _>("ownTokens") as u64,
        reservedTokens: row.get::<i64, _>("reservedTokens") as u64,
        delegatedTokens: row.get::<i64, _>("delegatedTokens") as u64,
        turns: row.get::<i64, _>("turns") as u64,
        maxTurns: row.get::<i64, _>("maxTurns") as u64,
        deadlineAt: DateTime::parse_from_rfc3339(row.get("deadlineAt"))
            .map_err(database)?
            .with_timezone(&Utc),
    })
}
pub(crate) async fn runAccount(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<String> {
    sqlx::query_scalar("SELECT l.accountId FROM runBudgetLinks l JOIN agentBudgetAccounts a ON a.id=l.accountId JOIN runs r ON r.id=l.runId WHERE l.runId=? AND a.sessionId=? AND r.sessionId=?")
        .bind(run).bind(session).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?
        .ok_or_else(|| Fault::new("budget.missing", "Run has no durable budget account"))
}
pub(crate) async fn createAccount(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    session: &str,
    tokens: u64,
    turns: u64,
    deadline: DateTime<Utc>,
) -> Result<()> {
    sqlx::query("INSERT INTO agentBudgetAccounts(id,sessionId,limitTokens,maxTurns,deadlineAt) VALUES(?,?,?,?,?)")
        .bind(account).bind(session).bind(tokens as i64).bind(turns as i64)
        .bind(deadline.to_rfc3339_opts(SecondsFormat::Millis,true)).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}
pub(crate) async fn admitRun(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    budget: &Budget,
    prior: Option<&str>,
) -> Result<()> {
    let account = if let Some(prior) = prior {
        let account = runAccount(transaction, session, prior).await?;
        // Explicit retry carries the original account, including unknown samples,
        // live background holds and its original deadline. No refill on attachment.
        state(transaction, &account).await?.deadline()?;
        account
    } else {
        let account = format!("run:{run}");
        createAccount(
            transaction,
            &account,
            session,
            budget.maxOutputTokens,
            budget.maxTurns,
            now() + chrono::Duration::seconds(budget.timeoutSeconds as i64),
        )
        .await?;
        account
    };
    sqlx::query("INSERT INTO runBudgetLinks(runId,accountId) VALUES(?,?)")
        .bind(run)
        .bind(account)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
/// Reserve a child's whole envelope once. Its own sampling never charges parent
/// own_tokens again; terminal settlement replaces this hold with the actual cost.
pub(crate) async fn delegate(
    transaction: &mut Transaction<'_, Sqlite>,
    parent: &str,
    child: &str,
    session: &str,
    tokens: u64,
    turns: u64,
    deadline: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    let original = state(transaction, parent).await?;
    let deadline = deadline.min(original.deadlineAt);
    if deadline <= now() {
        return Err(Fault::new("agent.budget", "Origin deadline has expired"));
    }
    let changed = sqlx::query("UPDATE agentBudgetAccounts SET delegatedTokens=delegatedTokens+? WHERE id=? AND sessionId=? AND closed=0 AND ownTokens+reservedTokens+delegatedTokens+?<=limitTokens")
        .bind(tokens as i64).bind(parent).bind(session).bind(tokens as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "agent.budget",
            "Origin lacks unreserved delegation budget",
        ));
    }
    createAccount(transaction, child, session, tokens, turns, deadline).await?;
    sqlx::query("INSERT INTO budgetHolds(childAccount,parentAccount,allowance) VALUES(?,?,?)")
        .bind(child)
        .bind(parent)
        .bind(tokens as i64)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(deadline)
}
pub(crate) async fn reserve(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    owner: &str,
    id: &str,
    kind: SamplingKind,
    tokens: u64,
) -> Result<()> {
    let current = state(transaction, account).await?;
    current.deadline()?;
    if tokens == 0 || tokens > current.remainingTokens() {
        return Err(Fault::new(
            "budget.output",
            "Sampling exceeds the unreserved output budget",
        ));
    }
    let turn = if kind == SamplingKind::Main { 1i64 } else { 0 };
    if turn == 1 && current.turns >= current.maxTurns {
        return Err(Fault::new(
            "budget.turns",
            "Execution exhausted its persisted turn budget",
        ));
    }
    let changed=sqlx::query("UPDATE agentBudgetAccounts SET reservedTokens=reservedTokens+?,turns=turns+? WHERE id=? AND closed=0 AND ownTokens+reservedTokens+delegatedTokens+?<=limitTokens")
        .bind(tokens as i64).bind(turn).bind(account).bind(tokens as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "budget.closed",
            "Budget account no longer accepts sampling",
        ));
    }
    sqlx::query(
        "INSERT INTO budgetSamples(accountId,id,owner,kind,reservedTokens) VALUES(?,?,?,?,?)",
    )
    .bind(account)
    .bind(id)
    .bind(owner)
    .bind(kindName(kind))
    .bind(tokens as i64)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(())
}
/// Resolve a known receipt even after its account/ancestor holds were sealed.
/// The caller must atomically verify and mark the individual sampling receipt;
/// this helper alone is not idempotent and never reopens execution authority.
pub(crate) async fn chargeKnownReservation(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    reserved: u64,
    actual: u64,
) -> Result<()> {
    if actual > reserved || reserved > i64::MAX as u64 {
        return Err(Fault::new(
            "budget.output",
            "Known cost exceeds its reservation",
        ));
    }
    let changed = sqlx::query("UPDATE agentBudgetAccounts SET reservedTokens=reservedTokens-?,ownTokens=ownTokens+? WHERE id=? AND reservedTokens>=?")
        .bind(reserved as i64).bind(actual as i64).bind(account).bind(reserved as i64)
        .execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(database("Execution reservation is inconsistent"));
    }
    let refund = (reserved - actual) as i64;
    let mut account = account.to_owned();
    for _ in 0..64 {
        let parent: Option<String> = sqlx::query_scalar(
            "SELECT parentAccount FROM budgetHolds WHERE childAccount=? AND settled=1",
        )
        .bind(&account)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        let Some(parent) = parent else {
            return Ok(());
        };
        let changed = sqlx::query("UPDATE agentBudgetAccounts SET delegatedTokens=delegatedTokens-? WHERE id=? AND delegatedTokens>=?")
            .bind(refund).bind(&parent).bind(refund).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(database("Settled ancestor reservation is inconsistent"));
        }
        account = parent;
    }
    Err(database("Budget ancestry exceeds bound"))
}

pub(crate) async fn confirm(
    transaction: &mut Transaction<'_, Sqlite>,
    account: &str,
    owner: &str,
    reservation: &SamplingReservation,
    output: &ModelOutput,
) -> Result<bool> {
    crate::gatewayLedger::guardRemoteAccountCommit(transaction, account, &reservation.id).await?;
    if output.message.native.is_some() {
        let session: String =
            sqlx::query_scalar("SELECT sessionId FROM agentBudgetAccounts WHERE id=?")
                .bind(account)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        crate::native::validateTransaction(transaction, &session, &output.message).await?;
    }
    validate("Message", &json!(output.message))
        .map_err(|error| Fault::new("model.invalidMessage", error))?;
    if output.message.role != "assistant" {
        return Err(Fault::new(
            "model.invalidMessage",
            "Model must return an assistant message",
        ));
    }
    let receipt = encode(&json!({"message":output.message,"outputTokens":output.outputTokens}))?;
    let fingerprint = digest(receipt.as_bytes());
    let row=sqlx::query("SELECT reservedTokens,outputTokens,resultDigest FROM budgetSamples WHERE accountId=? AND owner=? AND id=?")
        .bind(account).bind(owner).bind(&reservation.id).fetch_optional(&mut **transaction).await.map_err(database)?
        .ok_or_else(||Fault::new("budget.reservation", "Sampling reservation does not belong to this execution"))?;
    let reserved = row.get::<i64, _>("reservedTokens") as u64;
    if reservation.tokens != reserved || output.outputTokens > reserved {
        return Err(Fault::new(
            "budget.output",
            "Receipt exceeds or changes its sampling reservation",
        ));
    }
    if let Some(saved) = row.get::<Option<String>, _>("resultDigest") {
        if saved == fingerprint {
            return Ok(false);
        }
        return Err(Fault::new(
            "budget.receiptConflict",
            "Sampling has a different confirmed receipt",
        ));
    }
    let changed=sqlx::query("UPDATE agentBudgetAccounts SET reservedTokens=reservedTokens-?,ownTokens=ownTokens+? WHERE id=? AND closed=0 AND reservedTokens>=?")
        .bind(reserved as i64).bind(output.outputTokens as i64).bind(account).bind(reserved as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "budget.closed",
            "Sampling account is already settled",
        ));
    }
    sqlx::query(
        "UPDATE budgetSamples SET outputTokens=?,resultDigest=? WHERE accountId=? AND id=?",
    )
    .bind(output.outputTokens as i64)
    .bind(fingerprint)
    .bind(account)
    .bind(&reservation.id)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    crate::gatewayLedger::confirmedAccount(transaction, account, &reservation.id, output).await?;
    Ok(true)
}
/// Sealing prevents a late sample from changing a hold already returned upstream.
/// Unknown reservations remain charged. A completed parent waits for live children
/// before its own hold can settle; their final refund propagates to the root once.
pub(crate) async fn close(transaction: &mut Transaction<'_, Sqlite>, account: &str) -> Result<()> {
    sqlx::query("UPDATE agentBudgetAccounts SET closed=1 WHERE id=?")
        .bind(account)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    let mut account = account.to_owned();
    for _ in 0..64 {
        let closed: bool = sqlx::query_scalar("SELECT closed FROM agentBudgetAccounts WHERE id=?")
            .bind(&account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let live: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM budgetHolds WHERE parentAccount=? AND settled=0)",
        )
        .bind(&account)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if !closed || live {
            return Ok(());
        }
        let hold = sqlx::query(
            "SELECT parentAccount,allowance FROM budgetHolds WHERE childAccount=? AND settled=0",
        )
        .bind(&account)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        let Some(hold) = hold else {
            return Ok(());
        };
        let charged = state(transaction, &account).await?.chargedTokens();
        let allowance = hold.get::<i64, _>("allowance") as u64;
        let refund = allowance
            .checked_sub(charged)
            .ok_or_else(|| database("Delegation account exceeds its hold"))?;
        let parent: String = hold.get("parentAccount");
        let changed=sqlx::query("UPDATE agentBudgetAccounts SET delegatedTokens=delegatedTokens-? WHERE id=? AND delegatedTokens>=?")
            .bind(refund as i64).bind(&parent).bind(refund as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(database("Parent delegation hold is inconsistent"));
        }
        sqlx::query("UPDATE budgetHolds SET settled=1 WHERE childAccount=? AND settled=0")
            .bind(&account)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        account = parent;
    }
    Err(database("Budget ancestry exceeds its bound"))
}

impl StoreJournal {
    pub(crate) async fn samplingState(&self) -> Result<BudgetState> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let account = runAccount(&mut transaction, &self.sessionId, &self.runId).await?;
        state(&mut transaction, &account).await
    }
    pub(crate) async fn samplingGuard(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        dispatch: bool,
    ) -> Result<SessionSnapshot> {
        let row=sqlx::query("SELECT r.state,r.snapshot,s.state AS sessionState,EXISTS(SELECT 1 FROM runCancelIntents WHERE runId=r.id) AS cancelled FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? AND r.sessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        if row.get::<&str, _>("state") != "running" {
            return Err(Fault::new("budget.owner", "Run no longer owns sampling"));
        }
        if dispatch {
            if row.get::<i64, _>("cancelled") != 0
                || matches!(row.get::<&str, _>("sessionState"), "closing" | "closed")
            {
                return Err(Fault::cancelled());
            }
            if row.get::<&str, _>("sessionState") != "active" {
                return Err(Fault::new(
                    "budget.paused",
                    "Session paused before sampling",
                ));
            }
        }
        decode(row.get("snapshot"))
    }
    pub(crate) async fn reserveSample(
        &self,
        kind: SamplingKind,
        tokens: u64,
        selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let sampleId = id();
        let reference = self
            .reserveSampleTransaction(&mut transaction, kind, tokens, &sampleId, selection)
            .await?;
        transaction.commit().await.map_err(database)?;
        Ok(SamplingReservation {
            id: reference.reservationId,
            tokens,
        })
    }
    pub(crate) async fn reserveSampleTransaction(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        kind: SamplingKind,
        tokens: u64,
        sampleId: &str,
        selection: Option<&str>,
    ) -> Result<GatewayExecutionBudgetRef> {
        let snapshot = self.samplingGuard(transaction, true).await?;
        let snapshot = crate::compaction::selectedSnapshot(
            transaction,
            &snapshot,
            &self.sessionId,
            &self.runId,
            selection,
        )
        .await?;
        let mut account = runAccount(transaction, &self.sessionId, &self.runId).await?;
        let owner = format!("run:{}", self.runId);
        let cap = match kind {
            SamplingKind::Main => snapshot.binding.maxOutputTokens,
            SamplingKind::Summary => {
                let policy = snapshot.recipe.compaction.as_ref().ok_or_else(|| {
                    Fault::new("compaction.disabled", "Session has no summary policy")
                })?;
                let active: Option<String> = sqlx::query_scalar(
                    "SELECT id FROM automaticCompactionAttempts WHERE runId=? AND state='started'",
                )
                .bind(&self.runId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
                if let Some(id) = active {
                    account = format!("summary:{id}");
                }
                policy
                    .maxSummaryTokens
                    .min(snapshot.binding.maxOutputTokens)
            }
        };
        if tokens > cap {
            return Err(Fault::new(
                "budget.output",
                "Sampling exceeds its configured per-call limit",
            ));
        }
        reserve(transaction, &account, &owner, sampleId, kind, tokens).await?;
        if kind == SamplingKind::Main {
            crate::modelSelectors::sampling::reserve(
                transaction,
                &snapshot,
                &self.inferenceAuthority()?.owner,
                &SamplingReservation {
                    id: sampleId.into(),
                    tokens,
                },
                crate::modelSelectors::sampling::OwnerBudget::Account(&account),
            )
            .await?;
        }
        Ok(GatewayExecutionBudgetRef {
            accountId: account,
            reservationId: sampleId.into(),
            reservedOutputTokens: tokens,
        })
    }
    pub(crate) async fn commitSample(
        &self,
        reservation: &SamplingReservation,
        output: &ModelOutput,
    ) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.samplingGuard(&mut transaction, false).await?;
        let owner = format!("run:{}", self.runId);
        let row = sqlx::query("SELECT accountId,kind FROM budgetSamples WHERE owner=? AND id=?")
            .bind(&owner)
            .bind(&reservation.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("budget.reservation", "Sampling reservation is absent"))?;
        if confirm(
            &mut transaction,
            row.get("accountId"),
            &owner,
            reservation,
            output,
        )
        .await?
            && row.get::<&str, _>("kind") == "main"
        {
            let mut message = output.message.clone();
            message.id = format!("model:{}:{}", self.runId, reservation.id);
            messageTransaction(&mut transaction, &self.sessionId, &self.runId, &message).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

/// Finish refunds whose child account closed before its hold settled.
pub(crate) async fn recover(store: &Store) -> Result<()> {
    let mut transaction = store.write.begin(&store.pool).await.map_err(database)?;
    let accounts:Vec<String>=sqlx::query_scalar("SELECT h.childAccount FROM budgetHolds h JOIN agentBudgetAccounts a ON a.id=h.childAccount WHERE a.closed=1 AND h.settled=0")
        .fetch_all(&mut **transaction).await.map_err(database)?;
    for account in accounts {
        close(&mut transaction, &account).await?;
    }
    transaction.commit().await.map_err(database)?;
    Ok(())
}
