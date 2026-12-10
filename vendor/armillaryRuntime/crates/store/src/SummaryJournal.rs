//! Atomic summary sample/progress checkpoints, private to the execution journal.
use super::*;
use ArmillaryCore::{ModelOutput, SamplingKind, SamplingReservation, SummaryProgram, SummaryStep};
fn conflict() -> Fault {
    Fault::new(
        "compaction.program",
        "Summary program no longer matches its durable checkpoint",
    )
}
fn encodeProgram(program: &SummaryProgram) -> Result<String> {
    let body = encode(program)?;
    if body.len() > crate::Limits::SUMMARY_PROGRAM_BYTES {
        return Err(conflict());
    }
    Ok(body)
}
async fn load(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
) -> Result<Option<SummaryProgram>> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SummaryPrograms WHERE RunId=? AND State='active'")
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    body.as_deref().map(decode).transpose()
}
async fn save(transaction: &mut Transaction<'_, Sqlite>, program: &SummaryProgram) -> Result<()> {
    sqlx::query("UPDATE SummaryPrograms SET Body=? WHERE Id=? AND State='active'")
        .bind(encodeProgram(program)?)
        .bind(&program.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
impl StoreJournal {
    async fn guardSummary(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        program: &SummaryProgram,
    ) -> Result<()> {
        self.samplingGuard(transaction, true).await?;
        if program.original.runId != self.runId
            || program.original.sessionId != self.sessionId
            || program.split == 0
            || program.split as usize > program.original.messages.len()
            || program.sourceDigest
                != ArmillaryCore::Compaction::sourceDigest(&program.original.messages)
            || program.sourceDigest
                != ArmillaryCore::Compaction::sourceDigest(
                    &crate::Compaction::projection(transaction, &self.sessionId).await?,
                )
        {
            return Err(conflict());
        }
        ArmillaryCore::Compaction::validatePolicy(&program.original.snapshot)?;
        let account = crate::Budgets::runAccount(transaction, &self.sessionId, &self.runId).await?;
        crate::Budgets::state(transaction, &account)
            .await?
            .deadline()?;
        Ok(())
    }
    pub(crate) async fn RecoverActiveSummary(&self) -> Result<Option<SummaryProgram>> {
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        let Some(mut program) = load(&mut transaction, &self.runId).await? else {
            transaction.rollback().await.map_err(database)?;
            return Ok(None);
        };
        self.guardSummary(&mut transaction, &program).await?;
        if let Some(step) = program.pending.as_ref() {
            let sample =
                sqlx::query("SELECT OutputTokens FROM BudgetSamples WHERE Owner=? AND Id=?")
                    .bind(format!("run:{}", self.runId))
                    .bind(&step.sampleId)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if sample.get::<Option<i64>, _>("OutputTokens") == Some(0) {
                // Only proven unsent admission may reuse its refunded allowance.
                let unsent: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayAttempts WHERE BudgetSample=? AND State='cancelled' AND json_extract(Body,'$.dispatchedAtUnixMs') IS NULL) AND NOT EXISTS(SELECT 1 FROM GatewayAttempts WHERE BudgetSample=? AND json_extract(Body,'$.dispatchedAtUnixMs') IS NOT NULL)")
                    .bind(&step.sampleId).bind(&step.sampleId).fetch_one(&mut **transaction).await.map_err(database)?;
                if !unsent {
                    return Err(conflict());
                }
                let replacement = id();
                self.reserveSampleTransaction(
                    &mut transaction,
                    SamplingKind::Summary,
                    step.tokens,
                    &replacement,
                    program.sampling(),
                )
                .await?;
                program.pending.as_mut().unwrap().sampleId = replacement;
                save(&mut transaction, &program).await?;
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(Some(program))
    }
    pub(crate) async fn beginSummary(&self, proposed: &SummaryProgram) -> Result<SummaryProgram> {
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        self.guardSummary(&mut transaction, proposed).await?;
        if load(&mut transaction, &self.runId).await?.is_some()
            || proposed.done
            || proposed.pending.is_some()
            || proposed.used != 0
            || !proposed.steps.is_empty()
            || !proposed.summary.is_empty()
            || proposed.automaticId.is_some()
        {
            return Err(conflict());
        }
        let snapshot = self.samplingGuard(&mut transaction, true).await?;
        let snapshot = crate::Compaction::selectedSnapshot(
            &mut transaction,
            &snapshot,
            &self.sessionId,
            &self.runId,
            proposed.selection(),
        )
        .await?;
        if snapshot.binding != proposed.original.snapshot.binding
            || snapshot.instance != proposed.original.snapshot.instance
            || snapshot.recipe.compaction != proposed.original.snapshot.recipe.compaction
        {
            return Err(conflict());
        }
        let policy = snapshot.recipe.compaction.as_ref().ok_or_else(conflict)?;
        // Summaries on a summary Route are limited by both models.
        let summarizer = match proposed.summarySelectionId.as_deref() {
            Some(selection) => {
                let original = self.samplingGuard(&mut transaction, true).await?;
                crate::Compaction::selectedSnapshot(
                    &mut transaction,
                    &original,
                    &self.sessionId,
                    &self.runId,
                    Some(selection),
                )
                .await?
            }
            None => snapshot.clone(),
        };
        let total = |snapshot: &SessionSnapshot| {
            ArmillaryCore::Compaction::summaryBudget(
                snapshot,
                proposed.original.remainingTokens,
                proposed.automatic,
            )
        };
        let split =
            ArmillaryCore::Compaction::split(&proposed.original.messages, policy.keepRecentRounds)?;
        if proposed.total != total(&snapshot).min(total(&summarizer))
            || proposed.perCall
                != policy
                    .maxSummaryTokens
                    .min(summarizer.binding.maxOutputTokens)
            // Retained rounds that leave no room for a summary are summarized too.
            || (proposed.split as usize != split
                && proposed.split as usize != proposed.original.messages.len())
        {
            return Err(conflict());
        }
        let mut program = proposed.clone();
        let automatic: Option<String> = sqlx::query_scalar(
            "SELECT Id FROM AutomaticCompactionAttempts WHERE RunId=? AND State='started'",
        )
        .bind(&self.runId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if program.automatic != automatic.is_some() {
            return Err(conflict());
        }
        program.automaticId = automatic;
        sqlx::query("INSERT INTO SummaryPrograms(Id,RunId,State,Body) VALUES(?,?,'active',?)")
            .bind(&program.id)
            .bind(&self.runId)
            .bind(encodeProgram(&program)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(program)
    }
    pub(crate) async fn stageSummary(
        &self,
        expected: &SummaryProgram,
        step: &SummaryStep,
    ) -> Result<SummaryProgram> {
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        self.guardSummary(&mut transaction, expected).await?;
        if load(&mut transaction, &self.runId).await?.as_ref() != Some(expected)
            || expected.pending.is_some()
            || expected.done
            || step.tokens == 0
            || step.tokens != expected.nextBudget()
            || !step.sampleId.is_empty()
            || step.input.is_empty()
        {
            return Err(conflict());
        }
        if expected.chunked {
            let chunked = expected
                .original
                .snapshot
                .recipe
                .compaction
                .as_ref()
                .and_then(|policy| policy.chunked.as_ref())
                .ok_or_else(conflict)?;
            if expected.steps.len() as u64 >= chunked.maxCalls
                || step.end <= expected.offset()
                || step.end > expected.sourceBytes
                || step.measurement.as_ref().is_none_or(|measurement| {
                    !measurement.fits || measurement.reservedOutputTokens != step.tokens
                })
            {
                return Err(conflict());
            }
        } else if step.end != 0 || step.measurement.is_some() {
            return Err(conflict());
        }
        let mut next = expected.clone();
        let mut step = step.clone();
        step.sampleId = id();
        self.reserveSampleTransaction(
            &mut transaction,
            SamplingKind::Summary,
            step.tokens,
            &step.sampleId,
            next.sampling(),
        )
        .await?;
        next.pending = Some(step);
        save(&mut transaction, &next).await?;
        transaction.commit().await.map_err(database)?;
        Ok(next)
    }
    pub(crate) async fn commitSummaryProgress(
        &self,
        expected: &SummaryProgram,
        output: &ModelOutput,
    ) -> Result<SummaryProgram> {
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        self.guardSummary(&mut transaction, expected).await?;
        if load(&mut transaction, &self.runId).await?.as_ref() != Some(expected) {
            return Err(conflict());
        }
        let next = expected.completed(output)?;
        let step = expected.pending.as_ref().ok_or_else(conflict)?;
        let owner = format!("run:{}", self.runId);
        let account: String = sqlx::query_scalar(
            "SELECT AccountId FROM BudgetSamples WHERE Owner=? AND Id=? AND Kind='summary'",
        )
        .bind(&owner)
        .bind(&step.sampleId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        crate::Budgets::confirm(
            &mut transaction,
            &account,
            &owner,
            &SamplingReservation {
                id: step.sampleId.clone(),
                tokens: step.tokens,
            },
            output,
        )
        .await?;
        save(&mut transaction, &next).await?;
        transaction.commit().await.map_err(database)?;
        Ok(next)
    }
}

pub(crate) async fn finish(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
    checkpoint: &ContextCompaction,
) -> Result<()> {
    if let Some(program) = load(transaction, run).await? {
        if !program.done
            || program.pending.is_some()
            || program.id != checkpoint.id
            || program.sourceDigest != checkpoint.sourceDigest
            || program.summary != checkpoint.summary
            || program.used != checkpoint.summaryOutputTokens
        {
            return Err(conflict());
        }
        sqlx::query("UPDATE SummaryPrograms SET State='committed' WHERE Id=?")
            .bind(&program.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    Ok(())
}
pub(crate) async fn preserve(transaction: &mut Transaction<'_, Sqlite>, run: &str) -> Result<bool> {
    Ok(load(transaction, run).await?.is_some())
}
pub(crate) async fn abandon(transaction: &mut Transaction<'_, Sqlite>, run: &str) -> Result<()> {
    sqlx::query("UPDATE SummaryPrograms SET State='closed' WHERE RunId=? AND State='active'")
        .bind(run)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
