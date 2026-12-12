//! Atomic summary sample/progress checkpoints, private to the execution journal.
use super::*;
use ArmillaryServerPorts::{
    ModelOutput, SamplingKind, SamplingReservation, SummaryProgram, SummaryStep,
};
fn Conflict() -> Fault {
    Fault::New(
        "Compaction.Program",
        "Summary program no longer matches its durable checkpoint",
    )
}
fn EncodeProgram(Program: &SummaryProgram) -> Result<String> {
    let Body = Encode(Program)?;
    if Body.len() > crate::Limits::SummaryProgramBytes {
        return Err(Conflict());
    }
    Ok(Body)
}
async fn Load(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
) -> Result<Option<SummaryProgram>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SummaryPrograms WHERE RunId=? AND State='Active'")
            .bind(Run)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}
async fn Save(Transaction: &mut Transaction<'_, Sqlite>, Program: &SummaryProgram) -> Result<()> {
    sqlx::query("UPDATE SummaryPrograms SET Body=? WHERE Id=? AND State='Active'")
        .bind(EncodeProgram(Program)?)
        .bind(&Program.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
impl StoreJournal {
    async fn GuardSummary(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Program: &SummaryProgram,
    ) -> Result<()> {
        self.SamplingGuard(Transaction, true).await?;
        if Program.Original.RunId != self.RunId
            || Program.Original.SessionId != self.SessionId
            || Program.Split == 0
            || Program.Split as usize > Program.Original.Messages.len()
            || Program.SourceDigest
                != ArmillaryServerPorts::Compaction::SourceDigest(&Program.Original.Messages)
            || Program.SourceDigest
                != ArmillaryServerPorts::Compaction::SourceDigest(
                    &crate::Compaction::Projection(Transaction, &self.SessionId).await?,
                )
        {
            return Err(Conflict());
        }
        ArmillaryServerPorts::Compaction::ValidatePolicy(&Program.Original.Snapshot)?;
        let Account = crate::Budgets::RunAccount(Transaction, &self.SessionId, &self.RunId).await?;
        crate::Budgets::State(Transaction, &Account)
            .await?
            .Deadline()?;
        Ok(())
    }
    pub(crate) async fn RecoverActiveSummary(&self) -> Result<Option<SummaryProgram>> {
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Some(mut Program) = Load(&mut Transaction, &self.RunId).await? else {
            Transaction.Rollback().await.map_err(Database)?;
            return Ok(None);
        };
        self.GuardSummary(&mut Transaction, &Program).await?;
        if let Some(Step) = Program.Pending.as_ref() {
            let Sample =
                sqlx::query("SELECT OutputTokens FROM BudgetSamples WHERE Owner=? AND Id=?")
                    .bind(format!("run:{}", self.RunId))
                    .bind(&Step.SampleId)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            if Sample.get::<Option<i64>, _>("OutputTokens") == Some(0) {
                // Only proven unsent admission may reuse its refunded allowance.
                let Unsent: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayAttempts WHERE BudgetSample=? AND State='Cancelled' AND json_extract(Body,'$.DispatchedAtUnixMs') IS NULL) AND NOT EXISTS(SELECT 1 FROM GatewayAttempts WHERE BudgetSample=? AND json_extract(Body,'$.DispatchedAtUnixMs') IS NOT NULL)")
                    .bind(&Step.SampleId).bind(&Step.SampleId).fetch_one(&mut **Transaction).await.map_err(Database)?;
                if !Unsent {
                    return Err(Conflict());
                }
                let Replacement = Id();
                self.ReserveSampleTransaction(
                    &mut Transaction,
                    SamplingKind::Summary,
                    Step.Tokens,
                    &Replacement,
                    Program.Sampling(),
                )
                .await?;
                Program.Pending.as_mut().unwrap().SampleId = Replacement;
                Save(&mut Transaction, &Program).await?;
            }
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Some(Program))
    }
    pub(crate) async fn BeginSummary(&self, Proposed: &SummaryProgram) -> Result<SummaryProgram> {
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.GuardSummary(&mut Transaction, Proposed).await?;
        if Load(&mut Transaction, &self.RunId).await?.is_some()
            || Proposed.Done
            || Proposed.Pending.is_some()
            || Proposed.Used != 0
            || !Proposed.Steps.is_empty()
            || !Proposed.Summary.is_empty()
            || Proposed.AutomaticId.is_some()
        {
            return Err(Conflict());
        }
        let Snapshot = self.SamplingGuard(&mut Transaction, true).await?;
        let Snapshot = crate::Compaction::SelectedSnapshot(
            &mut Transaction,
            &Snapshot,
            &self.SessionId,
            &self.RunId,
            Proposed.Selection(),
        )
        .await?;
        if Snapshot.Binding != Proposed.Original.Snapshot.Binding
            || Snapshot.Instance != Proposed.Original.Snapshot.Instance
            || Snapshot.Recipe.Compaction != Proposed.Original.Snapshot.Recipe.Compaction
        {
            return Err(Conflict());
        }
        let Policy = Snapshot.Recipe.Compaction.as_ref().ok_or_else(Conflict)?;
        // Summaries on a summary Route are limited by both models.
        let Summarizer = match Proposed.SummarySelectionId.as_deref() {
            Some(Selection) => {
                let Original = self.SamplingGuard(&mut Transaction, true).await?;
                crate::Compaction::SelectedSnapshot(
                    &mut Transaction,
                    &Original,
                    &self.SessionId,
                    &self.RunId,
                    Some(Selection),
                )
                .await?
            }
            None => Snapshot.clone(),
        };
        let Total = |Snapshot: &SessionSnapshot| {
            ArmillaryServerPorts::Compaction::SummaryBudget(
                Snapshot,
                Proposed.Original.RemainingTokens,
                Proposed.Automatic,
            )
        };
        let Split = ArmillaryServerPorts::Compaction::Split(
            &Proposed.Original.Messages,
            Policy.KeepRecentRounds,
        )?;
        if Proposed.Total != Total(&Snapshot).min(Total(&Summarizer))
            || Proposed.PerCall
                != Policy
                    .MaxSummaryTokens
                    .min(Summarizer.Binding.MaxOutputTokens)
            // Retained rounds that leave no room for a summary are summarized too.
            || (Proposed.Split as usize != Split
                && Proposed.Split as usize != Proposed.Original.Messages.len())
        {
            return Err(Conflict());
        }
        let mut Program = Proposed.clone();
        let Automatic: Option<String> = sqlx::query_scalar(
            "SELECT Id FROM AutomaticCompactionAttempts WHERE RunId=? AND State='Started'",
        )
        .bind(&self.RunId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Program.Automatic != Automatic.is_some() {
            return Err(Conflict());
        }
        Program.AutomaticId = Automatic;
        sqlx::query("INSERT INTO SummaryPrograms(Id,RunId,State,Body) VALUES(?,?,'Active',?)")
            .bind(&Program.Id)
            .bind(&self.RunId)
            .bind(EncodeProgram(&Program)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Program)
    }
    pub(crate) async fn StageSummary(
        &self,
        Expected: &SummaryProgram,
        Step: &SummaryStep,
    ) -> Result<SummaryProgram> {
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.GuardSummary(&mut Transaction, Expected).await?;
        if Load(&mut Transaction, &self.RunId).await?.as_ref() != Some(Expected)
            || Expected.Pending.is_some()
            || Expected.Done
            || Step.Tokens == 0
            || Step.Tokens != Expected.NextBudget()
            || !Step.SampleId.is_empty()
            || Step.Input.is_empty()
        {
            return Err(Conflict());
        }
        if Expected.Chunked {
            let Chunked = Expected
                .Original
                .Snapshot
                .Recipe
                .Compaction
                .as_ref()
                .and_then(|Policy| Policy.Chunked.as_ref())
                .ok_or_else(Conflict)?;
            if Expected.Steps.len() as u64 >= Chunked.MaxCalls
                || Step.End <= Expected.Offset()
                || Step.End > Expected.SourceBytes
                || Step.Measurement.as_ref().is_none_or(|Measurement| {
                    !Measurement.Fits || Measurement.ReservedOutputTokens != Step.Tokens
                })
            {
                return Err(Conflict());
            }
        } else if Step.End != 0 || Step.Measurement.is_some() {
            return Err(Conflict());
        }
        let mut Next = Expected.clone();
        let mut Step = Step.clone();
        Step.SampleId = Id();
        self.ReserveSampleTransaction(
            &mut Transaction,
            SamplingKind::Summary,
            Step.Tokens,
            &Step.SampleId,
            Next.Sampling(),
        )
        .await?;
        Next.Pending = Some(Step);
        Save(&mut Transaction, &Next).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Next)
    }
    pub(crate) async fn CommitSummaryProgress(
        &self,
        Expected: &SummaryProgram,
        Output: &ModelOutput,
    ) -> Result<SummaryProgram> {
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.GuardSummary(&mut Transaction, Expected).await?;
        if Load(&mut Transaction, &self.RunId).await?.as_ref() != Some(Expected) {
            return Err(Conflict());
        }
        let Next = Expected.Completed(Output)?;
        let Step = Expected.Pending.as_ref().ok_or_else(Conflict)?;
        let Owner = format!("run:{}", self.RunId);
        let Account: String = sqlx::query_scalar(
            "SELECT AccountId FROM BudgetSamples WHERE Owner=? AND Id=? AND Kind='Summary'",
        )
        .bind(&Owner)
        .bind(&Step.SampleId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        crate::Budgets::Confirm(
            &mut Transaction,
            &Account,
            &Owner,
            &SamplingReservation {
                Id: Step.SampleId.clone(),
                Tokens: Step.Tokens,
            },
            Output,
        )
        .await?;
        Save(&mut Transaction, &Next).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Next)
    }
}

pub(crate) async fn Finish(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
    Checkpoint: &ContextCompaction,
) -> Result<()> {
    if let Some(Program) = Load(Transaction, Run).await? {
        if !Program.Done
            || Program.Pending.is_some()
            || Program.Id != Checkpoint.Id
            || Program.SourceDigest != Checkpoint.SourceDigest
            || Program.Summary != Checkpoint.Summary
            || Program.Used != Checkpoint.SummaryOutputTokens
        {
            return Err(Conflict());
        }
        sqlx::query("UPDATE SummaryPrograms SET State='Committed' WHERE Id=?")
            .bind(&Program.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    Ok(())
}
pub(crate) async fn Preserve(Transaction: &mut Transaction<'_, Sqlite>, Run: &str) -> Result<bool> {
    Ok(Load(Transaction, Run).await?.is_some())
}
pub(crate) async fn Abandon(Transaction: &mut Transaction<'_, Sqlite>, Run: &str) -> Result<()> {
    sqlx::query("UPDATE SummaryPrograms SET State='Closed' WHERE RunId=? AND State='Active'")
        .bind(Run)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
