use crate::*;
use ArmillaryServerPorts::AutomaticCompaction::*;
use tokio::time::Instant;
impl Execution<'_> {
    async fn AutomaticPlan(
        &self,
        Context: &SessionContext,
        Journal: &dyn CompactionJournal,
        Remaining: u64,
    ) -> Result<Option<AutomaticCompactionAttempt>> {
        let Some(Policy) = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .and_then(|Policy| Policy.Automatic.as_ref())
        else {
            return Ok(None);
        };
        let Reserved =
            ArmillaryServerPorts::Compaction::SummaryBudget(&Context.Snapshot, Remaining, true);
        if Reserved == 0 {
            return Ok(None);
        }
        let Source = Journal.Messages().await?;
        let Split = match ArmillaryServerPorts::Compaction::Split(
            &Source,
            Context
                .Snapshot
                .Recipe
                .Compaction
                .as_ref()
                .unwrap()
                .KeepRecentRounds,
        ) {
            Ok(Split) => Split,
            Err(Error) if Error.Code == "Compaction.Empty" => return Ok(None),
            Err(Error) => return Err(Error),
        };
        if Source[Split - 1].Id.starts_with("compaction:") {
            return Ok(None);
        }
        let Messages = self
            .RequestMessages(Context, Journal, &Source, Remaining, false)
            .await?;
        let Measured = self
            .Model
            .MeasureOwned(
                crate::Inference::ModelRequest {
                    Context,
                    Messages: &Messages,
                    Tools: &DeferredTools::Visible(&Context.Snapshot, &Source),
                    RemainingTokens: Remaining,
                },
                Journal,
            )
            .await?;
        let (WindowTokens, WindowSource) =
            Window(&Context.Snapshot, Measured.EffectiveContextTokens);
        let Threshold = Trigger(&Measured, Policy.HeadroomTokens, WindowTokens);
        if Measured.InputTokens < Threshold {
            return Ok(None);
        }
        Ok(Some(AutomaticCompactionAttempt {
            ModelSelectionId: Context
                .GatewaySelection
                .as_ref()
                .map(|Selection| Selection.Intent.Id.clone()),
            Id: Id(),
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            SourceDigest: ArmillaryServerPorts::Compaction::SourceDigest(&Source),
            State: "Started".into(),
            InputTokens: Measured.InputTokens,
            ThresholdTokens: Threshold,
            ReservedOutputTokens: Reserved,
            ChargedOutputTokens: Reserved,
            ErrorCode: None,
            WindowTokens: Some(WindowTokens),
            WindowSource: Some(WindowSource),
        }))
    }
    pub(crate) async fn MaybeCompact(
        &self,
        Context: &SessionContext,
        Journal: &dyn CompactionJournal,
        Remaining: &mut u64,
        Deadline: Instant,
    ) -> Result<()> {
        let Some(Attempt) = self
            .Within(
                Context,
                Deadline,
                self.AutomaticPlan(Context, Journal, *Remaining),
            )
            .await?
        else {
            return Ok(());
        };
        // Durable admission/settlement must not be dropped by the Run timeout.
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            match Journal.BeginAutomaticCompaction(&Attempt).await {
                Err(Error) if Error.Code == "Compaction.Paused" => continue,
                Result => {
                    if !Result? {
                        return Ok(());
                    }
                    break;
                }
            }
        }
        let Before = *Remaining;
        *Remaining -= Attempt.ReservedOutputTokens;
        let Request = CompactionRequest {
            Origin: None,
            Instructions: None,
            Reuse: None,
        };
        let Prepared = self
            .Within(
                Context,
                Deadline,
                self.PrepareSummary(Context, Journal, &Request, Before, true),
            )
            .await;
        match Prepared {
            Ok(Checkpoint) => {
                if let Err(Error) = self
                    .CommitSummary(
                        Context,
                        Journal,
                        || Journal.CommitAutomaticCompaction(&Attempt.Id, &Checkpoint),
                        Deadline,
                    )
                    .await
                {
                    if Context
                        .Control
                        .Stopping
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        return Err(Error);
                    }
                    Journal.FailAutomaticCompaction(&Attempt.Id, &Error).await?;
                    return Err(Error);
                }
                *Remaining = Journal.BudgetState().await?.RemainingTokens();
                Ok(())
            }
            Err(Error) => {
                if Context
                    .Control
                    .Stopping
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(Error);
                }
                Journal.FailAutomaticCompaction(&Attempt.Id, &Error).await?;
                if Context.Control.Cancel.is_cancelled()
                    || matches!(Error.Code.as_str(), "Run.Cancelled" | "Budget.Timeout")
                {
                    return Err(Error);
                }
                // Only confirmed chunks and actually dispatched unknown samples stay charged.
                // Closing the summary scope returns its never-dispatched remainder.
                *Remaining = Journal.BudgetState().await?.RemainingTokens();
                Ok(())
            }
        }
    }
}
