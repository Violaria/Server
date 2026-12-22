use crate::*;
use ArmillaryServerPorts::Compaction::*;
impl Execution<'_> {
    pub(crate) async fn PrepareCompaction(
        &self,
        Context: &SessionContext,
        Journal: &dyn CompactionJournal,
        Request: &CompactionRequest,
    ) -> Result<ContextCompaction> {
        self.PrepareSummary(
            Context,
            Journal,
            Request,
            Journal.BudgetState().await?.RemainingTokens(),
            false,
        )
        .await
    }
    pub(crate) async fn PrepareSummary(
        &self,
        Context: &SessionContext,
        Journal: &dyn CompactionJournal,
        Request: &CompactionRequest,
        Budget: u64,
        Automatic: bool,
    ) -> Result<ContextCompaction> {
        if Context
            .Snapshot
            .Binding
            .Recipe
            .as_ref()
            .is_some_and(|Recipe| Recipe.Profile == "Background")
        {
            return Box::pin(self.BackgroundSummary(Context, Journal, Request, Budget, Automatic))
                .await;
        }
        ValidatePolicy(&Context.Snapshot)?;
        let Policy =
            Context.Snapshot.Recipe.Compaction.as_ref().ok_or_else(|| {
                Fault::New("Compaction.Disabled", "Session has no compaction policy")
            })?;
        Context.Control.SafePoint(Journal).await?;
        let Source = Journal.Messages().await?;
        let Split = Split(&Source, Policy.KeepRecentRounds)?;
        let Through = &Source[Split - 1].Id;
        if Through.starts_with("compaction:") {
            return Err(Fault::New(
                "Compaction.Empty",
                "No new original messages to compact",
            ));
        }
        let Tools = &Context.Snapshot.ToolDefinitions;
        let Before = self
            .Model
            .MeasureOwned(
                crate::Inference::ModelRequest {
                    Context,
                    Messages: &Skills::ModelMessages(&Source),
                    Tools,
                    RemainingTokens: Budget,
                },
                Journal,
            )
            .await?;
        let Prepared = self
            .PrepareSummaryOutput(
                Context,
                Journal,
                &Source[..Split],
                Request,
                Budget,
                Automatic,
            )
            .await?;
        let Summary = Prepared.Text;
        let mut Projected = vec![TextMessage("User", &Summary)];
        Projected.extend_from_slice(&Source[Split..]);
        let After = self
            .Model
            .MeasureOwned(
                crate::Inference::ModelRequest {
                    Context,
                    Messages: &Skills::ModelMessages(&Projected),
                    Tools,
                    RemainingTokens: if Automatic {
                        Budget.saturating_sub(Prepared.OutputTokens)
                    } else {
                        Budget
                    },
                },
                Journal,
            )
            .await?;
        Context::RequireFit(&After)?;
        if After.InputTokens >= Before.InputTokens {
            return Err(Fault::New(
                "Compaction.NoSavings",
                "Summary did not reduce context input tokens",
            ));
        }
        Context.Control.SafePoint(Journal).await?;
        Ok(ContextCompaction {
            ModelSelectionId: Context
                .GatewaySelection
                .as_ref()
                .map(|Selection| Selection.Intent.Id.clone()),
            Trigger: Trigger(Request, Automatic),
            Id: Id(),
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            ParentId: Source
                .first()
                .and_then(|Message| Message.Id.strip_prefix("compaction:"))
                .map(str::to_owned),
            ThroughMessageId: Through.clone(),
            SourceDigest: SourceDigest(&Source),
            Summary,
            // Publication keeps compaction prompts to one referenced Prompt.
            Prompt: Prepared.Prompt.Reference.clone().ok_or_else(|| {
                Fault::New(
                    "Compaction.Prompt",
                    "A compaction prompt references one Prompt",
                )
            })?,
            PromptDigest: Prepared.Prompt.Sha256.clone(),
            Before,
            After,
            SummarizedMessages: Split as u64,
            RetainedMessages: (Source.len() - Split) as u64,
            SummaryOutputTokens: Prepared.OutputTokens,
            Chunking: Prepared.Chunking,
            SummarySelectionId: Prepared
                .Summarizer
                .as_ref()
                .map(|(Selection, _)| Selection.clone()),
            SummaryBinding: Prepared.Summarizer.map(|(_, Binding)| Binding),
            TaskMemo: None,
        })
    }
}
