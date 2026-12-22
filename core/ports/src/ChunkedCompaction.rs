//! Measured rolling summaries. Source fragments are data, never native tool calls.
use crate::*;
use std::io::Write;

/// Fail while serializing rather than allocating an unbounded transcript copy.
pub fn SerializedPrefix(Source: &[Message], Limit: u64) -> Result<String> {
    struct Limited {
        Bytes: Vec<u8>,
        Limit: usize,
    }
    impl Write for Limited {
        fn write(&mut self, Buffer: &[u8]) -> std::io::Result<usize> {
            if Buffer.len() > self.Limit.saturating_sub(self.Bytes.len()) {
                return Err(std::io::Error::other("source limit"));
            }
            self.Bytes.extend_from_slice(Buffer);
            Ok(Buffer.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut Writer = Limited {
        Bytes: vec![],
        Limit: Limit as usize,
    };
    serde_json::to_writer(
        &mut Writer,
        &crate::Native::SummaryData(&Skills::ModelMessages(Source))?,
    )
    .map_err(|_| {
        Fault::New(
            "Compaction.SourceLimit",
            "Summary source exceeds its byte limit",
        )
    })?;
    Ok(String::from_utf8(Writer.Bytes).expect("JSON is UTF-8"))
}
pub fn SummaryText(Output: &ModelOutput, Budget: u64) -> Result<(String, u64)> {
    if Output.Message.Role != "Assistant"
        || Output.OutputTokens == 0
        || Output.OutputTokens > Budget
        || Output.Message.Blocks.iter().any(|Block| {
            !matches!(Block.Kind.as_str(), "Text" | "Reasoning")
                || Block.ToolCall.is_some()
                || Block.ToolResult.is_some()
                || Block.Artifact.is_some()
        })
    {
        return Err(Fault::New(
            "Compaction.InvalidSummary",
            "Summary must contain only assistant text within the output budget",
        ));
    }
    let Text = Output
        .Message
        .Blocks
        .iter()
        .filter(|Block| Block.Kind == "Text")
        .filter_map(|Block| Block.Text.as_deref())
        .collect::<Vec<_>>()
        .join("");
    if Text.trim().is_empty() || Text.len() > crate::Limits::SummaryTextBytes {
        return Err(Fault::New(
            "Compaction.InvalidSummary",
            format!(
                "Summary is empty or exceeds {}",
                crate::Limits::ByteSize(crate::Limits::SummaryTextBytes)
            ),
        ));
    }
    Ok((Text, Output.OutputTokens))
}
pub fn AppendRequest(
    Input: &mut Vec<Message>,
    Prompt: &PromptSnapshot,
    Request: &CompactionRequest,
) {
    Input.push(TextMessage("User", &Prompt.Content));
    if let Some(Instructions) = Request
        .Instructions
        .as_ref()
        .filter(|Instructions| !Instructions.trim().is_empty())
    {
        Input.push(TextMessage("User", Instructions));
    }
}
pub fn WithPrompt(
    Context: &SessionContext,
    Prompt: &PromptSnapshot,
    Budget: u64,
) -> SessionContext {
    let mut Next = Context.clone();
    Next.ModelControls = None;
    Next.ModelTools = crate::NativeTools::ModelToolMode::Disabled;
    Next.Snapshot.Recipe.Permissions.NativeTools = None;
    Next.Snapshot.Prompts.remove("Memory");
    Next.Snapshot.SourceMemoryContext = None;
    Next.Snapshot
        .Prompts
        .insert("System".into(), Prompt.clone());
    Next.Snapshot.Binding.MaxOutputTokens = Budget;
    Next
}
impl Runtime {
    /// The context that writes summaries: the Session's own, or a model selected on the
    /// compaction policy's summary Route.
    pub async fn Summarizer(
        &self,
        Context: &SessionContext,
        Journal: &dyn InferenceJournal,
        Messages: &[Message],
        Remaining: u64,
    ) -> Result<SessionContext> {
        let Some(Route) = &Context.Snapshot.SummaryRoute else {
            return Ok(Context.clone());
        };
        let mut SummaryContext = Context.clone();
        SummaryContext.GatewaySelection = None;
        SummaryContext.ModelControls = None;
        let Key = crate::Gateway::Selection::ModelKey(&crate::Gateway::Snapshot::Version(
            &SummaryContext.Snapshot.Binding.Id,
            SummaryContext.Snapshot.Binding.Revision,
        ));
        SummaryContext.Snapshot.GatewayRoutes =
            Some(std::collections::BTreeMap::from([(Key, Route.clone())]));
        self.Model
            .SelectOwned(
                crate::Inference::ModelRequest {
                    Context: &SummaryContext,
                    Messages,
                    Tools: &[],
                    RemainingTokens: Remaining,
                },
                Journal,
                "Summary",
            )
            .await
    }
    /// Reserves one sampling beside the conversation, generates it in `summaryContext` and
    /// commits the validated output.
    pub async fn SampleAside(
        &self,
        Kind: SamplingKind,
        Context: &SessionContext,
        SummaryContext: &SessionContext,
        Journal: &dyn SamplingJournal,
        Input: &[Message],
        CallBudget: u64,
    ) -> Result<ModelOutput> {
        Context.Control.SafePoint(Journal).await?;
        let Reservation = loop {
            Context.Control.SafePoint(Journal).await?;
            match Journal
                .ReserveSelectedSampling(
                    Kind,
                    CallBudget,
                    Context
                        .GatewaySelection
                        .as_ref()
                        .map(|Selection| Selection.Intent.Id.as_str()),
                )
                .await
            {
                Err(Error) if Error.Code == "Budget.Paused" => continue,
                Result => break Result?,
            }
        };
        let Output = self
            .Model
            .GenerateOwned(
                crate::Inference::ModelRequest {
                    Context: SummaryContext,
                    Messages: Input,
                    Tools: &[],
                    RemainingTokens: CallBudget,
                },
                Journal,
                &Reservation,
                Kind,
                &Compaction::SummaryEvents,
            )
            .await?;
        crate::Native::ValidateOutput(&SummaryContext.Inference(), &Output.Message)?;
        Journal.CommitSampling(&Reservation, &Output).await?;
        Ok(Output)
    }
}
/// Check trusted execution evidence again at the atomic publication boundary.
pub fn ValidateEvidence(
    Snapshot: &SessionSnapshot,
    Checkpoint: &ContextCompaction,
    Prefix: &[Message],
) -> Result<()> {
    let Some(Evidence) = &Checkpoint.Chunking else {
        return Ok(());
    };
    let Invalid = || {
        Fault::New(
            "Compaction.ChunkEvidence",
            "Chunk evidence does not match the frozen policy and source",
        )
    };
    let Policy = Snapshot.Recipe.Compaction.as_ref().ok_or_else(Invalid)?;
    let Chunked = Policy.Chunked.as_ref().ok_or_else(Invalid)?;
    let Prompt = Snapshot.Prompts.get("CompactChunk").ok_or_else(Invalid)?;
    let Source = SerializedPrefix(Prefix, Chunked.MaxSourceBytes)?;
    if Evidence.SourceBytes != Source.len() as u64
        || Evidence.SourceDigest != Digest(Source.as_bytes())
        || Prompt.Reference.as_ref() != Some(&Checkpoint.Prompt)
        || Checkpoint.PromptDigest != Prompt.Sha256
        || Evidence.Steps.is_empty()
        || Evidence.Steps.len() as u64 > Chunked.MaxCalls
    {
        return Err(Invalid());
    }
    let mut End = 0;
    let mut Output = 0;
    let Total = Compaction::SummaryBudget(
        Snapshot,
        Snapshot.Recipe.Budget.MaxOutputTokens,
        Checkpoint.Trigger.is_some(),
    );
    for Step in &Evidence.Steps {
        if Step.StartByte != End
            || Step.EndByte <= End
            || Step.EndByte > Source.len() as u64
            || !Source.is_char_boundary(Step.StartByte as usize)
            || !Source.is_char_boundary(Step.EndByte as usize)
            || !Step.Measurement.Fits
            || Step.Measurement.ConfiguredContextTokens != Snapshot.Binding.ContextTokens
            || Step.Measurement.EffectiveContextTokens > Snapshot.Binding.ContextTokens
            || Step.Measurement.ReservedOutputTokens > Total.saturating_sub(Output)
            || Step.Measurement.Binding.Id != Snapshot.Binding.Id
            || Step.Measurement.Binding.Revision != Snapshot.Binding.Revision
            || Step.OutputTokens > Step.Measurement.ReservedOutputTokens
            || Step.OutputTokens == 0
            || Step.Measurement.ReservedOutputTokens
                > Policy
                    .MaxSummaryTokens
                    .min(Snapshot.Binding.MaxOutputTokens)
            || Step
                .Measurement
                .InputTokens
                .saturating_add(crate::Context::ContextOutputTokens(&Step.Measurement))
                > Step.Measurement.EffectiveContextTokens
        {
            return Err(Invalid());
        }
        End = Step.EndByte;
        Output += Step.OutputTokens;
    }
    if End != Evidence.SourceBytes
        || Output != Checkpoint.SummaryOutputTokens
        || Output > Chunked.MaxTotalOutputTokens
        || Output > Total
    {
        return Err(Invalid());
    }
    Ok(())
}
