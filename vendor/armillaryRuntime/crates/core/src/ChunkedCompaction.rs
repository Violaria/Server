//! Measured rolling summaries. Source fragments are data, never native tool calls.
use crate::*;
use std::io::Write;

pub(crate) struct PreparedSummary {
    pub Text: String,
    pub OutputTokens: u64,
    pub Prompt: PromptSnapshot,
    pub Chunking: Option<CompactionChunking>,
    /// The selection and binding on the summary Route that wrote the summary.
    pub Summarizer: Option<(String, VersionRef)>,
}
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
pub(crate) fn AppendRequest(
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
pub(crate) fn WithPrompt(
    Context: &SessionContext,
    Prompt: &PromptSnapshot,
    Budget: u64,
) -> SessionContext {
    let mut Next = Context.clone();
    Next.ModelControls = None;
    Next.ModelTools = crate::NativeTools::ModelToolMode::Disabled;
    Next.Snapshot.Recipe.Permissions.NativeTools = None;
    Next.Snapshot.Prompts.remove("Memory");
    Next.Snapshot.MemoryContext = None;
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
    pub(crate) async fn Summarizer(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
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
    pub(crate) async fn SampleAside(
        &self,
        Kind: SamplingKind,
        Context: &SessionContext,
        SummaryContext: &SessionContext,
        Journal: &dyn Journal,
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
    pub(crate) async fn PrepareSummaryOutput(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Source: &[Message],
        Request: &CompactionRequest,
        Budget: u64,
        Automatic: bool,
    ) -> Result<PreparedSummary> {
        let Policy = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .expect("Validated policy");
        let Projected = crate::Native::Project(&Skills::ModelMessages(Source), "Summary")?;
        let Summarizer = self
            .Summarizer(Context, Journal, &Projected, Budget)
            .await?;
        let Routed = Context.Snapshot.SummaryRoute.is_some().then(|| {
            (
                Summarizer
                    .GatewaySelection
                    .as_ref()
                    .map(|Selection| Selection.Intent.Id.clone())
                    .unwrap_or_default(),
                crate::Gateway::Snapshot::Version(
                    &Summarizer.Snapshot.Binding.Id,
                    Summarizer.Snapshot.Binding.Revision,
                ),
            )
        });
        let Total = Compaction::SummaryBudget(&Context.Snapshot, Budget, Automatic).min(
            Compaction::SummaryBudget(&Summarizer.Snapshot, Budget, Automatic),
        );
        let PerCall = Policy
            .MaxSummaryTokens
            .min(Summarizer.Snapshot.Binding.MaxOutputTokens);
        let CallBudget = PerCall.min(Total);
        if CallBudget == 0 {
            return Err(Fault::New(
                "Budget.Output",
                "No summary output budget remains",
            ));
        }
        let Prompt = Context
            .Snapshot
            .Prompts
            .get("Compact")
            .expect("Validated prompt");
        let SummaryContext = WithPrompt(&Summarizer, Prompt, CallBudget);
        let mut Input = Projected;
        AppendRequest(&mut Input, Prompt, Request);
        let Serialized = Policy
            .Chunked
            .as_ref()
            .map(|Policy| SerializedPrefix(Source, Policy.MaxSourceBytes))
            .transpose()?;
        let UseChunks = if Policy.Chunked.is_some() {
            !self
                .Model
                .MeasureOwned(
                    crate::Inference::ModelRequest {
                        Context: &SummaryContext,
                        Messages: &Input,
                        Tools: &[],
                        RemainingTokens: CallBudget,
                    },
                    Journal,
                )
                .await?
                .Fits
        } else {
            false
        };
        if !UseChunks {
            let Output = self
                .SampleAside(
                    SamplingKind::Summary,
                    &Summarizer,
                    &SummaryContext,
                    Journal,
                    &Input,
                    CallBudget,
                )
                .await?;
            let (Text, OutputTokens) = SummaryText(&Output, CallBudget)?;
            return Ok(PreparedSummary {
                Text,
                OutputTokens,
                Prompt: Prompt.clone(),
                Chunking: None,
                Summarizer: Routed,
            });
        }
        let Chunked = Policy.Chunked.as_ref().expect("Chunked policy");
        let Source = Serialized.expect("Bounded source");
        let SourceDigest = Digest(Source.as_bytes());
        let Prompt = Context
            .Snapshot
            .Prompts
            .get("CompactChunk")
            .expect("Validated chunk prompt");
        let mut Summary = String::new();
        let mut Start = 0usize;
        let mut OutputTokens = 0u64;
        let mut Steps = Vec::new();
        while Start < Source.len() {
            Context.Control.SafePoint(Journal).await?;
            if Steps.len() as u64 >= Chunked.MaxCalls {
                return Err(Fault::New(
                    "Compaction.ChunkCalls",
                    "Summary exhausted its chunk call limit",
                ));
            }
            let CallBudget = PerCall.min(Total - OutputTokens);
            if CallBudget == 0 {
                return Err(Fault::New(
                    "Budget.Output",
                    "Summary exhausted its aggregate output budget",
                ));
            }
            let SummaryContext = WithPrompt(&Summarizer, Prompt, CallBudget);
            let mut End = Source.len();
            let (Input, Measurement) = loop {
                Context.Control.SafePoint(Journal).await?;
                let Envelope = json!({"PreviousSummary":Summary,"SourceDigest":SourceDigest,"ByteStart":Start,"ByteEnd":End,"TotalBytes":Source.len(),"Fragment":&Source[Start..End]});
                let mut Input = vec![TextMessage("User", Envelope.to_string())];
                AppendRequest(&mut Input, Prompt, Request);
                let Measurement = self
                    .Model
                    .MeasureOwned(
                        crate::Inference::ModelRequest {
                            Context: &SummaryContext,
                            Messages: &Input,
                            Tools: &[],
                            RemainingTokens: CallBudget,
                        },
                        Journal,
                    )
                    .await?;
                if Measurement.Fits {
                    break (Input, Measurement);
                }
                let First = Start
                    + Source[Start..]
                        .chars()
                        .next()
                        .expect("Nonempty remainder")
                        .len_utf8();
                if End == First {
                    return Err(Fault::New(
                        "Compaction.ChunkCapacity",
                        "No source fragment fits with the prior summary and instructions",
                    ));
                }
                let mut Smaller = Start + (End - Start) / 2;
                while Smaller > Start && !Source.is_char_boundary(Smaller) {
                    Smaller -= 1;
                }
                End = Smaller.max(First);
            };
            let Output = self
                .SampleAside(
                    SamplingKind::Summary,
                    &Summarizer,
                    &SummaryContext,
                    Journal,
                    &Input,
                    CallBudget,
                )
                .await?;
            let (Next, Used) = SummaryText(&Output, CallBudget)?;
            Summary = Next;
            OutputTokens += Used;
            Steps.push(CompactionChunk {
                StartByte: Start as u64,
                EndByte: End as u64,
                Measurement,
                OutputTokens: Used,
            });
            Start = End;
        }
        Ok(PreparedSummary {
            Text: Summary,
            OutputTokens,
            Prompt: Prompt.clone(),
            Chunking: Some(CompactionChunking {
                SourceBytes: Source.len() as u64,
                SourceDigest,
                Steps,
            }),
            Summarizer: Routed,
        })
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
        || Checkpoint.Prompt != Prompt.Reference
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
