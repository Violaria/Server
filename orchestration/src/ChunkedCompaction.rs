use crate::*;
use ArmillaryServerPorts::ChunkedCompaction::*;
pub(crate) struct PreparedSummary {
    pub Text: String,
    pub OutputTokens: u64,
    pub Prompt: PromptSnapshot,
    pub Chunking: Option<CompactionChunking>,
    /// The selection and binding on the summary Route that wrote the summary.
    pub Summarizer: Option<(String, VersionRef)>,
}
impl Execution<'_> {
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
        let Total =
            ArmillaryServerPorts::Compaction::SummaryBudget(&Context.Snapshot, Budget, Automatic)
                .min(ArmillaryServerPorts::Compaction::SummaryBudget(
                    &Summarizer.Snapshot,
                    Budget,
                    Automatic,
                ));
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
