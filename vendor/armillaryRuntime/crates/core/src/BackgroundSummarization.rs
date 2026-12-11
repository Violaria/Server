//! Background summaries preserve their program counter and original input budget.
use crate::Gateway::Operations::RemoteModelRequest;
use crate::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryStep {
    pub Input: Vec<Message>,
    pub End: u64,
    pub Measurement: Option<ContextMeasurement>,
    pub SampleId: String,
    pub Tokens: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryProgram {
    pub Id: String,
    pub Original: RemoteModelRequest,
    pub Request: CompactionRequest,
    pub Automatic: bool,
    pub AutomaticId: Option<String>,
    pub SourceDigest: String,
    pub Split: u64,
    pub Before: ContextMeasurement,
    pub Total: u64,
    pub PerCall: u64,
    pub Chunked: bool,
    pub SourceBytes: u64,
    pub SerializedDigest: Option<String>,
    pub Summary: String,
    pub Used: u64,
    pub Steps: Vec<CompactionChunk>,
    pub Pending: Option<SummaryStep>,
    pub Done: bool,
    /// The selection on the summary Route that samples the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub SummarySelectionId: Option<String>,
}
impl SummaryProgram {
    pub fn Selection(&self) -> Option<&str> {
        self.Original
            .GatewaySelection
            .as_ref()
            .map(|Selection| Selection.Intent.Id.as_str())
    }
    /// The selection summary samplings are reserved under.
    pub fn Sampling(&self) -> Option<&str> {
        self.SummarySelectionId
            .as_deref()
            .or_else(|| self.Selection())
    }
    pub fn NextBudget(&self) -> u64 {
        self.PerCall.min(self.Total.saturating_sub(self.Used))
    }
    pub fn Offset(&self) -> u64 {
        self.Steps.last().map_or(0, |Step| Step.EndByte)
    }
    pub fn Completed(&self, Output: &ModelOutput) -> Result<Self> {
        let Step = self
            .Pending
            .as_ref()
            .ok_or_else(|| Fault::New("Compaction.Program", "Summary has no pending step"))?;
        let (Text, Used) = ChunkedCompaction::SummaryText(Output, Step.Tokens)?;
        let mut Next = self.clone();
        Next.Summary = Text;
        Next.Used = Next
            .Used
            .checked_add(Used)
            .filter(|Sum| *Sum <= Next.Total)
            .ok_or_else(|| {
                Fault::New(
                    "Budget.Output",
                    "Summary exceeds its original aggregate allowance",
                )
            })?;
        if let Some(Measurement) = &Step.Measurement {
            Next.Steps.push(CompactionChunk {
                StartByte: self.Offset(),
                EndByte: Step.End,
                Measurement: Measurement.clone(),
                OutputTokens: Used,
            });
        }
        Next.Done = !self.Chunked || Step.End == self.SourceBytes;
        Next.Pending = None;
        Ok(Next)
    }
}
impl Runtime {
    pub(crate) async fn BackgroundSummary(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Request: &CompactionRequest,
        Budget: u64,
        Automatic: bool,
    ) -> Result<ContextCompaction> {
        if let Some(Program) = Journal.PendingSummaryProgram().await? {
            if Program.Request != *Request || Program.Automatic != Automatic {
                return Err(Fault::New(
                    "Compaction.Program",
                    "Summary recovery differs from its original request",
                ));
            }
            return self.ResumeSummaryProgram(Context, Journal, Program).await;
        }
        Compaction::ValidatePolicy(&Context.Snapshot)?;
        let Source = Journal.Messages().await?;
        let Policy = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .ok_or_else(|| Fault::New("Compaction.Disabled", "No summary policy"))?;
        let mut Split = Compaction::Split(&Source, Policy.KeepRecentRounds)?;
        // Retained rounds that leave no room for a full summary are summarized too:
        // one oversized round of tool results otherwise survives every compaction.
        if Split < Source.len() {
            let SummaryTokens = Policy
                .MaxSummaryTokens
                .min(Context.Snapshot.Binding.MaxOutputTokens);
            let Retained = self
                .Model
                .MeasureOwned(
                    Inference::ModelRequest {
                        Context,
                        Messages: &Skills::ModelMessages(&Source[Split..]),
                        Tools: &Context.Snapshot.ToolDefinitions,
                        RemainingTokens: Budget,
                    },
                    Journal,
                )
                .await?;
            if Retained.RemainingInputTokens < SummaryTokens {
                Split = Source.len();
            }
        }
        if Source[Split - 1].Id.starts_with("compaction:") {
            return Err(Fault::New(
                "Compaction.Empty",
                "No new original history to summarize",
            ));
        }
        let Projected = Native::Project(&Skills::ModelMessages(&Source[..Split]), "Summary")?;
        let Summarizer = self
            .Summarizer(Context, Journal, &Projected, Budget)
            .await?;
        let Total = Compaction::SummaryBudget(&Context.Snapshot, Budget, Automatic).min(
            Compaction::SummaryBudget(&Summarizer.Snapshot, Budget, Automatic),
        );
        let PerCall = Policy
            .MaxSummaryTokens
            .min(Summarizer.Snapshot.Binding.MaxOutputTokens);
        let Tokens = PerCall.min(Total);
        if Tokens == 0 {
            return Err(Fault::New("Budget.Output", "No summary allowance remains"));
        }
        let Before = self
            .Model
            .MeasureOwned(
                Inference::ModelRequest {
                    Context,
                    Messages: &Skills::ModelMessages(&Source),
                    Tools: &Context.Snapshot.ToolDefinitions,
                    RemainingTokens: Budget,
                },
                Journal,
            )
            .await?;
        let Prompt = Context
            .Snapshot
            .Prompts
            .get("Compact")
            .expect("validated compact prompt");
        let SummaryContext = ChunkedCompaction::WithPrompt(&Summarizer, Prompt, Tokens);
        let mut Input = Projected.clone();
        ChunkedCompaction::AppendRequest(&mut Input, Prompt, Request);
        let Serialized = Policy
            .Chunked
            .as_ref()
            .map(|Policy| {
                ChunkedCompaction::SerializedPrefix(&Source[..Split], Policy.MaxSourceBytes)
            })
            .transpose()?;
        let Chunked = if Serialized.is_some() {
            !self
                .Model
                .MeasureOwned(
                    Inference::ModelRequest {
                        Context: &SummaryContext,
                        Messages: &Input,
                        Tools: &[],
                        RemainingTokens: Tokens,
                    },
                    Journal,
                )
                .await?
                .Fits
        } else {
            false
        };
        let Program = SummaryProgram {
            Id: Id(),
            Original: RemoteModelRequest::Capture(Inference::ModelRequest {
                Context,
                Messages: &Source,
                Tools: &Context.Snapshot.ToolDefinitions,
                RemainingTokens: Budget,
            }),
            Request: Request.clone(),
            Automatic,
            AutomaticId: None,
            SourceDigest: Compaction::SourceDigest(&Source),
            Split: Split as u64,
            Before,
            Total,
            PerCall,
            Chunked,
            SourceBytes: if Chunked {
                Serialized.as_ref().unwrap().len() as u64
            } else {
                0
            },
            SerializedDigest: Chunked.then(|| Digest(Serialized.as_ref().unwrap().as_bytes())),
            Summary: String::new(),
            Used: 0,
            Steps: vec![],
            Pending: None,
            Done: false,
            SummarySelectionId: Context.Snapshot.SummaryRoute.as_ref().and_then(|_| {
                Summarizer
                    .GatewaySelection
                    .as_ref()
                    .map(|Selection| Selection.Intent.Id.clone())
            }),
        };
        let Program = Journal.BeginSummaryProgram(&Program).await?;
        self.ResumeSummaryProgram(Context, Journal, Program).await
    }
    /// Finds the longest next source fragment that fits beside the previous summary.
    async fn FitSummaryChunk(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Program: &SummaryProgram,
        Prompt: &PromptSnapshot,
        Serialized: &str,
        Tokens: u64,
    ) -> Result<SummaryStep> {
        let SummaryContext = ChunkedCompaction::WithPrompt(Context, Prompt, Tokens);
        let Policy = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .expect("captured policy");
        if Program.Steps.len() as u64 >= Policy.Chunked.as_ref().unwrap().MaxCalls {
            return Err(Fault::New(
                "Compaction.ChunkCalls",
                "Summary exhausted its original chunk call limit",
            ));
        }
        let Start = Program.Offset() as usize;
        let mut End = Serialized.len();
        let (Input, Measurement) = loop {
            Context.Control.SafePoint(Journal).await?;
            let Envelope = json!({"PreviousSummary":Program.Summary,"SourceDigest":Program.SerializedDigest,"ByteStart":Start,"ByteEnd":End,"TotalBytes":Serialized.len(),"Fragment":&Serialized[Start..End]});
            let mut Input = vec![TextMessage("User", Envelope.to_string())];
            ChunkedCompaction::AppendRequest(&mut Input, Prompt, &Program.Request);
            let Measurement = self
                .Model
                .MeasureOwned(
                    Inference::ModelRequest {
                        Context: &SummaryContext,
                        Messages: &Input,
                        Tools: &[],
                        RemainingTokens: Tokens,
                    },
                    Journal,
                )
                .await?;
            if Measurement.Fits {
                break (Input, Measurement);
            }
            let First = Start
                + Serialized[Start..]
                    .chars()
                    .next()
                    .expect("remaining source")
                    .len_utf8();
            if End == First {
                return Err(Fault::New(
                    "Compaction.ChunkCapacity",
                    "No fragment fits with the previous summary",
                ));
            }
            let mut Next = Start + (End - Start) / 2;
            while Next > Start && !Serialized.is_char_boundary(Next) {
                Next -= 1;
            }
            End = Next.max(First);
        };
        Ok(SummaryStep {
            Input,
            End: End as u64,
            Measurement: Some(Measurement),
            SampleId: String::new(),
            Tokens,
        })
    }
    pub(crate) async fn ResumeSummaryProgram(
        &self,
        Current: &SessionContext,
        Journal: &dyn Journal,
        mut Program: SummaryProgram,
    ) -> Result<ContextCompaction> {
        let Original = Program.Original.clone();
        let Context = Original.Context(Current.Control.clone());
        let Source = &Original.Messages;
        if Context.RunId != Current.RunId
            || Context.SessionId != Current.SessionId
            || Context.WorkspaceId != Current.WorkspaceId
            || Compaction::SourceDigest(&Journal.Messages().await?) != Program.SourceDigest
        {
            return Err(Fault::New(
                "Compaction.Stale",
                "Summary program no longer matches its original execution source",
            ));
        }
        let Split = Program.Split as usize;
        let Policy = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .expect("captured policy");
        let Prompt = Context
            .Snapshot
            .Prompts
            .get(if Program.Chunked {
                "CompactChunk"
            } else {
                "Compact"
            })
            .expect("captured summary prompt");
        let Serialized = if Program.Chunked {
            Some(ChunkedCompaction::SerializedPrefix(
                &Source[..Split],
                Policy.Chunked.as_ref().unwrap().MaxSourceBytes,
            )?)
        } else {
            None
        };
        if let Some(Serialized) = &Serialized
            && (Some(Digest(Serialized.as_bytes())) != Program.SerializedDigest
                || Serialized.len() as u64 != Program.SourceBytes)
        {
            return Err(Fault::New(
                "Compaction.Program",
                "Summary source serialization changed",
            ));
        }
        let Summarizer = if Program.SummarySelectionId.is_some() {
            let Projected = Native::Project(&Skills::ModelMessages(&Source[..Split]), "Summary")?;
            let Selected = self
                .Summarizer(&Context, Journal, &Projected, Original.RemainingTokens)
                .await?;
            if Selected
                .GatewaySelection
                .as_ref()
                .map(|Selection| Selection.Intent.Id.as_str())
                != Program.SummarySelectionId.as_deref()
            {
                return Err(Fault::New(
                    "Compaction.Program",
                    "Summary recovery selected a different summary model",
                ));
            }
            Selected
        } else {
            Context.clone()
        };
        while !Program.Done {
            Context.Control.SafePoint(Journal).await?;
            if Program.Pending.is_none() {
                let Tokens = Program.NextBudget();
                if Tokens == 0 {
                    return Err(Fault::New(
                        "Budget.Output",
                        "Summary exhausted its original allowance",
                    ));
                }
                let Step = if let Some(Serialized) = &Serialized {
                    self.FitSummaryChunk(&Summarizer, Journal, &Program, Prompt, Serialized, Tokens)
                        .await?
                } else {
                    let mut Input =
                        Native::Project(&Skills::ModelMessages(&Source[..Split]), "Summary")?;
                    ChunkedCompaction::AppendRequest(&mut Input, Prompt, &Program.Request);
                    SummaryStep {
                        Input,
                        End: 0,
                        Measurement: None,
                        SampleId: String::new(),
                        Tokens,
                    }
                };
                Program = Journal.StageSummaryStep(&Program, &Step).await?;
            }
            let Step = Program.Pending.as_ref().expect("staged step");
            let SummaryContext = ChunkedCompaction::WithPrompt(&Summarizer, Prompt, Step.Tokens);
            let Reservation = SamplingReservation {
                Id: Step.SampleId.clone(),
                Tokens: Step.Tokens,
            };
            let Output = self
                .Model
                .GenerateOwned(
                    Inference::ModelRequest {
                        Context: &SummaryContext,
                        Messages: &Step.Input,
                        Tools: &[],
                        RemainingTokens: Step.Tokens,
                    },
                    Journal,
                    &Reservation,
                    SamplingKind::Summary,
                    &Compaction::SummaryEvents,
                )
                .await?;
            Native::ValidateOutput(&SummaryContext.Inference(), &Output.Message)?;
            Program = Journal.CommitSummaryStep(&Program, &Output).await?;
        }
        let mut Projected = vec![TextMessage("User", &Program.Summary)];
        Projected.extend_from_slice(&Source[Split..]);
        let After = self
            .Model
            .MeasureOwned(
                Inference::ModelRequest {
                    Context: &Context,
                    Messages: &Skills::ModelMessages(&Projected),
                    Tools: &Context.Snapshot.ToolDefinitions,
                    RemainingTokens: if Program.Automatic {
                        Program
                            .Original
                            .RemainingTokens
                            .saturating_sub(Program.Used)
                    } else {
                        Program.Original.RemainingTokens
                    },
                },
                Journal,
            )
            .await?;
        Context::RequireFit(&After)?;
        if After.InputTokens >= Program.Before.InputTokens {
            return Err(Fault::New(
                "Compaction.NoSavings",
                "Summary did not reduce context input tokens",
            ));
        }
        Context.Control.SafePoint(Journal).await?;
        Ok(ContextCompaction {
            SummaryBinding: Program.SummarySelectionId.as_ref().map(|_| {
                crate::Gateway::Snapshot::Version(
                    &Summarizer.Snapshot.Binding.Id,
                    Summarizer.Snapshot.Binding.Revision,
                )
            }),
            SummarySelectionId: Program.SummarySelectionId.clone(),
            Id: Program.Id,
            SessionId: Context.SessionId,
            RunId: Context.RunId,
            ModelSelectionId: Context
                .GatewaySelection
                .as_ref()
                .map(|Selection| Selection.Intent.Id.clone()),
            Trigger: Compaction::Trigger(&Program.Request, Program.Automatic),
            ParentId: Source
                .first()
                .and_then(|Message| Message.Id.strip_prefix("compaction:"))
                .map(str::to_owned),
            ThroughMessageId: Source[Split - 1].Id.clone(),
            SourceDigest: Program.SourceDigest,
            Summary: Program.Summary,
            Prompt: Prompt.Reference.clone(),
            PromptDigest: Prompt.Sha256.clone(),
            Before: Program.Before,
            After,
            SummarizedMessages: Split as u64,
            RetainedMessages: (Source.len() - Split) as u64,
            SummaryOutputTokens: Program.Used,
            Chunking: Program.Chunked.then(|| CompactionChunking {
                SourceBytes: Program.SourceBytes,
                SourceDigest: Program.SerializedDigest.unwrap(),
                Steps: Program.Steps,
            }),
            TaskMemo: None,
        })
    }
}
