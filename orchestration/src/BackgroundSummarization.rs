use crate::*;
use ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest;
impl Execution<'_> {
    pub(crate) async fn BackgroundSummary(
        &self,
        Context: &SessionContext,
        Journal: &dyn CompactionJournal,
        Request: &CompactionRequest,
        Budget: u64,
        Automatic: bool,
    ) -> Result<ContextCompaction> {
        if let Some(Programs) = Journal.SummaryPrograms()
            && let Some(Program) = Programs.PendingSummaryProgram().await?
        {
            if Program.Request != *Request || Program.Automatic != Automatic {
                return Err(Fault::New(
                    "Compaction.Program",
                    "Summary recovery differs from its original request",
                ));
            }
            return self.ResumeSummaryProgram(Context, Programs, Program).await;
        }
        ArmillaryServerPorts::Compaction::ValidatePolicy(&Context.Snapshot)?;
        let Source = Journal.Messages().await?;
        let Policy = Context
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .ok_or_else(|| Fault::New("Compaction.Disabled", "No summary policy"))?;
        let mut Split = ArmillaryServerPorts::Compaction::Split(&Source, Policy.KeepRecentRounds)?;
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
        let SummaryContext =
            ArmillaryServerPorts::ChunkedCompaction::WithPrompt(&Summarizer, Prompt, Tokens);
        let mut Input = Projected.clone();
        ArmillaryServerPorts::ChunkedCompaction::AppendRequest(&mut Input, Prompt, Request);
        let Serialized = Policy
            .Chunked
            .as_ref()
            .map(|Policy| {
                ArmillaryServerPorts::ChunkedCompaction::SerializedPrefix(
                    &Source[..Split],
                    Policy.MaxSourceBytes,
                )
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
            SourceDigest: ArmillaryServerPorts::Compaction::SourceDigest(&Source),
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
        let Journal = Journal.SummaryPrograms().ok_or_else(|| {
            Fault::New(
                "Compaction.Unsupported",
                "Journal cannot preserve a summary program",
            )
        })?;
        let Program = Journal.BeginSummaryProgram(&Program).await?;
        self.ResumeSummaryProgram(Context, Journal, Program).await
    }
    /// Finds the longest next source fragment that fits beside the previous summary.
    async fn FitSummaryChunk(
        &self,
        Context: &SessionContext,
        Journal: &dyn InferenceJournal,
        Program: &SummaryProgram,
        Prompt: &PromptSnapshot,
        Serialized: &str,
        Tokens: u64,
    ) -> Result<SummaryStep> {
        let SummaryContext =
            ArmillaryServerPorts::ChunkedCompaction::WithPrompt(Context, Prompt, Tokens);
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
            ArmillaryServerPorts::ChunkedCompaction::AppendRequest(
                &mut Input,
                Prompt,
                &Program.Request,
            );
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
        Journal: &dyn SummaryProgramJournal,
        mut Program: SummaryProgram,
    ) -> Result<ContextCompaction> {
        let Original = Program.Original.clone();
        let Context = Original.Context(Current.Control.clone());
        let Source = &Original.Messages;
        if Context.RunId != Current.RunId
            || Context.SessionId != Current.SessionId
            || Context.WorkspaceId != Current.WorkspaceId
            || ArmillaryServerPorts::Compaction::SourceDigest(&Journal.Messages().await?)
                != Program.SourceDigest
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
            Some(ArmillaryServerPorts::ChunkedCompaction::SerializedPrefix(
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
                    ArmillaryServerPorts::ChunkedCompaction::AppendRequest(
                        &mut Input,
                        Prompt,
                        &Program.Request,
                    );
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
            let SummaryContext = ArmillaryServerPorts::ChunkedCompaction::WithPrompt(
                &Summarizer,
                Prompt,
                Step.Tokens,
            );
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
                    &ArmillaryServerPorts::Compaction::SummaryEvents,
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
            Trigger: ArmillaryServerPorts::Compaction::Trigger(&Program.Request, Program.Automatic),
            ParentId: Source
                .first()
                .and_then(|Message| Message.Id.strip_prefix("compaction:"))
                .map(str::to_owned),
            ThroughMessageId: Source[Split - 1].Id.clone(),
            SourceDigest: Program.SourceDigest,
            Summary: Program.Summary,
            // Publication keeps compaction prompts to one referenced Prompt.
            Prompt: Prompt.Reference.clone().ok_or_else(|| {
                Fault::New(
                    "Compaction.Prompt",
                    "A compaction prompt references one Prompt",
                )
            })?,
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
