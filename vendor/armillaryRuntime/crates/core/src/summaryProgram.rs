//! Background summaries preserve their program counter and original input budget.
use crate::gateway::operations::RemoteModelRequest;
use crate::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SummaryStep {
    pub input: Vec<Message>,
    pub end: u64,
    pub measurement: Option<ContextMeasurement>,
    pub sampleId: String,
    pub tokens: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SummaryProgram {
    pub id: String,
    pub original: RemoteModelRequest,
    pub request: CompactionRequest,
    pub automatic: bool,
    pub automaticId: Option<String>,
    pub sourceDigest: String,
    pub split: u64,
    pub before: ContextMeasurement,
    pub total: u64,
    pub perCall: u64,
    pub chunked: bool,
    pub sourceBytes: u64,
    pub serializedDigest: Option<String>,
    pub summary: String,
    pub used: u64,
    pub steps: Vec<CompactionChunk>,
    pub pending: Option<SummaryStep>,
    pub done: bool,
    /// The selection on the summary Route that samples the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summarySelectionId: Option<String>,
}
impl SummaryProgram {
    pub fn selection(&self) -> Option<&str> {
        self.original
            .gatewaySelection
            .as_ref()
            .map(|selection| selection.intent.id.as_str())
    }
    /// The selection summary samplings are reserved under.
    pub fn sampling(&self) -> Option<&str> {
        self.summarySelectionId
            .as_deref()
            .or_else(|| self.selection())
    }
    pub fn nextBudget(&self) -> u64 {
        self.perCall.min(self.total.saturating_sub(self.used))
    }
    pub fn offset(&self) -> u64 {
        self.steps.last().map_or(0, |step| step.endByte)
    }
    pub fn completed(&self, output: &ModelOutput) -> Result<Self> {
        let step = self
            .pending
            .as_ref()
            .ok_or_else(|| Fault::new("compaction.program", "Summary has no pending step"))?;
        let (text, used) = chunkedCompaction::summaryText(output, step.tokens)?;
        let mut next = self.clone();
        next.summary = text;
        next.used = next
            .used
            .checked_add(used)
            .filter(|sum| *sum <= next.total)
            .ok_or_else(|| {
                Fault::new(
                    "budget.output",
                    "Summary exceeds its original aggregate allowance",
                )
            })?;
        if let Some(measurement) = &step.measurement {
            next.steps.push(CompactionChunk {
                startByte: self.offset(),
                endByte: step.end,
                measurement: measurement.clone(),
                outputTokens: used,
            });
        }
        next.done = !self.chunked || step.end == self.sourceBytes;
        next.pending = None;
        Ok(next)
    }
}
impl Runtime {
    pub(crate) async fn backgroundSummary(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        request: &CompactionRequest,
        budget: u64,
        automatic: bool,
    ) -> Result<ContextCompaction> {
        if let Some(program) = journal.pendingSummaryProgram().await? {
            if program.request != *request || program.automatic != automatic {
                return Err(Fault::new(
                    "compaction.program",
                    "Summary recovery differs from its original request",
                ));
            }
            return self.resumeSummaryProgram(context, journal, program).await;
        }
        compaction::validatePolicy(&context.snapshot)?;
        let source = journal.messages().await?;
        let policy = context
            .snapshot
            .recipe
            .compaction
            .as_ref()
            .ok_or_else(|| Fault::new("compaction.disabled", "No summary policy"))?;
        let mut split = compaction::split(&source, policy.keepRecentRounds)?;
        // Retained rounds that leave no room for a full summary are summarized too:
        // one oversized round of tool results otherwise survives every compaction.
        if split < source.len() {
            let summaryTokens = policy
                .maxSummaryTokens
                .min(context.snapshot.binding.maxOutputTokens);
            let retained = self
                .model
                .measureOwned(
                    inference::ModelRequest {
                        context,
                        messages: &skills::modelMessages(&source[split..]),
                        tools: &context.snapshot.toolDefinitions,
                        remainingTokens: budget,
                    },
                    journal,
                )
                .await?;
            if retained.remainingInputTokens < summaryTokens {
                split = source.len();
            }
        }
        if source[split - 1].id.starts_with("compaction:") {
            return Err(Fault::new(
                "compaction.empty",
                "No new original history to summarize",
            ));
        }
        let projected = native::project(&skills::modelMessages(&source[..split]), "summary")?;
        let summarizer = self
            .summarizer(context, journal, &projected, budget)
            .await?;
        let total = compaction::summaryBudget(&context.snapshot, budget, automatic).min(
            compaction::summaryBudget(&summarizer.snapshot, budget, automatic),
        );
        let perCall = policy
            .maxSummaryTokens
            .min(summarizer.snapshot.binding.maxOutputTokens);
        let tokens = perCall.min(total);
        if tokens == 0 {
            return Err(Fault::new("budget.output", "No summary allowance remains"));
        }
        let before = self
            .model
            .measureOwned(
                inference::ModelRequest {
                    context,
                    messages: &skills::modelMessages(&source),
                    tools: &context.snapshot.toolDefinitions,
                    remainingTokens: budget,
                },
                journal,
            )
            .await?;
        let prompt = context
            .snapshot
            .prompts
            .get("compact")
            .expect("validated compact prompt");
        let summaryContext = chunkedCompaction::withPrompt(&summarizer, prompt, tokens);
        let mut input = projected.clone();
        chunkedCompaction::appendRequest(&mut input, prompt, request);
        let serialized = policy
            .chunked
            .as_ref()
            .map(|policy| {
                chunkedCompaction::serializedPrefix(&source[..split], policy.maxSourceBytes)
            })
            .transpose()?;
        let chunked = if serialized.is_some() {
            !self
                .model
                .measureOwned(
                    inference::ModelRequest {
                        context: &summaryContext,
                        messages: &input,
                        tools: &[],
                        remainingTokens: tokens,
                    },
                    journal,
                )
                .await?
                .fits
        } else {
            false
        };
        let program = SummaryProgram {
            id: id(),
            original: RemoteModelRequest::capture(inference::ModelRequest {
                context,
                messages: &source,
                tools: &context.snapshot.toolDefinitions,
                remainingTokens: budget,
            }),
            request: request.clone(),
            automatic,
            automaticId: None,
            sourceDigest: compaction::sourceDigest(&source),
            split: split as u64,
            before,
            total,
            perCall,
            chunked,
            sourceBytes: if chunked {
                serialized.as_ref().unwrap().len() as u64
            } else {
                0
            },
            serializedDigest: chunked.then(|| digest(serialized.as_ref().unwrap().as_bytes())),
            summary: String::new(),
            used: 0,
            steps: vec![],
            pending: None,
            done: false,
            summarySelectionId: context.snapshot.summaryRoute.as_ref().and_then(|_| {
                summarizer
                    .gatewaySelection
                    .as_ref()
                    .map(|selection| selection.intent.id.clone())
            }),
        };
        let program = journal.beginSummaryProgram(&program).await?;
        self.resumeSummaryProgram(context, journal, program).await
    }
    /// Finds the longest next source fragment that fits beside the previous summary.
    async fn fitSummaryChunk(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        program: &SummaryProgram,
        prompt: &PromptSnapshot,
        serialized: &str,
        tokens: u64,
    ) -> Result<SummaryStep> {
        let summaryContext = chunkedCompaction::withPrompt(context, prompt, tokens);
        let policy = context
            .snapshot
            .recipe
            .compaction
            .as_ref()
            .expect("captured policy");
        if program.steps.len() as u64 >= policy.chunked.as_ref().unwrap().maxCalls {
            return Err(Fault::new(
                "compaction.chunkCalls",
                "Summary exhausted its original chunk call limit",
            ));
        }
        let start = program.offset() as usize;
        let mut end = serialized.len();
        let (input, measurement) = loop {
            context.control.safePoint(journal).await?;
            let envelope = json!({"previousSummary":program.summary,"sourceDigest":program.serializedDigest,"byteStart":start,"byteEnd":end,"totalBytes":serialized.len(),"fragment":&serialized[start..end]});
            let mut input = vec![textMessage("user", envelope.to_string())];
            chunkedCompaction::appendRequest(&mut input, prompt, &program.request);
            let measurement = self
                .model
                .measureOwned(
                    inference::ModelRequest {
                        context: &summaryContext,
                        messages: &input,
                        tools: &[],
                        remainingTokens: tokens,
                    },
                    journal,
                )
                .await?;
            if measurement.fits {
                break (input, measurement);
            }
            let first = start
                + serialized[start..]
                    .chars()
                    .next()
                    .expect("remaining source")
                    .len_utf8();
            if end == first {
                return Err(Fault::new(
                    "compaction.chunkCapacity",
                    "No fragment fits with the previous summary",
                ));
            }
            let mut next = start + (end - start) / 2;
            while next > start && !serialized.is_char_boundary(next) {
                next -= 1;
            }
            end = next.max(first);
        };
        Ok(SummaryStep {
            input,
            end: end as u64,
            measurement: Some(measurement),
            sampleId: String::new(),
            tokens,
        })
    }
    pub(crate) async fn resumeSummaryProgram(
        &self,
        current: &SessionContext,
        journal: &dyn Journal,
        mut program: SummaryProgram,
    ) -> Result<ContextCompaction> {
        let original = program.original.clone();
        let context = original.context(current.control.clone());
        let source = &original.messages;
        if context.runId != current.runId
            || context.sessionId != current.sessionId
            || context.workspaceId != current.workspaceId
            || compaction::sourceDigest(&journal.messages().await?) != program.sourceDigest
        {
            return Err(Fault::new(
                "compaction.stale",
                "Summary program no longer matches its original execution source",
            ));
        }
        let split = program.split as usize;
        let policy = context
            .snapshot
            .recipe
            .compaction
            .as_ref()
            .expect("captured policy");
        let prompt = context
            .snapshot
            .prompts
            .get(if program.chunked {
                "compactChunk"
            } else {
                "compact"
            })
            .expect("captured summary prompt");
        let serialized = if program.chunked {
            Some(chunkedCompaction::serializedPrefix(
                &source[..split],
                policy.chunked.as_ref().unwrap().maxSourceBytes,
            )?)
        } else {
            None
        };
        if let Some(serialized) = &serialized
            && (Some(digest(serialized.as_bytes())) != program.serializedDigest
                || serialized.len() as u64 != program.sourceBytes)
        {
            return Err(Fault::new(
                "compaction.program",
                "Summary source serialization changed",
            ));
        }
        let summarizer = if program.summarySelectionId.is_some() {
            let projected = native::project(&skills::modelMessages(&source[..split]), "summary")?;
            let selected = self
                .summarizer(&context, journal, &projected, original.remainingTokens)
                .await?;
            if selected
                .gatewaySelection
                .as_ref()
                .map(|selection| selection.intent.id.as_str())
                != program.summarySelectionId.as_deref()
            {
                return Err(Fault::new(
                    "compaction.program",
                    "Summary recovery selected a different summary model",
                ));
            }
            selected
        } else {
            context.clone()
        };
        while !program.done {
            context.control.safePoint(journal).await?;
            if program.pending.is_none() {
                let tokens = program.nextBudget();
                if tokens == 0 {
                    return Err(Fault::new(
                        "budget.output",
                        "Summary exhausted its original allowance",
                    ));
                }
                let step = if let Some(serialized) = &serialized {
                    self.fitSummaryChunk(&summarizer, journal, &program, prompt, serialized, tokens)
                        .await?
                } else {
                    let mut input =
                        native::project(&skills::modelMessages(&source[..split]), "summary")?;
                    chunkedCompaction::appendRequest(&mut input, prompt, &program.request);
                    SummaryStep {
                        input,
                        end: 0,
                        measurement: None,
                        sampleId: String::new(),
                        tokens,
                    }
                };
                program = journal.stageSummaryStep(&program, &step).await?;
            }
            let step = program.pending.as_ref().expect("staged step");
            let summaryContext = chunkedCompaction::withPrompt(&summarizer, prompt, step.tokens);
            let reservation = SamplingReservation {
                id: step.sampleId.clone(),
                tokens: step.tokens,
            };
            let output = self
                .model
                .generateOwned(
                    inference::ModelRequest {
                        context: &summaryContext,
                        messages: &step.input,
                        tools: &[],
                        remainingTokens: step.tokens,
                    },
                    journal,
                    &reservation,
                    SamplingKind::Summary,
                    &compaction::SummaryEvents,
                )
                .await?;
            native::validateOutput(&summaryContext.inference(), &output.message)?;
            program = journal.commitSummaryStep(&program, &output).await?;
        }
        let mut projected = vec![textMessage("user", &program.summary)];
        projected.extend_from_slice(&source[split..]);
        let after = self
            .model
            .measureOwned(
                inference::ModelRequest {
                    context: &context,
                    messages: &skills::modelMessages(&projected),
                    tools: &context.snapshot.toolDefinitions,
                    remainingTokens: if program.automatic {
                        program
                            .original
                            .remainingTokens
                            .saturating_sub(program.used)
                    } else {
                        program.original.remainingTokens
                    },
                },
                journal,
            )
            .await?;
        context::requireFit(&after)?;
        if after.inputTokens >= program.before.inputTokens {
            return Err(Fault::new(
                "compaction.noSavings",
                "Summary did not reduce context input tokens",
            ));
        }
        context.control.safePoint(journal).await?;
        Ok(ContextCompaction {
            summaryBinding: program.summarySelectionId.as_ref().map(|_| {
                crate::gateway::snapshot::version(
                    &summarizer.snapshot.binding.id,
                    summarizer.snapshot.binding.revision,
                )
            }),
            summarySelectionId: program.summarySelectionId.clone(),
            id: program.id,
            sessionId: context.sessionId,
            runId: context.runId,
            modelSelectionId: context
                .gatewaySelection
                .as_ref()
                .map(|selection| selection.intent.id.clone()),
            trigger: compaction::trigger(&program.request, program.automatic),
            parentId: source
                .first()
                .and_then(|message| message.id.strip_prefix("compaction:"))
                .map(str::to_owned),
            throughMessageId: source[split - 1].id.clone(),
            sourceDigest: program.sourceDigest,
            summary: program.summary,
            prompt: prompt.reference.clone(),
            promptDigest: prompt.sha256.clone(),
            before: program.before,
            after,
            summarizedMessages: split as u64,
            retainedMessages: (source.len() - split) as u64,
            summaryOutputTokens: program.used,
            chunking: program.chunked.then(|| CompactionChunking {
                sourceBytes: program.sourceBytes,
                sourceDigest: program.serializedDigest.unwrap(),
                steps: program.steps,
            }),
            taskMemo: None,
        })
    }
}
