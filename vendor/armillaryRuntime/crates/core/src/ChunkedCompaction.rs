//! Measured rolling summaries. Source fragments are data, never native tool calls.
use crate::*;
use std::io::Write;

pub(crate) struct PreparedSummary {
    pub text: String,
    pub outputTokens: u64,
    pub prompt: PromptSnapshot,
    pub chunking: Option<CompactionChunking>,
    /// The selection and binding on the summary Route that wrote the summary.
    pub summarizer: Option<(String, VersionRef)>,
}
/// Fail while serializing rather than allocating an unbounded transcript copy.
pub fn serializedPrefix(source: &[Message], limit: u64) -> Result<String> {
    struct Limited {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl Write for Limited {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            if buffer.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("source limit"));
            }
            self.bytes.extend_from_slice(buffer);
            Ok(buffer.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Limited {
        bytes: vec![],
        limit: limit as usize,
    };
    serde_json::to_writer(
        &mut writer,
        &crate::Native::summaryData(&Skills::modelMessages(source))?,
    )
    .map_err(|_| {
        Fault::new(
            "compaction.sourceLimit",
            "Summary source exceeds its byte limit",
        )
    })?;
    Ok(String::from_utf8(writer.bytes).expect("JSON is UTF-8"))
}
pub fn summaryText(output: &ModelOutput, budget: u64) -> Result<(String, u64)> {
    if output.message.role != "assistant"
        || output.outputTokens == 0
        || output.outputTokens > budget
        || output.message.blocks.iter().any(|block| {
            !matches!(block.kind.as_str(), "text" | "reasoning")
                || block.toolCall.is_some()
                || block.toolResult.is_some()
                || block.artifact.is_some()
        })
    {
        return Err(Fault::new(
            "compaction.invalidSummary",
            "Summary must contain only assistant text within the output budget",
        ));
    }
    let text = output
        .message
        .blocks
        .iter()
        .filter(|block| block.kind == "text")
        .filter_map(|block| block.text.as_deref())
        .collect::<Vec<_>>()
        .join("");
    if text.trim().is_empty() || text.len() > crate::Limits::SUMMARY_TEXT_BYTES {
        return Err(Fault::new(
            "compaction.invalidSummary",
            format!(
                "Summary is empty or exceeds {}",
                crate::Limits::byteSize(crate::Limits::SUMMARY_TEXT_BYTES)
            ),
        ));
    }
    Ok((text, output.outputTokens))
}
pub(crate) fn appendRequest(
    input: &mut Vec<Message>,
    prompt: &PromptSnapshot,
    request: &CompactionRequest,
) {
    input.push(textMessage("user", &prompt.content));
    if let Some(instructions) = request
        .instructions
        .as_ref()
        .filter(|instructions| !instructions.trim().is_empty())
    {
        input.push(textMessage("user", instructions));
    }
}
pub(crate) fn withPrompt(
    context: &SessionContext,
    prompt: &PromptSnapshot,
    budget: u64,
) -> SessionContext {
    let mut next = context.clone();
    next.modelControls = None;
    next.modelTools = crate::NativeTools::ModelToolMode::Disabled;
    next.snapshot.recipe.permissions.nativeTools = None;
    next.snapshot.prompts.remove("memory");
    next.snapshot.memoryContext = None;
    next.snapshot.sourceMemoryContext = None;
    next.snapshot
        .prompts
        .insert("system".into(), prompt.clone());
    next.snapshot.binding.maxOutputTokens = budget;
    next
}
impl Runtime {
    /// The context that writes summaries: the Session's own, or a model selected on the
    /// compaction policy's summary Route.
    pub(crate) async fn summarizer(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        messages: &[Message],
        remaining: u64,
    ) -> Result<SessionContext> {
        let Some(route) = &context.snapshot.summaryRoute else {
            return Ok(context.clone());
        };
        let mut summaryContext = context.clone();
        summaryContext.gatewaySelection = None;
        summaryContext.modelControls = None;
        let key = crate::Gateway::Selection::modelKey(&crate::Gateway::Snapshot::version(
            &summaryContext.snapshot.binding.id,
            summaryContext.snapshot.binding.revision,
        ));
        summaryContext.snapshot.gatewayRoutes =
            Some(std::collections::BTreeMap::from([(key, route.clone())]));
        self.model
            .selectOwned(
                crate::Inference::ModelRequest {
                    context: &summaryContext,
                    messages,
                    tools: &[],
                    remainingTokens: remaining,
                },
                journal,
                "summary",
            )
            .await
    }
    /// Reserves one sampling beside the conversation, generates it in `summaryContext` and
    /// commits the validated output.
    pub(crate) async fn sampleAside(
        &self,
        kind: SamplingKind,
        context: &SessionContext,
        summaryContext: &SessionContext,
        journal: &dyn Journal,
        input: &[Message],
        callBudget: u64,
    ) -> Result<ModelOutput> {
        context.control.safePoint(journal).await?;
        let reservation = loop {
            context.control.safePoint(journal).await?;
            match journal
                .reserveSelectedSampling(
                    kind,
                    callBudget,
                    context
                        .gatewaySelection
                        .as_ref()
                        .map(|selection| selection.intent.id.as_str()),
                )
                .await
            {
                Err(error) if error.code == "budget.paused" => continue,
                result => break result?,
            }
        };
        let output = self
            .model
            .generateOwned(
                crate::Inference::ModelRequest {
                    context: summaryContext,
                    messages: input,
                    tools: &[],
                    remainingTokens: callBudget,
                },
                journal,
                &reservation,
                kind,
                &Compaction::SummaryEvents,
            )
            .await?;
        crate::Native::validateOutput(&summaryContext.inference(), &output.message)?;
        journal.commitSampling(&reservation, &output).await?;
        Ok(output)
    }
    pub(crate) async fn prepareSummaryOutput(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        source: &[Message],
        request: &CompactionRequest,
        budget: u64,
        automatic: bool,
    ) -> Result<PreparedSummary> {
        let policy = context
            .snapshot
            .recipe
            .compaction
            .as_ref()
            .expect("Validated policy");
        let projected = crate::Native::project(&Skills::modelMessages(source), "summary")?;
        let summarizer = self
            .summarizer(context, journal, &projected, budget)
            .await?;
        let routed = context.snapshot.summaryRoute.is_some().then(|| {
            (
                summarizer
                    .gatewaySelection
                    .as_ref()
                    .map(|selection| selection.intent.id.clone())
                    .unwrap_or_default(),
                crate::Gateway::Snapshot::version(
                    &summarizer.snapshot.binding.id,
                    summarizer.snapshot.binding.revision,
                ),
            )
        });
        let total = Compaction::summaryBudget(&context.snapshot, budget, automatic).min(
            Compaction::summaryBudget(&summarizer.snapshot, budget, automatic),
        );
        let perCall = policy
            .maxSummaryTokens
            .min(summarizer.snapshot.binding.maxOutputTokens);
        let callBudget = perCall.min(total);
        if callBudget == 0 {
            return Err(Fault::new(
                "budget.output",
                "No summary output budget remains",
            ));
        }
        let prompt = context
            .snapshot
            .prompts
            .get("compact")
            .expect("Validated prompt");
        let summaryContext = withPrompt(&summarizer, prompt, callBudget);
        let mut input = projected;
        appendRequest(&mut input, prompt, request);
        let serialized = policy
            .chunked
            .as_ref()
            .map(|policy| serializedPrefix(source, policy.maxSourceBytes))
            .transpose()?;
        let useChunks = if policy.chunked.is_some() {
            !self
                .model
                .measureOwned(
                    crate::Inference::ModelRequest {
                        context: &summaryContext,
                        messages: &input,
                        tools: &[],
                        remainingTokens: callBudget,
                    },
                    journal,
                )
                .await?
                .fits
        } else {
            false
        };
        if !useChunks {
            let output = self
                .sampleAside(
                    SamplingKind::Summary,
                    &summarizer,
                    &summaryContext,
                    journal,
                    &input,
                    callBudget,
                )
                .await?;
            let (text, outputTokens) = summaryText(&output, callBudget)?;
            return Ok(PreparedSummary {
                text,
                outputTokens,
                prompt: prompt.clone(),
                chunking: None,
                summarizer: routed,
            });
        }
        let chunked = policy.chunked.as_ref().expect("Chunked policy");
        let source = serialized.expect("Bounded source");
        let sourceDigest = digest(source.as_bytes());
        let prompt = context
            .snapshot
            .prompts
            .get("compactChunk")
            .expect("Validated chunk prompt");
        let mut summary = String::new();
        let mut start = 0usize;
        let mut outputTokens = 0u64;
        let mut steps = Vec::new();
        while start < source.len() {
            context.control.safePoint(journal).await?;
            if steps.len() as u64 >= chunked.maxCalls {
                return Err(Fault::new(
                    "compaction.chunkCalls",
                    "Summary exhausted its chunk call limit",
                ));
            }
            let callBudget = perCall.min(total - outputTokens);
            if callBudget == 0 {
                return Err(Fault::new(
                    "budget.output",
                    "Summary exhausted its aggregate output budget",
                ));
            }
            let summaryContext = withPrompt(&summarizer, prompt, callBudget);
            let mut end = source.len();
            let (input, measurement) = loop {
                context.control.safePoint(journal).await?;
                let envelope = json!({"previousSummary":summary,"sourceDigest":sourceDigest,"byteStart":start,"byteEnd":end,"totalBytes":source.len(),"fragment":&source[start..end]});
                let mut input = vec![textMessage("user", envelope.to_string())];
                appendRequest(&mut input, prompt, request);
                let measurement = self
                    .model
                    .measureOwned(
                        crate::Inference::ModelRequest {
                            context: &summaryContext,
                            messages: &input,
                            tools: &[],
                            remainingTokens: callBudget,
                        },
                        journal,
                    )
                    .await?;
                if measurement.fits {
                    break (input, measurement);
                }
                let first = start
                    + source[start..]
                        .chars()
                        .next()
                        .expect("Nonempty remainder")
                        .len_utf8();
                if end == first {
                    return Err(Fault::new(
                        "compaction.chunkCapacity",
                        "No source fragment fits with the prior summary and instructions",
                    ));
                }
                let mut smaller = start + (end - start) / 2;
                while smaller > start && !source.is_char_boundary(smaller) {
                    smaller -= 1;
                }
                end = smaller.max(first);
            };
            let output = self
                .sampleAside(
                    SamplingKind::Summary,
                    &summarizer,
                    &summaryContext,
                    journal,
                    &input,
                    callBudget,
                )
                .await?;
            let (next, used) = summaryText(&output, callBudget)?;
            summary = next;
            outputTokens += used;
            steps.push(CompactionChunk {
                startByte: start as u64,
                endByte: end as u64,
                measurement,
                outputTokens: used,
            });
            start = end;
        }
        Ok(PreparedSummary {
            text: summary,
            outputTokens,
            prompt: prompt.clone(),
            chunking: Some(CompactionChunking {
                sourceBytes: source.len() as u64,
                sourceDigest,
                steps,
            }),
            summarizer: routed,
        })
    }
}

/// Check trusted execution evidence again at the atomic publication boundary.
pub fn validateEvidence(
    snapshot: &SessionSnapshot,
    checkpoint: &ContextCompaction,
    prefix: &[Message],
) -> Result<()> {
    let Some(evidence) = &checkpoint.chunking else {
        return Ok(());
    };
    let invalid = || {
        Fault::new(
            "compaction.chunkEvidence",
            "Chunk evidence does not match the frozen policy and source",
        )
    };
    let policy = snapshot.recipe.compaction.as_ref().ok_or_else(invalid)?;
    let chunked = policy.chunked.as_ref().ok_or_else(invalid)?;
    let prompt = snapshot.prompts.get("compactChunk").ok_or_else(invalid)?;
    let source = serializedPrefix(prefix, chunked.maxSourceBytes)?;
    if evidence.sourceBytes != source.len() as u64
        || evidence.sourceDigest != digest(source.as_bytes())
        || checkpoint.prompt != prompt.reference
        || checkpoint.promptDigest != prompt.sha256
        || evidence.steps.is_empty()
        || evidence.steps.len() as u64 > chunked.maxCalls
    {
        return Err(invalid());
    }
    let mut end = 0;
    let mut output = 0;
    let total = Compaction::summaryBudget(
        snapshot,
        snapshot.recipe.budget.maxOutputTokens,
        checkpoint.trigger.is_some(),
    );
    for step in &evidence.steps {
        if step.startByte != end
            || step.endByte <= end
            || step.endByte > source.len() as u64
            || !source.is_char_boundary(step.startByte as usize)
            || !source.is_char_boundary(step.endByte as usize)
            || !step.measurement.fits
            || step.measurement.configuredContextTokens != snapshot.binding.contextTokens
            || step.measurement.effectiveContextTokens > snapshot.binding.contextTokens
            || step.measurement.reservedOutputTokens > total.saturating_sub(output)
            || step.measurement.binding.id != snapshot.binding.id
            || step.measurement.binding.revision != snapshot.binding.revision
            || step.outputTokens > step.measurement.reservedOutputTokens
            || step.outputTokens == 0
            || step.measurement.reservedOutputTokens
                > policy
                    .maxSummaryTokens
                    .min(snapshot.binding.maxOutputTokens)
            || step
                .measurement
                .inputTokens
                .saturating_add(crate::Context::contextOutputTokens(&step.measurement))
                > step.measurement.effectiveContextTokens
        {
            return Err(invalid());
        }
        end = step.endByte;
        output += step.outputTokens;
    }
    if end != evidence.sourceBytes
        || output != checkpoint.summaryOutputTokens
        || output > chunked.maxTotalOutputTokens
        || output > total
    {
        return Err(invalid());
    }
    Ok(())
}
