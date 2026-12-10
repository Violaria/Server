use crate::*;
use std::collections::HashSet;

/// Tool calls a Run may issue in one turn, and a node in its whole transcript.
const TOOL_CALL_LIMIT: usize = 32;
/// Time the tool calls of an ending execution get to stop and record what they
/// did.
pub const TOOL_SETTLEMENT: std::time::Duration = std::time::Duration::from_secs(5);
/// The call id of a Run's direct workflow submission. A retried Run finds the
/// receipt its ancestor accepted under this id.
pub const WORKFLOW_SUBMISSION: &str = "workflowSubmission";

/// Accepts one sampled assistant turn before it is committed: the output obeys
/// the driver contract and its reservation, and each tool call ID is new in
/// `seen`. `issued` counts earlier calls that share this turn's call limit.
pub(crate) fn acceptTurn(
    context: &SessionContext,
    output: &ModelOutput,
    reservedTokens: u64,
    issued: usize,
    seen: &mut HashSet<String>,
) -> Result<Vec<ToolCall>> {
    crate::Native::validateOutput(&context.inference(), &output.message)?;
    if output.outputTokens > reservedTokens {
        return Err(Fault::new(
            "budget.output",
            "Model exceeded its reserved output budget",
        ));
    }
    let calls: Vec<ToolCall> = output
        .message
        .blocks
        .iter()
        .filter_map(|block| block.toolCall.clone())
        .collect();
    if issued + calls.len() > TOOL_CALL_LIMIT {
        return Err(Fault::new(
            "tool.limit",
            "Model exceeded the tool call limit of this execution",
        ));
    }
    if calls
        .iter()
        .any(|call| call.id.is_empty() || !seen.insert(call.id.clone()))
    {
        return Err(Fault::new(
            "model.invalidCalls",
            "Tool call IDs must be nonempty and unique within the execution",
        ));
    }
    Ok(calls)
}

/// A turn that spent its whole output allowance and left nothing to show for it.
pub(crate) fn checkAnswered(
    context: &SessionContext,
    output: &ModelOutput,
    reservedTokens: u64,
) -> Result<()> {
    let allowance = reservedTokens.min(context.snapshot.binding.maxOutputTokens);
    let silent = output.message.blocks.iter().all(|block| {
        block.kind == "reasoning"
            || (block.kind == "text" && block.text.as_deref().unwrap_or_default().trim().is_empty())
    });
    if silent && output.outputTokens >= allowance {
        return Err(Fault::new(
            "model.outputLimit",
            "The model spent its output allowance without an answer",
        ));
    }
    Ok(())
}

pub struct Runtime {
    pub model: Arc<dyn LanguageModel>,
    pub tools: Arc<dyn ToolHost>,
    pub hooks: Arc<dyn Hooks::HookHost>,
}
impl Runtime {
    pub async fn run(&self, context: SessionContext, journal: Arc<dyn Journal>) -> Result<()> {
        self.runSelected(context, journal, None, None).await
    }
    /// An operator-selected workflow uses the same admitted tool path as a model call.
    pub async fn runWorkflow(
        &self,
        context: SessionContext,
        journal: Arc<dyn Journal>,
        workflow: &WorkflowRunInput,
    ) -> Result<()> {
        self.runSelected(context, journal, Some(workflow), None)
            .await
    }
    pub async fn runCompaction(
        &self,
        context: SessionContext,
        journal: Arc<dyn Journal>,
        request: &CompactionRequest,
    ) -> Result<()> {
        self.runSelected(context, journal, None, Some(request))
            .await
    }
    async fn runSelected(
        &self,
        mut context: SessionContext,
        journal: Arc<dyn Journal>,
        workflow: Option<&WorkflowRunInput>,
        compaction: Option<&CompactionRequest>,
    ) -> Result<()> {
        journal.transition(RunState::Running, None).await?;
        let deadline = match journal
            .budgetState()
            .await
            .and_then(|budget| budget.deadline())
        {
            Ok(deadline) => deadline.min(
                tokio::time::Instant::now()
                    + std::time::Duration::from_secs(context.snapshot.recipe.budget.timeoutSeconds),
            ),
            Err(error) => {
                journal.transition(RunState::Failed, Some(&error)).await?;
                return Err(error);
            }
        };
        if let Some(reuse) = compaction.and_then(|request| request.reuse.as_ref()) {
            let result = self
                .reuseSummary(&context, journal.as_ref(), reuse, deadline)
                .await;
            return match result {
                Ok(()) => Ok(()),
                Err(error) => {
                    let state = if context.control.stopping.load(Ordering::SeqCst) {
                        RunState::Interrupted
                    } else if error.code == "run.cancelled" {
                        RunState::Cancelled
                    } else {
                        RunState::Failed
                    };
                    journal.transition(state, Some(&error)).await?;
                    Err(error)
                }
            };
        }
        let parked = match journal.parkedToolTurn().await {
            Ok(parked) => parked,
            Err(error) => {
                journal.transition(RunState::Failed, Some(&error)).await?;
                return Err(error);
            }
        };
        if let Some(turn) = &parked {
            context
                .snapshot
                .memoryContext
                .clone_from(&turn.snapshot.memoryContext);
            context
                .snapshot
                .sourceMemoryContext
                .clone_from(&turn.snapshot.sourceMemoryContext);
        }
        let preparation =
            if parked.is_none() && workflow.is_none() && context.snapshot.recipe.memory.is_some() {
                self.prepareMemory(&mut context, journal.as_ref(), deadline)
                    .await
            } else {
                Ok(())
            };
        let preparation = match preparation {
            Ok(())
                if parked.is_none()
                    && workflow.is_none()
                    && compaction.is_none()
                    && SourceContext::enabled(&context.snapshot) =>
            {
                self.prepareSourceMemory(&mut context, journal.as_ref(), deadline)
                    .await
            }
            other => other,
        };
        let preparation = if preparation.is_ok() && compaction.is_some() {
            let selection = async {
                if let Some(program) = journal.pendingSummaryProgram().await? {
                    return Ok(program.original.context(context.control.clone()));
                }
                let messages = journal.messages().await?;
                let remaining = journal.budgetState().await?.remainingTokens();
                self.model
                    .selectOwned(
                        crate::Inference::ModelRequest {
                            context: &context,
                            messages: &messages,
                            tools: &context.snapshot.toolDefinitions,
                            remainingTokens: remaining,
                        },
                        journal.as_ref(),
                        "compaction",
                    )
                    .await
            };
            match self.within(&context, deadline, selection).await {
                Ok(selected) => {
                    context = selected;
                    Ok(())
                }
                Err(error) => Err(error),
            }
        } else {
            preparation
        };
        let result = if let Err(error) = preparation {
            Err(error)
        } else if let Some(request) = compaction {
            self.within(
                &context,
                deadline,
                self.prepareCompaction(&context, journal.as_ref(), request),
            )
            .await
            .map(Some)
        } else if let Some(workflow) = workflow {
            self.within(
                &context,
                deadline,
                self.submitWorkflow(
                    &context,
                    journal.as_ref(),
                    workflow,
                    parked.as_ref().map(|turn| turn.waitingCall.as_str()),
                ),
            )
            .await
            .map(|()| None)
        } else {
            self.execute(&context, journal.as_ref(), deadline, parked)
                .await
                .map(|()| None)
        };
        // Never race/drop an in-flight database commit against the timeout future.
        // The Store serializes persistent cancellation and commit under its write lock.
        let result = match result {
            Ok(Some(checkpoint)) => match self
                .commitSummary(&context, journal.as_ref(), &checkpoint, None, deadline)
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => Err(error),
            },
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        let state = match &result {
            Ok(()) => RunState::Completed,
            Err(_) if context.control.stopping.load(Ordering::SeqCst) => RunState::Interrupted,
            Err(error) if error.code == "run.cancelled" => RunState::Cancelled,
            Err(_) => RunState::Failed,
        };
        journal.transition(state, result.as_ref().err()).await?;
        result
    }
    async fn reuseSummary(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        request: &CompactionReuse,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        loop {
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            match journal.reuseCompaction(request).await {
                Err(error) if error.code == "compaction.paused" => continue,
                result => return result,
            }
        }
    }
    async fn prepareMemory(
        &self,
        context: &mut SessionContext,
        journal: &dyn Journal,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        self.within(context, deadline, context.control.safePoint(journal))
            .await?;
        let loaded = self
            .within(context, deadline, self.tools.loadMemory(context))
            .await?
            .ok_or_else(|| Fault::new("memory.unsupported", "Host has no memory provider"))?;
        Memory::validateContext(
            &loaded,
            &context.snapshot,
            &context.sessionId,
            &context.runId,
        )?;
        loop {
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            match journal.freezeMemory(&loaded).await {
                Err(error) if error.code == "memory.paused" => continue,
                result => {
                    let frozen = result?;
                    Memory::validateContext(
                        &frozen,
                        &context.snapshot,
                        &context.sessionId,
                        &context.runId,
                    )?;
                    context.snapshot.memoryContext = Some(frozen);
                    return Ok(());
                }
            }
        }
    }
    async fn submitWorkflow(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        workflow: &WorkflowRunInput,
        parkedCall: Option<&str>,
    ) -> Result<()> {
        context.control.safePoint(journal).await?;
        let call = self
            .tools
            .workflowSubmission(WORKFLOW_SUBMISSION, workflow)?;
        self.executeWorkflowCall(context, journal, &call, workflow, parkedCall)
            .await?;
        let result = journal.savedCall(&call).await?.ok_or_else(|| {
            Fault::new(
                "workflow.submission",
                "Workflow submission has no durable result",
            )
        })?;
        if result.isError {
            return Err(Fault::new(
                "workflow.submissionRejected",
                "Workflow submission failed or was denied",
            ));
        }
        journal.checkpoint("workflowSubmitted").await
    }
    pub(crate) async fn commitSummary(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        checkpoint: &ContextCompaction,
        attempt: Option<&str>,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        loop {
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            let result = if let Some(id) = attempt {
                journal.commitAutomaticCompaction(id, checkpoint).await
            } else {
                journal.commitCompaction(checkpoint).await
            };
            match result {
                Err(error) if error.code == "compaction.paused" => continue,
                result => return result,
            }
        }
    }
    pub(crate) async fn within<T>(
        &self,
        context: &SessionContext,
        deadline: tokio::time::Instant,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => {
                context.control.cancel.cancel();
                Err(Fault::new("budget.timeout", "Run exceeded its time budget"))
            },
            result = future => result,
        }
    }
    /// `within` for tool calls: at the deadline the execution is cancelled and
    /// its calls get time to stop and record what they did, so that an effect is
    /// left unknown only when its tool cannot say.
    async fn settled<T>(
        &self,
        context: &SessionContext,
        deadline: tokio::time::Instant,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::pin!(future);
        if let Ok(result) = tokio::time::timeout_at(deadline, &mut future).await {
            return result;
        }
        context.control.cancel.cancel();
        // The deadline is the outcome; the calls record their own results.
        let _ = tokio::time::timeout(TOOL_SETTLEMENT, future).await;
        Err(Fault::new("budget.timeout", "Run exceeded its time budget"))
    }
    async fn execute(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        deadline: tokio::time::Instant,
        parked: Option<ParkedToolTurn>,
    ) -> Result<()> {
        let recipe = &context.snapshot.recipe;
        if let Some(ParkedToolTurn {
            snapshot,
            calls,
            waitingCall,
        }) = parked
        {
            let mut frozen = context.clone();
            frozen.snapshot = snapshot;
            self.settled(
                &frozen,
                deadline,
                self.executeBatch(&frozen, journal, &calls, None, Some(&waitingCall)),
            )
            .await?;
            let woke = self.completedTools(journal, &calls).await?;
            let budget = journal.budgetState().await?;
            if budget.turns < budget.maxTurns && budget.remainingTokens() > 0 {
                self.within(context, deadline, journal.consumeInputs(woke))
                    .await?;
            }
        }
        let mut seen = journal.toolCallIds().await?.into_iter().collect();
        let mut continuations = 0;
        for turn in 0..recipe.budget.maxTurns {
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            if let Some(program) = journal.pendingSummaryProgram().await? {
                if !program.automatic {
                    return Err(Fault::new(
                        "compaction.program",
                        "Manual summary cannot resume as a normal turn",
                    ));
                }
                let automaticId = program.automaticId.clone().ok_or_else(|| {
                    Fault::new(
                        "compaction.program",
                        "Automatic summary has no original reservation",
                    )
                })?;
                let original = program.original.context(context.control.clone());
                let checkpoint = self
                    .within(
                        &original,
                        deadline,
                        Box::pin(self.resumeSummaryProgram(&original, journal, program)),
                    )
                    .await?;
                self.commitSummary(
                    &original,
                    journal,
                    &checkpoint,
                    Some(&automaticId),
                    deadline,
                )
                .await?;
            }
            let budget = journal.budgetState().await?;
            let pending = journal.pendingSampling().await?;
            if pending.is_none() && budget.turns >= budget.maxTurns {
                return Err(Fault::new(
                    "budget.turns",
                    "Run exhausted its persisted model turn budget",
                ));
            }
            let mut remaining = pending
                .as_ref()
                .map_or_else(|| budget.remainingTokens(), |pending| pending.tokens);
            if remaining == 0 {
                return Err(Fault::new(
                    "budget.output",
                    "Run exhausted its output token budget",
                ));
            }
            let source = journal.messages().await?;
            let selected = self
                .within(
                    context,
                    deadline,
                    self.model.selectOwned(
                        crate::Inference::ModelRequest {
                            context,
                            messages: &source,
                            tools: &DeferredTools::visible(&context.snapshot, &source),
                            remainingTokens: remaining,
                        },
                        journal,
                        &format!(
                            "turn:{}",
                            budget.turns.saturating_sub(u64::from(pending.is_some()))
                        ),
                    ),
                )
                .await?;
            let context = &selected;
            if pending.is_none() {
                self.maybeCompact(context, journal, &mut remaining, deadline)
                    .await?;
                // Child settlement and summary scopes may have changed the available envelope.
                remaining = journal.budgetState().await?.remainingTokens();
            }
            let woke = match self
                .executeTurn(context, journal, remaining, &mut seen, deadline)
                .await?
            {
                Some(woke) => woke,
                None => {
                    let budget = journal.budgetState().await?;
                    if turn + 1 >= recipe.budget.maxTurns
                        || budget.turns >= budget.maxTurns
                        || budget.remainingTokens() == 0
                        || !self
                            .within(
                                context,
                                deadline,
                                self.continuesAfterStop(context, journal, continuations),
                            )
                            .await?
                    {
                        return Ok(());
                    }
                    continuations += 1;
                    false
                }
            };
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            if turn + 1 < recipe.budget.maxTurns
                && journal.budgetState().await?.remainingTokens() > 0
            {
                self.within(context, deadline, journal.consumeInputs(woke))
                    .await?;
            }
        }
        Err(Fault::new(
            "budget.turns",
            "Run exhausted its model turn budget",
        ))
    }
    async fn executeTurn(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        remaining: u64,
        seen: &mut HashSet<String>,
        deadline: tokio::time::Instant,
    ) -> Result<Option<bool>> {
        let pending = journal.pendingSampling().await?;
        let allowance = match &pending {
            Some(pending) => pending.tokens,
            None => crate::ModelResults::Selectors::generationAllowance(
                &context.snapshot,
                remaining,
                context.snapshot.binding.maxOutputTokens,
            )?,
        };
        let source = journal.messages().await?;
        let mut messages = self
            .within(
                context,
                deadline,
                self.requestMessages(context, journal, &source, allowance, true),
            )
            .await?;
        let budget = journal.budgetState().await?;
        let turns = budget.turns.saturating_sub(u64::from(pending.is_some()));
        crate::LastTurn::announce(context, &mut messages, turns, budget.maxTurns);
        let reservation = if let Some(pending) = pending {
            pending
        } else {
            loop {
                self.within(context, deadline, context.control.safePoint(journal))
                    .await?;
                match journal
                    .reserveSelectedSampling(
                        SamplingKind::Main,
                        allowance,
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
            }
        };
        let output = self
            .within(
                context,
                deadline,
                self.model.generateOwned(
                    crate::Inference::ModelRequest {
                        context,
                        messages: &messages,
                        tools: &DeferredTools::visible(&context.snapshot, &source),
                        remainingTokens: reservation.tokens,
                    },
                    journal,
                    &reservation,
                    SamplingKind::Main,
                    journal,
                ),
            )
            .await?;
        let calls = acceptTurn(context, &output, reservation.tokens, 0, seen)?;
        journal.commitSampling(&reservation, &output).await?;
        if calls.is_empty() {
            checkAnswered(context, &output, reservation.tokens)?;
            return Ok(None);
        }
        self.settled(
            context,
            deadline,
            self.executeCalls(context, journal, &calls),
        )
        .await?;
        Ok(Some(self.completedTools(journal, &calls).await?))
    }
    async fn completedTools(&self, journal: &dyn Journal, calls: &[ToolCall]) -> Result<bool> {
        journal.checkpoint("toolsCompleted").await?;
        let mut woke = false;
        for call in calls
            .iter()
            .filter(|call| call.name == crate::Inputs::SLEEP)
        {
            if journal
                .savedCall(call)
                .await?
                .is_some_and(|result| !result.isError)
            {
                woke = true;
                break;
            }
        }
        Ok(woke)
    }
}

/// Confirmation identifies the plan in the exact Session and workspace reviewed.
pub fn workflowConfirmation(
    session: &str,
    workspace: &str,
    fingerprint: Option<&str>,
    plan: &JobToolPreview,
) -> String {
    crate::StableJson::digest(&(session, workspace, fingerprint, &plan.digest))
}
pub fn checkWorkflowConfirmation(expected: &str, current: &str) -> Result<()> {
    if expected == current {
        Ok(())
    } else {
        Err(Fault::new(
            "workflow.confirmationChanged",
            "The reviewed workflow plan or workspace changed",
        ))
    }
}
