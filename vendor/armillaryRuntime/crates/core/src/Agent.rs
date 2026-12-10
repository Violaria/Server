//! Durable node-local model/tool progress. The Host owns persistence and lifetime.
use crate::*;
use std::collections::HashSet;

pub struct AgentState {
    pub messages: Vec<Message>,
    pub turns: u64,
    /// Actual completed usage plus reservations for unconfirmed sampling.
    pub chargedTokens: u64,
}
#[async_trait]
pub trait AgentJournal: Journal {
    /// Reuse an accepted but unpublished result under the current journal fence.
    /// Unknown dispatched work must fail here instead of creating another sample.
    async fn pendingModel(&self) -> Result<Option<SamplingReservation>> {
        Ok(None)
    }

    async fn state(&self) -> Result<AgentState>;
    async fn reserveModel(&self, tokens: u64) -> Result<String>;
    async fn reserveSelectedModel(&self, tokens: u64, _selection: Option<&str>) -> Result<String> {
        self.reserveModel(tokens).await
    }
    async fn commitModel(&self, reservation: &str, output: &ModelOutput) -> Result<()>;
    /// Whether the journal stores automatic compaction checkpoints for its transcript.
    fn compacts(&self) -> bool {
        false
    }
}
impl Runtime {
    pub async fn runNodeTool(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        call: &ToolCall,
    ) -> Result<ToolResult> {
        self.runNodeToolAttempt(context, journal, call)
            .await
            .map(|(result, _)| result)
    }
    /// Returns trusted executor failure evidence alongside the ordinary committed result.
    pub async fn runNodeToolAttempt(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        call: &ToolCall,
    ) -> Result<(ToolResult, Option<Fault>)> {
        let failures = self
            .executeCallsWithFailures(context, journal, std::slice::from_ref(call))
            .await?;
        journal
            .messages()
            .await?
            .iter()
            .flat_map(|message| &message.blocks)
            .filter_map(|block| block.toolResult.as_ref())
            .find(|result| result.callId == call.id)
            .cloned()
            .map(|result| (result, failures.into_iter().next()))
            .ok_or_else(|| {
                Fault::new(
                    "workflow.toolResult",
                    "Committed node tool result is missing",
                )
            })
    }
    /// Continue only this journal's transcript; never transition the parent Session Run.
    pub async fn runAgent(
        &self,
        context: &SessionContext,
        journal: &dyn AgentJournal,
        maxTokensPerTurn: u64,
    ) -> Result<Value> {
        let mut scopedContext = context.clone();
        let mut continuations = 0;
        loop {
            let context = &scopedContext;
            journal.checkpoint("dispatch").await?;
            context.control.safePoint(journal).await?;
            let state = journal.state().await?;
            let mut seen = HashSet::new();
            let mut answered = HashSet::new();
            for message in &state.messages {
                for block in &message.blocks {
                    if let Some(call) = &block.toolCall
                        && (call.id.is_empty() || !seen.insert(call.id.clone()))
                    {
                        return Err(Fault::new(
                            "model.invalidCalls",
                            "Tool IDs must be unique within the Agent node",
                        ));
                    }
                    if let Some(result) = &block.toolResult {
                        answered.insert(result.callId.clone());
                    }
                }
            }
            let pending: Vec<ToolCall> = state
                .messages
                .iter()
                .flat_map(|message| &message.blocks)
                .filter_map(|block| block.toolCall.as_ref())
                .filter(|call| !answered.contains(&call.id))
                .cloned()
                .collect();
            if let Some(turn) = journal.parkedToolTurn().await? {
                if !pending.is_empty() {
                    if pending.iter().any(|call| !turn.calls.contains(call)) {
                        return Err(Fault::new(
                            "tool.callConflict",
                            "Parked tool batch disagrees with the execution transcript",
                        ));
                    }
                    let mut frozen = context.clone();
                    frozen.snapshot = turn.snapshot;
                    self.executeBatch(&frozen, journal, &turn.calls, None, Some(&turn.waitingCall))
                        .await?;
                }
                journal.checkpoint("toolsCompleted").await?;
                continue;
            }
            if !pending.is_empty() {
                self.executeCalls(context, journal, &pending).await?;
                journal.checkpoint("toolsCompleted").await?;
                continue;
            }
            let pendingModel = journal.pendingModel().await?;
            if pendingModel.is_none() {
                journal.consumeInputs(false).await?;
            }
            let state = journal.state().await?;
            if pendingModel.is_none()
                && let Some(last) = state.messages.last()
                && last.role == "assistant"
                && last.blocks.iter().all(|block| block.toolCall.is_none())
            {
                let budget = &context.snapshot.recipe.budget;
                if state.turns < budget.maxTurns
                    && state.chargedTokens < budget.maxOutputTokens
                    && self
                        .continuesAfterStop(context, journal, continuations)
                        .await?
                {
                    continuations += 1;
                    continue;
                }
                let text: String = last
                    .blocks
                    .iter()
                    .filter(|block| block.kind == "text")
                    .filter_map(|block| block.text.as_deref())
                    .collect();
                return Ok(
                    json!({"text":text,"turns":state.turns,"chargedTokens":state.chargedTokens}),
                );
            }
            let budget = &context.snapshot.recipe.budget;
            if pendingModel.is_none() && state.turns >= budget.maxTurns {
                return Err(Fault::new(
                    "budget.turns",
                    "Agent node exhausted its persisted turn budget",
                ));
            }
            let remaining = budget.maxOutputTokens.saturating_sub(state.chargedTokens);
            if pendingModel.is_none() && remaining == 0 {
                return Err(Fault::new(
                    "budget.output",
                    "Agent node exhausted its persisted output budget",
                ));
            }
            let reserved = pendingModel
                .as_ref()
                .map(|pending| pending.tokens)
                // A turn resumed from a pending model call keeps its reservation; a new turn reserves what the budget allows.
                .unwrap_or_else(|| remaining.min(maxTokensPerTurn));
            if SourceContext::enabled(&scopedContext.snapshot)
                && scopedContext.snapshot.sourceMemoryContext.is_none()
            {
                let deadline = match journal.budgetState().await {
                    Ok(budget) => budget.deadline()?,
                    Err(error) if error.code == "budget.unsupported" => {
                        tokio::time::Instant::now()
                            + std::time::Duration::from_secs(
                                scopedContext.snapshot.recipe.budget.timeoutSeconds,
                            )
                    }
                    Err(error) => return Err(error),
                };
                self.prepareSourceMemory(&mut scopedContext, journal, deadline)
                    .await?;
            }
            let turn = state
                .turns
                .saturating_sub(u64::from(pendingModel.is_some()));
            let selected = self
                .model
                .selectOwned(
                    crate::Inference::ModelRequest {
                        context: &scopedContext,
                        messages: &state.messages,
                        tools: &DeferredTools::visible(&scopedContext.snapshot, &state.messages),
                        remainingTokens: reserved,
                    },
                    journal,
                    &format!("turn:{turn}"),
                )
                .await?;
            if pendingModel.is_none()
                && journal.compacts()
                && selected.snapshot.recipe.compaction.is_some()
            {
                let deadline = match journal.budgetState().await {
                    Ok(budget) => budget.deadline()?,
                    Err(error) if error.code == "budget.unsupported" => {
                        tokio::time::Instant::now()
                            + std::time::Duration::from_secs(
                                selected.snapshot.recipe.budget.timeoutSeconds,
                            )
                    }
                    Err(error) => return Err(error),
                };
                let before = crate::Compaction::sourceDigest(&state.messages);
                let mut remaining = remaining;
                self.maybeCompact(&selected, journal, &mut remaining, deadline)
                    .await?;
                // A committed checkpoint changes the transcript the next request reads.
                if crate::Compaction::sourceDigest(&journal.messages().await?) != before {
                    continue;
                }
            }
            let context = &selected;
            let reserved = match &pendingModel {
                Some(pending) => pending.tokens,
                None => ModelResults::Selectors::generationAllowance(
                    &context.snapshot,
                    remaining,
                    maxTokensPerTurn,
                )?,
            };
            let mut messages = self
                .requestMessages(context, journal, &state.messages, reserved, true)
                .await?;
            let allowed = context.snapshot.recipe.budget.maxTurns;
            crate::LastTurn::announce(context, &mut messages, turn, allowed);
            let reservation = match pendingModel {
                Some(pending) => pending.id,
                None => {
                    journal
                        .reserveSelectedModel(
                            reserved,
                            context
                                .gatewaySelection
                                .as_ref()
                                .map(|selection| selection.intent.id.as_str()),
                        )
                        .await?
                }
            };
            let sampling = SamplingReservation {
                id: reservation.clone(),
                tokens: reserved,
            };
            let tools = DeferredTools::visible(&context.snapshot, &state.messages);
            let generation = self.model.generateOwned(
                crate::Inference::ModelRequest {
                    context,
                    messages: &messages,
                    tools: &tools,
                    remainingTokens: reserved,
                },
                journal,
                &sampling,
                SamplingKind::Main,
                journal,
            );
            let output = match journal.budgetState().await {
                Ok(budget) => self.within(context, budget.deadline()?, generation).await?,
                // Workflow Agent lifetime remains owned by its existing Job deadline.
                Err(error) if error.code == "budget.unsupported" => generation.await?,
                Err(error) => return Err(error),
            };
            // Calls summarized by a compaction keep their IDs reserved and count toward the limit.
            seen.extend(journal.toolCallIds().await?);
            let issued = seen.len();
            crate::Engine::acceptTurn(context, &output, reserved, issued, &mut seen)?;
            ArmillaryProtocol::ValidateDocument("Message", &json!(output.message))
                .map_err(|error| Fault::new("model.invalidMessage", error))?;
            if output.message.role != "assistant" {
                return Err(Fault::new(
                    "model.invalidMessage",
                    "Model must return an assistant message",
                ));
            }
            journal.commitModel(&reservation, &output).await?;
            crate::Engine::checkAnswered(context, &output, reserved)?;
        }
    }
}
