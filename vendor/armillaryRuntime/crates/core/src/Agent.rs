//! Durable node-local model/tool progress. The Host owns persistence and lifetime.
use crate::*;
use std::collections::HashSet;

pub struct AgentState {
    pub Messages: Vec<Message>,
    pub Turns: u64,
    /// Actual completed usage plus reservations for unconfirmed sampling.
    pub ChargedTokens: u64,
}
#[async_trait]
pub trait AgentJournal: Journal {
    /// Reuse an accepted but unpublished result under the current journal fence.
    /// Unknown dispatched work must fail here instead of creating another sample.
    async fn PendingModel(&self) -> Result<Option<SamplingReservation>> {
        Ok(None)
    }

    async fn State(&self) -> Result<AgentState>;
    async fn ReserveModel(&self, Tokens: u64) -> Result<String>;
    async fn ReserveSelectedModel(&self, Tokens: u64, _Selection: Option<&str>) -> Result<String> {
        self.ReserveModel(Tokens).await
    }
    async fn CommitModel(&self, Reservation: &str, Output: &ModelOutput) -> Result<()>;
    /// Whether the journal stores automatic compaction checkpoints for its transcript.
    fn Compacts(&self) -> bool {
        false
    }
}
impl Runtime {
    pub async fn RunNodeTool(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Call: &ToolCall,
    ) -> Result<ToolResult> {
        self.RunNodeToolAttempt(Context, Journal, Call)
            .await
            .map(|(Result, _)| Result)
    }
    /// Returns trusted executor failure evidence alongside the ordinary committed result.
    pub async fn RunNodeToolAttempt(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Call: &ToolCall,
    ) -> Result<(ToolResult, Option<Fault>)> {
        let Failures = self
            .ExecuteCallsWithFailures(Context, Journal, std::slice::from_ref(Call))
            .await?;
        Journal
            .Messages()
            .await?
            .iter()
            .flat_map(|Message| &Message.Blocks)
            .filter_map(|Block| Block.ToolResult.as_ref())
            .find(|Result| Result.CallId == Call.Id)
            .cloned()
            .map(|Result| (Result, Failures.into_iter().next()))
            .ok_or_else(|| {
                Fault::New(
                    "Workflow.ToolResult",
                    "Committed node tool result is missing",
                )
            })
    }
    /// Continue only this journal's transcript; never transition the parent Session Run.
    pub async fn RunAgent(
        &self,
        Context: &SessionContext,
        Journal: &dyn AgentJournal,
        MaxTokensPerTurn: u64,
    ) -> Result<Value> {
        let mut ScopedContext = Context.clone();
        let mut Continuations = 0;
        loop {
            let Context = &ScopedContext;
            Journal.Checkpoint("Dispatch").await?;
            Context.Control.SafePoint(Journal).await?;
            let State = Journal.State().await?;
            let mut Seen = HashSet::new();
            let mut Answered = HashSet::new();
            for Message in &State.Messages {
                for Block in &Message.Blocks {
                    if let Some(Call) = &Block.ToolCall
                        && (Call.Id.is_empty() || !Seen.insert(Call.Id.clone()))
                    {
                        return Err(Fault::New(
                            "Model.InvalidCalls",
                            "Tool IDs must be unique within the Agent node",
                        ));
                    }
                    if let Some(Result) = &Block.ToolResult {
                        Answered.insert(Result.CallId.clone());
                    }
                }
            }
            let Pending: Vec<ToolCall> = State
                .Messages
                .iter()
                .flat_map(|Message| &Message.Blocks)
                .filter_map(|Block| Block.ToolCall.as_ref())
                .filter(|Call| !Answered.contains(&Call.Id))
                .cloned()
                .collect();
            if let Some(Turn) = Journal.ParkedToolTurn().await? {
                if !Pending.is_empty() {
                    if Pending.iter().any(|Call| !Turn.Calls.contains(Call)) {
                        return Err(Fault::New(
                            "Tool.CallConflict",
                            "Parked tool batch disagrees with the execution transcript",
                        ));
                    }
                    let mut Frozen = Context.clone();
                    Frozen.Snapshot = Turn.Snapshot;
                    self.ExecuteBatch(&Frozen, Journal, &Turn.Calls, None, Some(&Turn.WaitingCall))
                        .await?;
                }
                Journal.Checkpoint("ToolsCompleted").await?;
                continue;
            }
            if !Pending.is_empty() {
                self.ExecuteCalls(Context, Journal, &Pending).await?;
                Journal.Checkpoint("ToolsCompleted").await?;
                continue;
            }
            let PendingModel = Journal.PendingModel().await?;
            if PendingModel.is_none() {
                Journal.ConsumeInputs(false).await?;
            }
            let State = Journal.State().await?;
            if PendingModel.is_none()
                && let Some(Last) = State.Messages.last()
                && Last.Role == "Assistant"
                && Last.Blocks.iter().all(|Block| Block.ToolCall.is_none())
            {
                let Budget = &Context.Snapshot.Recipe.Budget;
                if State.Turns < Budget.MaxTurns
                    && State.ChargedTokens < Budget.MaxOutputTokens
                    && self
                        .ContinuesAfterStop(Context, Journal, Continuations)
                        .await?
                {
                    Continuations += 1;
                    continue;
                }
                let Text: String = Last
                    .Blocks
                    .iter()
                    .filter(|Block| Block.Kind == "Text")
                    .filter_map(|Block| Block.Text.as_deref())
                    .collect();
                return Ok(
                    json!({"Text":Text,"Turns":State.Turns,"ChargedTokens":State.ChargedTokens}),
                );
            }
            let Budget = &Context.Snapshot.Recipe.Budget;
            if PendingModel.is_none() && State.Turns >= Budget.MaxTurns {
                return Err(Fault::New(
                    "Budget.Turns",
                    "Agent node exhausted its persisted turn budget",
                ));
            }
            let Remaining = Budget.MaxOutputTokens.saturating_sub(State.ChargedTokens);
            if PendingModel.is_none() && Remaining == 0 {
                return Err(Fault::New(
                    "Budget.Output",
                    "Agent node exhausted its persisted output budget",
                ));
            }
            let Reserved = PendingModel
                .as_ref()
                .map(|Pending| Pending.Tokens)
                // A turn resumed from a pending model call keeps its reservation; a new turn reserves what the budget allows.
                .unwrap_or_else(|| Remaining.min(MaxTokensPerTurn));
            if SourceContext::Enabled(&ScopedContext.Snapshot)
                && ScopedContext.Snapshot.SourceMemoryContext.is_none()
            {
                let Deadline = match Journal.BudgetState().await {
                    Ok(Budget) => Budget.Deadline()?,
                    Err(Error) if Error.Code == "Budget.Unsupported" => {
                        tokio::time::Instant::now()
                            + std::time::Duration::from_secs(
                                ScopedContext.Snapshot.Recipe.Budget.TimeoutSeconds,
                            )
                    }
                    Err(Error) => return Err(Error),
                };
                self.PrepareSourceMemory(&mut ScopedContext, Journal, Deadline)
                    .await?;
            }
            let Turn = State
                .Turns
                .saturating_sub(u64::from(PendingModel.is_some()));
            let Selected = self
                .Model
                .SelectOwned(
                    crate::Inference::ModelRequest {
                        Context: &ScopedContext,
                        Messages: &State.Messages,
                        Tools: &DeferredTools::Visible(&ScopedContext.Snapshot, &State.Messages),
                        RemainingTokens: Reserved,
                    },
                    Journal,
                    &format!("turn:{Turn}"),
                )
                .await?;
            if PendingModel.is_none()
                && Journal.Compacts()
                && Selected.Snapshot.Recipe.Compaction.is_some()
            {
                let Deadline = match Journal.BudgetState().await {
                    Ok(Budget) => Budget.Deadline()?,
                    Err(Error) if Error.Code == "Budget.Unsupported" => {
                        tokio::time::Instant::now()
                            + std::time::Duration::from_secs(
                                Selected.Snapshot.Recipe.Budget.TimeoutSeconds,
                            )
                    }
                    Err(Error) => return Err(Error),
                };
                let Before = crate::Compaction::SourceDigest(&State.Messages);
                let mut Remaining = Remaining;
                self.MaybeCompact(&Selected, Journal, &mut Remaining, Deadline)
                    .await?;
                // A committed checkpoint changes the transcript the next request reads.
                if crate::Compaction::SourceDigest(&Journal.Messages().await?) != Before {
                    continue;
                }
            }
            let Context = &Selected;
            let Reserved = match &PendingModel {
                Some(Pending) => Pending.Tokens,
                None => ModelResults::Selectors::GenerationAllowance(
                    &Context.Snapshot,
                    Remaining,
                    MaxTokensPerTurn,
                )?,
            };
            let mut Messages = self
                .RequestMessages(Context, Journal, &State.Messages, Reserved, true)
                .await?;
            let Allowed = Context.Snapshot.Recipe.Budget.MaxTurns;
            crate::LastTurn::Announce(Context, &mut Messages, Turn, Allowed);
            let Reservation = match PendingModel {
                Some(Pending) => Pending.Id,
                None => {
                    Journal
                        .ReserveSelectedModel(
                            Reserved,
                            Context
                                .GatewaySelection
                                .as_ref()
                                .map(|Selection| Selection.Intent.Id.as_str()),
                        )
                        .await?
                }
            };
            let Sampling = SamplingReservation {
                Id: Reservation.clone(),
                Tokens: Reserved,
            };
            let Tools = DeferredTools::Visible(&Context.Snapshot, &State.Messages);
            let Generation = self.Model.GenerateOwned(
                crate::Inference::ModelRequest {
                    Context,
                    Messages: &Messages,
                    Tools: &Tools,
                    RemainingTokens: Reserved,
                },
                Journal,
                &Sampling,
                SamplingKind::Main,
                Journal,
            );
            let Output = match Journal.BudgetState().await {
                Ok(Budget) => self.Within(Context, Budget.Deadline()?, Generation).await?,
                // Workflow Agent lifetime remains owned by its existing Job deadline.
                Err(Error) if Error.Code == "Budget.Unsupported" => Generation.await?,
                Err(Error) => return Err(Error),
            };
            // Calls summarized by a compaction keep their IDs reserved and count toward the limit.
            Seen.extend(Journal.ToolCallIds().await?);
            let Issued = Seen.len();
            crate::Engine::AcceptTurn(Context, &Output, Reserved, Issued, &mut Seen)?;
            ArmillaryProtocol::ValidateDocument("Message", &json!(Output.Message))
                .map_err(|Error| Fault::New("Model.InvalidMessage", Error))?;
            if Output.Message.Role != "Assistant" {
                return Err(Fault::New(
                    "Model.InvalidMessage",
                    "Model must return an assistant message",
                ));
            }
            Journal.CommitModel(&Reservation, &Output).await?;
            crate::Engine::CheckAnswered(Context, &Output, Reserved)?;
        }
    }
}
