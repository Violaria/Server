use crate::*;
use std::collections::HashSet;

/// Tool calls a Run may issue in one turn, and a node in its whole transcript.
const ToolCallLimit: usize = 32;
/// Time the tool calls of an ending execution get to stop and record what they
/// did.
pub const ToolSettlement: std::time::Duration = std::time::Duration::from_secs(5);
/// The call id of a Run's direct workflow submission. A retried Run finds the
/// receipt its ancestor accepted under this id.
pub const WorkflowSubmission: &str = "WorkflowSubmission";

/// Accepts one sampled assistant turn before it is committed: the output obeys
/// the driver contract and its reservation, and each tool call ID is new in
/// `seen`. `issued` counts earlier calls that share this turn's call limit.
pub(crate) fn AcceptTurn(
    Context: &SessionContext,
    Output: &ModelOutput,
    ReservedTokens: u64,
    Issued: usize,
    Seen: &mut HashSet<String>,
) -> Result<Vec<ToolCall>> {
    crate::Native::ValidateOutput(&Context.Inference(), &Output.Message)?;
    if Output.OutputTokens > ReservedTokens {
        return Err(Fault::New(
            "Budget.Output",
            "Model exceeded its reserved output budget",
        ));
    }
    let Calls: Vec<ToolCall> = Output
        .Message
        .Blocks
        .iter()
        .filter_map(|Block| Block.ToolCall.clone())
        .collect();
    if Issued + Calls.len() > ToolCallLimit {
        return Err(Fault::New(
            "Tool.Limit",
            "Model exceeded the tool call limit of this execution",
        ));
    }
    if Calls
        .iter()
        .any(|Call| Call.Id.is_empty() || !Seen.insert(Call.Id.clone()))
    {
        return Err(Fault::New(
            "Model.InvalidCalls",
            "Tool call IDs must be nonempty and unique within the execution",
        ));
    }
    Ok(Calls)
}

/// A turn that spent its whole output allowance and left nothing to show for it.
pub(crate) fn CheckAnswered(
    Context: &SessionContext,
    Output: &ModelOutput,
    ReservedTokens: u64,
) -> Result<()> {
    let Allowance = ReservedTokens.min(Context.Snapshot.Binding.MaxOutputTokens);
    let Silent = Output.Message.Blocks.iter().all(|Block| {
        Block.Kind == "Reasoning"
            || (Block.Kind == "Text" && Block.Text.as_deref().unwrap_or_default().trim().is_empty())
    });
    if Silent && Output.OutputTokens >= Allowance {
        return Err(Fault::New(
            "Model.OutputLimit",
            "The model spent its output allowance without an answer",
        ));
    }
    Ok(())
}

pub struct Runtime {
    pub Model: Arc<dyn LanguageModel>,
    pub Tools: Arc<dyn ToolHost>,
    pub Hooks: Arc<dyn Hooks::HookHost>,
}
impl Runtime {
    pub async fn Run(&self, Context: SessionContext, Journal: Arc<dyn Journal>) -> Result<()> {
        self.RunSelected(Context, Journal, None, None).await
    }
    /// An operator-selected workflow uses the same admitted tool path as a model call.
    pub async fn RunWorkflow(
        &self,
        Context: SessionContext,
        Journal: Arc<dyn Journal>,
        Workflow: &WorkflowRunInput,
    ) -> Result<()> {
        self.RunSelected(Context, Journal, Some(Workflow), None)
            .await
    }
    pub async fn RunCompaction(
        &self,
        Context: SessionContext,
        Journal: Arc<dyn Journal>,
        Request: &CompactionRequest,
    ) -> Result<()> {
        self.RunSelected(Context, Journal, None, Some(Request))
            .await
    }
    async fn RunSelected(
        &self,
        mut Context: SessionContext,
        Journal: Arc<dyn Journal>,
        Workflow: Option<&WorkflowRunInput>,
        Compaction: Option<&CompactionRequest>,
    ) -> Result<()> {
        Journal.Transition(RunState::Running, None).await?;
        let Deadline = match Journal
            .BudgetState()
            .await
            .and_then(|Budget| Budget.Deadline())
        {
            Ok(Deadline) => Deadline.min(
                tokio::time::Instant::now()
                    + std::time::Duration::from_secs(Context.Snapshot.Recipe.Budget.TimeoutSeconds),
            ),
            Err(Error) => {
                Journal.Transition(RunState::Failed, Some(&Error)).await?;
                return Err(Error);
            }
        };
        if let Some(Reuse) = Compaction.and_then(|Request| Request.Reuse.as_ref()) {
            let Result = self
                .ReuseSummary(&Context, Journal.as_ref(), Reuse, Deadline)
                .await;
            return match Result {
                Ok(()) => Ok(()),
                Err(Error) => {
                    let State = if Context.Control.Stopping.load(Ordering::SeqCst) {
                        RunState::Interrupted
                    } else if Error.Code == "Run.Cancelled" {
                        RunState::Cancelled
                    } else {
                        RunState::Failed
                    };
                    Journal.Transition(State, Some(&Error)).await?;
                    Err(Error)
                }
            };
        }
        let Parked = match Journal.ParkedToolTurn().await {
            Ok(Parked) => Parked,
            Err(Error) => {
                Journal.Transition(RunState::Failed, Some(&Error)).await?;
                return Err(Error);
            }
        };
        if let Some(Turn) = &Parked {
            Context
                .Snapshot
                .MemoryContext
                .clone_from(&Turn.Snapshot.MemoryContext);
            Context
                .Snapshot
                .SourceMemoryContext
                .clone_from(&Turn.Snapshot.SourceMemoryContext);
        }
        let Preparation =
            if Parked.is_none() && Workflow.is_none() && Context.Snapshot.Recipe.Memory.is_some() {
                self.PrepareMemory(&mut Context, Journal.as_ref(), Deadline)
                    .await
            } else {
                Ok(())
            };
        let Preparation = match Preparation {
            Ok(())
                if Parked.is_none()
                    && Workflow.is_none()
                    && Compaction.is_none()
                    && SourceContext::Enabled(&Context.Snapshot) =>
            {
                self.PrepareSourceMemory(&mut Context, Journal.as_ref(), Deadline)
                    .await
            }
            Other => Other,
        };
        let Preparation = if Preparation.is_ok() && Compaction.is_some() {
            let Selection = async {
                if let Some(Program) = Journal.PendingSummaryProgram().await? {
                    return Ok(Program.Original.Context(Context.Control.clone()));
                }
                let Messages = Journal.Messages().await?;
                let Remaining = Journal.BudgetState().await?.RemainingTokens();
                self.Model
                    .SelectOwned(
                        crate::Inference::ModelRequest {
                            Context: &Context,
                            Messages: &Messages,
                            Tools: &Context.Snapshot.ToolDefinitions,
                            RemainingTokens: Remaining,
                        },
                        Journal.as_ref(),
                        "compaction",
                    )
                    .await
            };
            match self.Within(&Context, Deadline, Selection).await {
                Ok(Selected) => {
                    Context = Selected;
                    Ok(())
                }
                Err(Error) => Err(Error),
            }
        } else {
            Preparation
        };
        let Result = if let Err(Error) = Preparation {
            Err(Error)
        } else if let Some(Request) = Compaction {
            self.Within(
                &Context,
                Deadline,
                self.PrepareCompaction(&Context, Journal.as_ref(), Request),
            )
            .await
            .map(Some)
        } else if let Some(Workflow) = Workflow {
            self.Within(
                &Context,
                Deadline,
                self.SubmitWorkflow(
                    &Context,
                    Journal.as_ref(),
                    Workflow,
                    Parked.as_ref().map(|Turn| Turn.WaitingCall.as_str()),
                ),
            )
            .await
            .map(|()| None)
        } else {
            self.Execute(&Context, Journal.as_ref(), Deadline, Parked)
                .await
                .map(|()| None)
        };
        // Never race/drop an in-flight database commit against the timeout future.
        // The Store serializes persistent cancellation and commit under its write lock.
        let Result = match Result {
            Ok(Some(Checkpoint)) => match self
                .CommitSummary(&Context, Journal.as_ref(), &Checkpoint, None, Deadline)
                .await
            {
                Ok(()) => return Ok(()),
                Err(Error) => Err(Error),
            },
            Ok(None) => Ok(()),
            Err(Error) => Err(Error),
        };
        let State = match &Result {
            Ok(()) => RunState::Completed,
            Err(_) if Context.Control.Stopping.load(Ordering::SeqCst) => RunState::Interrupted,
            Err(Error) if Error.Code == "Run.Cancelled" => RunState::Cancelled,
            Err(_) => RunState::Failed,
        };
        Journal.Transition(State, Result.as_ref().err()).await?;
        Result
    }
    async fn ReuseSummary(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Request: &CompactionReuse,
        Deadline: tokio::time::Instant,
    ) -> Result<()> {
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            match Journal.ReuseCompaction(Request).await {
                Err(Error) if Error.Code == "Compaction.Paused" => continue,
                Result => return Result,
            }
        }
    }
    async fn PrepareMemory(
        &self,
        Context: &mut SessionContext,
        Journal: &dyn Journal,
        Deadline: tokio::time::Instant,
    ) -> Result<()> {
        self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
            .await?;
        let Loaded = self
            .Within(Context, Deadline, self.Tools.LoadMemory(Context))
            .await?
            .ok_or_else(|| Fault::New("Memory.Unsupported", "Host has no memory provider"))?;
        Memory::ValidateContext(
            &Loaded,
            &Context.Snapshot,
            &Context.SessionId,
            &Context.RunId,
        )?;
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            match Journal.FreezeMemory(&Loaded).await {
                Err(Error) if Error.Code == "Memory.Paused" => continue,
                Result => {
                    let Frozen = Result?;
                    Memory::ValidateContext(
                        &Frozen,
                        &Context.Snapshot,
                        &Context.SessionId,
                        &Context.RunId,
                    )?;
                    Context.Snapshot.MemoryContext = Some(Frozen);
                    return Ok(());
                }
            }
        }
    }
    async fn SubmitWorkflow(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Workflow: &WorkflowRunInput,
        ParkedCall: Option<&str>,
    ) -> Result<()> {
        Context.Control.SafePoint(Journal).await?;
        let Call = self
            .Tools
            .WorkflowSubmission(WorkflowSubmission, Workflow)?;
        self.ExecuteWorkflowCall(Context, Journal, &Call, Workflow, ParkedCall)
            .await?;
        let Result = Journal.SavedCall(&Call).await?.ok_or_else(|| {
            Fault::New(
                "Workflow.Submission",
                "Workflow submission has no durable result",
            )
        })?;
        if Result.IsError {
            return Err(Fault::New(
                "Workflow.SubmissionRejected",
                "Workflow submission failed or was denied",
            ));
        }
        Journal.Checkpoint("WorkflowSubmitted").await
    }
    pub(crate) async fn CommitSummary(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Checkpoint: &ContextCompaction,
        Attempt: Option<&str>,
        Deadline: tokio::time::Instant,
    ) -> Result<()> {
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            let Result = if let Some(Id) = Attempt {
                Journal.CommitAutomaticCompaction(Id, Checkpoint).await
            } else {
                Journal.CommitCompaction(Checkpoint).await
            };
            match Result {
                Err(Error) if Error.Code == "Compaction.Paused" => continue,
                Result => return Result,
            }
        }
    }
    pub(crate) async fn Within<T>(
        &self,
        Context: &SessionContext,
        Deadline: tokio::time::Instant,
        Future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(Deadline) => {
                Context.Control.Cancel.cancel();
                Err(Fault::New("Budget.Timeout", "Run exceeded its time budget"))
            },
            Result = Future => Result,
        }
    }
    /// `within` for tool calls: at the deadline the execution is cancelled and
    /// its calls get time to stop and record what they did, so that an effect is
    /// left unknown only when its tool cannot say.
    async fn Settled<T>(
        &self,
        Context: &SessionContext,
        Deadline: tokio::time::Instant,
        Future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::pin!(Future);
        if let Ok(Result) = tokio::time::timeout_at(Deadline, &mut Future).await {
            return Result;
        }
        Context.Control.Cancel.cancel();
        // The deadline is the outcome; the calls record their own results.
        let _ = tokio::time::timeout(ToolSettlement, Future).await;
        Err(Fault::New("Budget.Timeout", "Run exceeded its time budget"))
    }
    async fn Execute(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Deadline: tokio::time::Instant,
        Parked: Option<ParkedToolTurn>,
    ) -> Result<()> {
        let Recipe = &Context.Snapshot.Recipe;
        if let Some(ParkedToolTurn {
            Snapshot,
            Calls,
            WaitingCall,
        }) = Parked
        {
            let mut Frozen = Context.clone();
            Frozen.Snapshot = Snapshot;
            self.Settled(
                &Frozen,
                Deadline,
                self.ExecuteBatch(&Frozen, Journal, &Calls, None, Some(&WaitingCall)),
            )
            .await?;
            let Woke = self.CompletedTools(Journal, &Calls).await?;
            let Budget = Journal.BudgetState().await?;
            if Budget.Turns < Budget.MaxTurns && Budget.RemainingTokens() > 0 {
                self.Within(Context, Deadline, Journal.ConsumeInputs(Woke))
                    .await?;
            }
        }
        let mut Seen = Journal.ToolCallIds().await?.into_iter().collect();
        let mut Continuations = 0;
        for Turn in 0..Recipe.Budget.MaxTurns {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            if let Some(Program) = Journal.PendingSummaryProgram().await? {
                if !Program.Automatic {
                    return Err(Fault::New(
                        "Compaction.Program",
                        "Manual summary cannot resume as a normal turn",
                    ));
                }
                let AutomaticId = Program.AutomaticId.clone().ok_or_else(|| {
                    Fault::New(
                        "Compaction.Program",
                        "Automatic summary has no original reservation",
                    )
                })?;
                let Original = Program.Original.Context(Context.Control.clone());
                let Checkpoint = self
                    .Within(
                        &Original,
                        Deadline,
                        Box::pin(self.ResumeSummaryProgram(&Original, Journal, Program)),
                    )
                    .await?;
                self.CommitSummary(
                    &Original,
                    Journal,
                    &Checkpoint,
                    Some(&AutomaticId),
                    Deadline,
                )
                .await?;
            }
            let Budget = Journal.BudgetState().await?;
            let Pending = Journal.PendingSampling().await?;
            if Pending.is_none() && Budget.Turns >= Budget.MaxTurns {
                return Err(Fault::New(
                    "Budget.Turns",
                    "Run exhausted its persisted model turn budget",
                ));
            }
            let mut Remaining = Pending
                .as_ref()
                .map_or_else(|| Budget.RemainingTokens(), |Pending| Pending.Tokens);
            if Remaining == 0 {
                return Err(Fault::New(
                    "Budget.Output",
                    "Run exhausted its output token budget",
                ));
            }
            let Source = Journal.Messages().await?;
            let Selected = self
                .Within(
                    Context,
                    Deadline,
                    self.Model.SelectOwned(
                        crate::Inference::ModelRequest {
                            Context,
                            Messages: &Source,
                            Tools: &DeferredTools::Visible(&Context.Snapshot, &Source),
                            RemainingTokens: Remaining,
                        },
                        Journal,
                        &format!(
                            "turn:{}",
                            Budget.Turns.saturating_sub(u64::from(Pending.is_some()))
                        ),
                    ),
                )
                .await?;
            let Context = &Selected;
            if Pending.is_none() {
                self.MaybeCompact(Context, Journal, &mut Remaining, Deadline)
                    .await?;
                // Child settlement and summary scopes may have changed the available envelope.
                Remaining = Journal.BudgetState().await?.RemainingTokens();
            }
            let Woke = match self
                .ExecuteTurn(Context, Journal, Remaining, &mut Seen, Deadline)
                .await?
            {
                Some(Woke) => Woke,
                None => {
                    let Budget = Journal.BudgetState().await?;
                    if Turn + 1 >= Recipe.Budget.MaxTurns
                        || Budget.Turns >= Budget.MaxTurns
                        || Budget.RemainingTokens() == 0
                        || !self
                            .Within(
                                Context,
                                Deadline,
                                self.ContinuesAfterStop(Context, Journal, Continuations),
                            )
                            .await?
                    {
                        return Ok(());
                    }
                    Continuations += 1;
                    false
                }
            };
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            if Turn + 1 < Recipe.Budget.MaxTurns
                && Journal.BudgetState().await?.RemainingTokens() > 0
            {
                self.Within(Context, Deadline, Journal.ConsumeInputs(Woke))
                    .await?;
            }
        }
        Err(Fault::New(
            "Budget.Turns",
            "Run exhausted its model turn budget",
        ))
    }
    async fn ExecuteTurn(
        &self,
        Context: &SessionContext,
        Journal: &dyn Journal,
        Remaining: u64,
        Seen: &mut HashSet<String>,
        Deadline: tokio::time::Instant,
    ) -> Result<Option<bool>> {
        let Pending = Journal.PendingSampling().await?;
        let Allowance = match &Pending {
            Some(Pending) => Pending.Tokens,
            None => crate::ModelResults::Selectors::GenerationAllowance(
                &Context.Snapshot,
                Remaining,
                Context.Snapshot.Binding.MaxOutputTokens,
            )?,
        };
        let Source = Journal.Messages().await?;
        let mut Messages = self
            .Within(
                Context,
                Deadline,
                self.RequestMessages(Context, Journal, &Source, Allowance, true),
            )
            .await?;
        let Budget = Journal.BudgetState().await?;
        let Turns = Budget.Turns.saturating_sub(u64::from(Pending.is_some()));
        crate::LastTurn::Announce(Context, &mut Messages, Turns, Budget.MaxTurns);
        let Reservation = if let Some(Pending) = Pending {
            Pending
        } else {
            loop {
                self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                    .await?;
                match Journal
                    .ReserveSelectedSampling(
                        SamplingKind::Main,
                        Allowance,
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
            }
        };
        let Output = self
            .Within(
                Context,
                Deadline,
                self.Model.GenerateOwned(
                    crate::Inference::ModelRequest {
                        Context,
                        Messages: &Messages,
                        Tools: &DeferredTools::Visible(&Context.Snapshot, &Source),
                        RemainingTokens: Reservation.Tokens,
                    },
                    Journal,
                    &Reservation,
                    SamplingKind::Main,
                    Journal,
                ),
            )
            .await?;
        let Calls = AcceptTurn(Context, &Output, Reservation.Tokens, 0, Seen)?;
        Journal.CommitSampling(&Reservation, &Output).await?;
        if Calls.is_empty() {
            CheckAnswered(Context, &Output, Reservation.Tokens)?;
            return Ok(None);
        }
        self.Settled(
            Context,
            Deadline,
            self.ExecuteCalls(Context, Journal, &Calls),
        )
        .await?;
        Ok(Some(self.CompletedTools(Journal, &Calls).await?))
    }
    async fn CompletedTools(&self, Journal: &dyn Journal, Calls: &[ToolCall]) -> Result<bool> {
        Journal.Checkpoint("ToolsCompleted").await?;
        let mut Woke = false;
        for Call in Calls
            .iter()
            .filter(|Call| Call.Name == crate::Inputs::Sleep)
        {
            if Journal
                .SavedCall(Call)
                .await?
                .is_some_and(|Result| !Result.IsError)
            {
                Woke = true;
                break;
            }
        }
        Ok(Woke)
    }
}

/// Confirmation identifies the plan in the exact Session and workspace reviewed.
pub fn WorkflowConfirmation(
    Session: &str,
    Workspace: &str,
    Fingerprint: Option<&str>,
    Plan: &JobToolPreview,
) -> String {
    crate::StableJson::Digest(&(Session, Workspace, Fingerprint, &Plan.Digest))
}
pub fn CheckWorkflowConfirmation(Expected: &str, Current: &str) -> Result<()> {
    if Expected == Current {
        Ok(())
    } else {
        Err(Fault::New(
            "Workflow.ConfirmationChanged",
            "The reviewed workflow plan or workspace changed",
        ))
    }
}
