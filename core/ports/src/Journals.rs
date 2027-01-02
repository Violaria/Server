//! Persistence ports for a single execution. Upcasts keep the same journal and transaction owner.
use crate::*;

#[async_trait]
pub trait CheckpointJournal: EventSink {
    async fn Checkpoint(&self, Label: &str) -> Result<()>;
}

/// Model dispatch may check its reservation, but cannot publish tool effects.
///
/// ```compile_fail,E0599
/// use ArmillaryServerPorts::{InferenceJournal, ToolJournal};
/// async fn Settle(Port: &dyn InferenceJournal, Result: &ArmillaryProtocol::ToolResult) {
///     Port.RecordCallResult(Result).await.unwrap();
/// }
/// ```
#[async_trait]
pub trait InferenceJournal: CheckpointJournal {
    fn InferenceAuthority(&self) -> Result<Gateway::Ledger::DispatchAuthority>;
    async fn InferenceReservation(
        &self,
        Reservation: &SamplingReservation,
    ) -> Result<Gateway::Ledger::ExecutionReservation>;
    /// Read the separately reserved selector sample under this journal's authority.
    async fn SelectorSampling(
        &self,
        Parent: &SamplingReservation,
    ) -> Result<ModelResults::Selectors::SelectorSampling>;
}

#[async_trait]
pub trait TranscriptJournal: CheckpointJournal {
    async fn Messages(&self) -> Result<Vec<Message>>;
    async fn AppendMessage(&self, Message: &Message) -> Result<()>;
    /// Consume this journal's own inputs only, after all tool results. The store
    /// must atomically commit delivery receipts with the conversation projection.
    async fn ConsumeInputs(&self, _Woke: bool) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
pub trait ContextJournal: TranscriptJournal + InferenceJournal {
    /// Where the current Run begins in `Messages()`.
    async fn RunStart(&self) -> Result<RunStart> {
        Ok(RunStart::Conversation)
    }
    async fn SourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        Ok(None)
    }
    /// The earlier Runs of the Session whose frames later requests keep.
    async fn EarlierRuns(&self) -> Result<Vec<EarlierRun>> {
        Ok(vec![])
    }
    async fn FreezeSourceMemory(
        &self,
        Context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext>;
}

#[async_trait]
pub trait SamplingJournal: TranscriptJournal + InferenceJournal {
    async fn BudgetState(&self) -> Result<BudgetState>;
    async fn ReserveSampling(&self, Kind: SamplingKind, Tokens: u64)
    -> Result<SamplingReservation>;
    async fn ReserveSelectedSampling(
        &self,
        Kind: SamplingKind,
        Tokens: u64,
        Selection: Option<&str>,
    ) -> Result<SamplingReservation>;
    /// Confirm cost and (for main inference) publish its message in one transaction.
    async fn CommitSampling(
        &self,
        Reservation: &SamplingReservation,
        Output: &ModelOutput,
    ) -> Result<()>;
}

#[async_trait]
pub trait ApprovalJournal: Send + Sync {
    /// Whether the Session plans, so that tools with an effect are refused.
    async fn Planning(&self) -> Result<bool> {
        Ok(false)
    }
    /// Only a request eligible for automatic judgment supplies a sampling port.
    async fn JudgmentSampling(
        &self,
        _Call: &ToolCall,
        _Preview: Option<&ToolPreview>,
        _Hook: Option<&HookNotice>,
    ) -> Result<Option<&dyn SamplingJournal>> {
        Ok(None)
    }
    /// The committed tool turn that reached a durable approval before shutdown.
    async fn ParkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        Ok(None)
    }
    /// Waits for the decision on `call`.
    async fn ApprovalForTurn(
        &self,
        Context: &SessionContext,
        _Calls: &[ToolCall],
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Notes: ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.Approval(
            Call,
            Preview,
            Attributes,
            Notes.Hook,
            &Context.Control.Cancel,
        )
        .await
    }
    async fn Approval(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Hook: Option<&HookNotice>,
        Cancel: &CancellationToken,
    ) -> Result<bool>;
}

#[async_trait]
pub trait ToolJournal: TranscriptJournal + ApprovalJournal {
    async fn ToolCallIds(&self) -> Result<Vec<String>> {
        Ok(vec![])
    }
    /// A confirmed result must be reused before preparing or approving an effect again.
    fn RequiresEffectReconciliation(&self, Effect: &SideEffect) -> bool;
    async fn SavedCall(&self, Call: &ToolCall) -> Result<Option<ToolResult>>;
    /// Intent must be durable before returning None and dispatching the call.
    /// `attributes` are those of the call's pinned definition: the journal
    /// keeps what it needs of them with the call record, because a result can
    /// also be committed later by reconciliation or by the tool's own ledger.
    async fn BeginCall(
        &self,
        Call: &ToolCall,
        Effect: &SideEffect,
        Attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>>;
    async fn BeginPreparedCall(
        &self,
        Call: &ToolCall,
        Effect: &SideEffect,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>>;
    /// Save the completed effect before waiting for sibling calls.
    async fn RecordCallResult(&self, Result: &ToolResult) -> Result<()>;
    /// Persist a known rejection without claiming that the executor was dispatched.
    async fn RecordRejection(
        &self,
        Call: &ToolCall,
        Result: &ToolResult,
        Attributes: &ToolAttributes,
    ) -> Result<()>;
    /// Append the already saved result to the model transcript in call order.
    async fn FinishCall(&self, Result: &ToolResult) -> Result<()>;
}

#[async_trait]
pub trait CompactionJournal: ContextJournal + SamplingJournal {
    fn SummaryPrograms(&self) -> Option<&dyn SummaryProgramJournal>;
    async fn BeginAutomaticCompaction(&self, Attempt: &AutomaticCompactionAttempt) -> Result<bool>;
    async fn FailAutomaticCompaction(&self, Id: &str, Error: &Fault) -> Result<()>;
    async fn CommitAutomaticCompaction(
        &self,
        Id: &str,
        Checkpoint: &ContextCompaction,
    ) -> Result<()>;
}

#[async_trait]
pub trait SummaryProgramJournal: CompactionJournal {
    /// An already accepted candidate turn must reuse its original reservation.
    async fn PendingSummaryProgram(&self) -> Result<Option<SummaryProgram>>;
    async fn BeginSummaryProgram(&self, Program: &SummaryProgram) -> Result<SummaryProgram>;
    async fn StageSummaryStep(
        &self,
        Program: &SummaryProgram,
        Step: &SummaryStep,
    ) -> Result<SummaryProgram>;
    async fn CommitSummaryStep(
        &self,
        Program: &SummaryProgram,
        Output: &ModelOutput,
    ) -> Result<SummaryProgram>;
}

#[async_trait]
pub trait RunJournal: SummaryProgramJournal + ToolJournal {
    async fn PendingSampling(&self) -> Result<Option<SamplingReservation>>;
    /// Publish a step an external client decided and count it as one turn.
    async fn RecordStep(&self, Call: &ToolCall) -> Result<()>;
    /// Atomically publish the projection and complete this Run. No final transition follows.
    async fn CommitCompaction(&self, Checkpoint: &ContextCompaction) -> Result<()>;
    async fn ReuseCompaction(&self, Request: &CompactionReuse) -> Result<()>;
    async fn Transition(&self, State: RunState, Error: Option<&Fault>) -> Result<()>;
}
