//! Private execution journal; no main Run or workflow identity is fabricated.
use super::*;
use crate::ActivityLog::ActivityScope;
use crate::Budgets;
use ArmillaryServerPorts::{
    AgentJournal, AgentState, BudgetState, ModelOutput, SamplingKind, SamplingReservation,
};

/// How often a waiting execution rechecks conditions that no change of its
/// Session record announces: its deadline, stop intent, epoch and owner.
pub(super) const GuardRecheck: Duration = Duration::from_secs(1);

pub struct SessionAgentJournal {
    pub(super) Store: Store,
    pub(super) Session: String,
    pub(super) Agent: String,
    pub(super) Execution: String,
    pub(super) Epoch: u64,
    pub(super) Snapshot: SessionSnapshot,
    pub(super) Cancel: CancellationToken,
}
impl Store {
    /// Only the parent Run executor may transition its Run.
    ///
    /// ```compile_fail,E0599
    /// use ArmillaryServerPorts::RunJournal;
    /// async fn Parent(Store: &ArmillaryStore::Store) {
    ///     let Agent = Store.AgentJournal("s", "a", "e", tokio_util::sync::CancellationToken::new()).await.unwrap();
    ///     Agent.Transition(ArmillaryProtocol::RunState::Completed, None).await.unwrap();
    /// }
    /// ```
    pub async fn AgentJournal(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Cancel: CancellationToken,
    ) -> Result<Arc<SessionAgentJournal>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let (_, mut Snapshot) = AgentTransaction(&mut Transaction, Session, Agent).await?;
        let View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        Snapshot.Recipe.Budget = Budget {
            MaxTurns: View.Budget.MaxTurns,
            MaxOutputTokens: View.Budget.MaxOutputTokens,
            TimeoutSeconds: View.Budget.TimeoutSeconds,
        };
        ArmillaryServerPorts::MemoryAccessRules::Agent(&mut Snapshot, Agent, Execution);
        let Epoch: i64 = sqlx::query_scalar("SELECT Epoch FROM AgentExecutions WHERE Id=?")
            .bind(Execution)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        let Journal = Arc::new(SessionAgentJournal {
            Store: self.clone(),
            Session: Session.into(),
            Agent: Agent.into(),
            Execution: Execution.into(),
            Epoch: Epoch as u64,
            Snapshot,
            Cancel,
        });
        Ok(Journal)
    }
}
impl SessionAgentJournal {
    pub fn GatewayAuthority(&self) -> ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
        ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Agent(GatewayAgentOwner {
                Kind: "Agent".into(),
                SessionId: self.Session.clone(),
                AgentId: self.Agent.clone(),
                ExecutionId: self.Execution.clone(),
            }),
            Fence: Some(GatewayExecutionFence {
                Kind: "Agent".into(),
                Epoch: self.Epoch,
            }),
        }
    }

    pub(super) fn Scope(&self) -> ActivityScope<'_> {
        ActivityScope::Agent {
            Agent: &self.Agent,
            Execution: &self.Execution,
        }
    }
    /// Results may arrive after cancellation, but never after ownership has moved to a new epoch.
    pub(super) async fn Fence(&self, Transaction: &mut Transaction<'_, Sqlite>) -> Result<()> {
        let Matches: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=? AND Epoch=?)")
            .bind(&self.Execution).bind(&self.Agent).bind(&self.Session).bind(self.Epoch as i64).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Matches {
            return Err(Fault::New(
                "Agent.StaleExecution",
                "Journal ownership changed during recovery",
            ));
        }
        Ok(())
    }
    pub(super) async fn Guard(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
    ) -> Result<AgentExecution> {
        self.Fence(Transaction).await?;
        if self.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let State: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(&self.Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let View =
            ExecutionTransaction(Transaction, &self.Session, &self.Agent, &self.Execution).await?;
        let Stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(&self.Execution)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Stopped {
            return Err(Fault::Cancelled());
        }
        Controls::OriginLive(Transaction, &self.Session, &View.Origin).await?;
        if !matches!(State.as_str(), "Active" | "Paused" | "Pausing")
            || View.State != AgentExecutionState::Running
        {
            return Err(Fault::New("Agent.State", "Agent execution cannot dispatch"));
        }
        if DateTime::parse_from_rfc3339(&View.DeadlineAt).map_err(Database)? <= Instant() {
            return Err(Fault::New("Agent.Budget", "Execution deadline expired"));
        }
        if matches!(State.as_str(), "Paused" | "Pausing") {
            return Err(Fault::New("Agent.Paused", "Session is paused"));
        }
        Ok(View)
    }
    pub(super) async fn Ready(&self) -> Result<()> {
        let mut Session = self
            .Store
            .Subscribe(Topic::Session(self.Session.clone()))
            .await?;
        loop {
            let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
            let Result = self.Guard(&mut Transaction).await;
            drop(Transaction);
            match Result {
                Ok(_) => return Ok(()),
                Err(Error) if Error.Code == "Agent.Paused" => {}
                Err(Error) => return Err(Error),
            }
            // A paused Session resumes through its own record. The execution
            // deadline, stop intent and owner are compared with the clock or
            // other records, so they are also checked on a timer.
            tokio::select! { _=self.Cancel.cancelled()=>return Err(Fault::Cancelled()), _=Session.Changed()=>{}, _=tokio::time::sleep(GuardRecheck)=>{} }
        }
    }
    pub(super) async fn ActivityNotice(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Kind: &str,
        Id: &str,
    ) -> Result<()> {
        let Row = self
            .Scope()
            .Row(Transaction, Kind, Id)
            .await?
            .ok_or_else(NotFound)?;
        Notice(Transaction, &self.Session, "Activity", json!({"AgentId":self.Agent,"ExecutionId":self.Execution,"Sequence":Row.get::<i64,_>("Sequence").to_string()})).await
    }
    async fn Message(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Message: &Message,
    ) -> Result<()> {
        AppendMessage(
            Transaction,
            &self.Agent,
            &self.Execution,
            Message,
            Agents::Policy(&self.Snapshot)?.MaxTranscriptBytes,
        )
        .await
    }
    async fn Result(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Result: &ToolResult,
    ) -> Result<()> {
        self.Fence(Transaction).await?;
        if self.Scope().SaveResult(Transaction, Result).await? {
            self.ActivityNotice(Transaction, "Tool", &Result.CallId)
                .await?;
        }
        Ok(())
    }
}
#[async_trait]
impl EventSink for SessionAgentJournal {
    fn ExecutionAuthority(
        &self,
    ) -> Option<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        self.InferenceAuthority().ok()
    }
    async fn Emit(&self, _Kind: &str, _Payload: Value) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl CheckpointJournal for SessionAgentJournal {
    async fn Checkpoint(&self, Label: &str) -> Result<()> {
        if Label == "ToolsCompleted" {
            let mut Tx = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            self.Fence(&mut Tx).await?;
            sqlx::query("DELETE FROM AgentApprovalTurns WHERE ExecutionId=?")
                .bind(&self.Execution)
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
            Tx.Commit().await.map_err(Database)?;
        }
        self.Ready().await
    }
}

#[async_trait]
impl InferenceJournal for SessionAgentJournal {
    fn InferenceAuthority(
        &self,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        Ok(self.GatewayAuthority())
    }
    async fn InferenceReservation(
        &self,
        Reservation: &SamplingReservation,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation> {
        Ok(
            ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation::Account(
                GatewayExecutionBudgetRef {
                    AccountId: format!("agent:{}", self.Execution),
                    ReservationId: Reservation.Id.clone(),
                    ReservedOutputTokens: Reservation.Tokens,
                },
            ),
        )
    }
    async fn SelectorSampling(
        &self,
        Parent: &SamplingReservation,
    ) -> Result<ArmillaryServerPorts::ModelResults::Selectors::SelectorSampling> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        crate::ModelSelectors::Sampling::Load(
            &mut Transaction,
            &self.GatewayAuthority().Owner,
            Parent,
        )
        .await
    }
}

#[async_trait]
impl TranscriptJournal for SessionAgentJournal {
    async fn Messages(&self) -> Result<Vec<Message>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Messages = super::Projection(&mut Transaction, &self.Agent).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Messages)
    }
    async fn AppendMessage(&self, Message: &Message) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        self.Message(&mut Transaction, Message).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn ConsumeInputs(&self, _Woke: bool) -> Result<()> {
        loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            match self.Guard(&mut Transaction).await {
                Err(Error) if Error.Code == "Agent.Paused" => continue,
                Other => {
                    Other?;
                }
            }
            let Count = Inbox::ConsumeTransaction(
                &mut Transaction,
                &self.Session,
                &self.Agent,
                &self.Execution,
                Agents::Policy(&self.Snapshot)?.MaxTranscriptBytes,
            )
            .await?;
            Transaction.Commit().await.map_err(Database)?;
            if Count < 16 {
                return Ok(());
            }
        }
    }
}

#[async_trait]
impl ContextJournal for SessionAgentJournal {
    async fn SourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        if self.Snapshot.Recipe.SourceMemory.is_none() {
            return Ok(None);
        }
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        crate::PrivateMemory::LoadContext(
            &mut Transaction,
            &self.Snapshot,
            &self.Session,
            &self.Execution,
        )
        .await
    }
    async fn FreezeSourceMemory(
        &self,
        Context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await.map_err(|Error| {
            if Error.Code == "Agent.Paused" {
                Fault::New("Memory.Paused", "Session is paused")
            } else {
                Error
            }
        })?;
        ArmillaryServerPorts::SourceContext::ValidateContext(
            Context,
            &self.Snapshot,
            &self.Session,
            &self.Execution,
        )?;
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? AND Id=?")
                .bind(&self.Agent)
                .bind(&Context.QueryMessageId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Message = Decode(Body.as_deref().ok_or_else(|| {
            Fault::New(
                "Memory.ContextQuery",
                "Query input is outside this Agent transcript",
            )
        })?)?;
        let Workspace: String = sqlx::query_scalar("SELECT WorkspaceId FROM Sessions WHERE Id=?")
            .bind(&self.Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Saved = crate::PrivateMemory::FreezeContext(
            &mut Transaction,
            &self.Snapshot,
            &Workspace,
            Context,
            Message,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Saved)
    }
}

#[async_trait]
impl SamplingJournal for SessionAgentJournal {
    async fn BudgetState(&self) -> Result<BudgetState> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        Budgets::State(&mut Transaction, &format!("agent:{}", self.Execution)).await
    }
    async fn ReserveSampling(
        &self,
        Kind: SamplingKind,
        Tokens: u64,
    ) -> Result<SamplingReservation> {
        self.ReserveSelectedSampling(Kind, Tokens, None).await
    }
    async fn ReserveSelectedSampling(
        &self,
        Kind: SamplingKind,
        Tokens: u64,
        Selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        match Kind {
            SamplingKind::Main => Ok(SamplingReservation {
                Id: self.ReserveModel(Tokens).await?,
                Tokens,
            }),
            SamplingKind::Summary | SamplingKind::Judgment => {
                self.ReserveSummary(Tokens, Selection).await
            }
        }
    }
    async fn CommitSampling(
        &self,
        Reservation: &SamplingReservation,
        Output: &ModelOutput,
    ) -> Result<()> {
        if Reservation.Id.starts_with(SummaryPrefix) {
            self.ConfirmSummary(Reservation, Output).await
        } else {
            self.ConfirmModel(Reservation, Output).await
        }
    }
}

#[async_trait]
impl ApprovalJournal for SessionAgentJournal {
    async fn JudgmentSampling(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Hook: Option<&HookNotice>,
    ) -> Result<Option<&dyn SamplingJournal>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Asked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentApprovals WHERE AgentId=? AND ExecutionId=? AND CallId=?)",
        )
        .bind(&self.Agent)
        .bind(&self.Execution)
        .bind(&Call.Id)
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        let Request = crate::PermissionRules::Request {
            Call,
            Preview,
            Hook,
        };
        Ok((!Asked
            && crate::ApprovalModes::Judges(&mut Transaction, &self.Session, &Request).await?)
            .then_some(self))
    }
    async fn ParkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        let mut Tx = self.Store.Pool.begin().await.map_err(Database)?;
        self.Fence(&mut Tx).await?;
        let Row =
            sqlx::query("SELECT Snapshot,Calls,CallId FROM AgentApprovalTurns WHERE ExecutionId=?")
                .bind(&self.Execution)
                .fetch_optional(&mut *Tx)
                .await
                .map_err(Database)?;
        Row.map(crate::RunJournal::ParkedTurn).transpose()
    }
    async fn ApprovalForTurn(
        &self,
        Context: &ArmillaryServerPorts::SessionContext,
        Calls: &[ToolCall],
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Notes: ArmillaryServerPorts::ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.RequestApproval(
            Call,
            Preview,
            Attributes,
            Notes,
            &Context.Control.Cancel,
            Some((&Context.Snapshot, Calls)),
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
    ) -> Result<bool> {
        let Notes = ArmillaryServerPorts::ApprovalNotes {
            Hook,
            Judgment: None,
        };
        self.RequestApproval(Call, Preview, Attributes, Notes, Cancel, None)
            .await
    }
}

#[async_trait]
impl ToolJournal for SessionAgentJournal {
    async fn ToolCallIds(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT Id FROM AgentActivities WHERE AgentId=? AND Kind='Tool'")
            .bind(&self.Agent)
            .fetch_all(&self.Store.Pool)
            .await
            .map_err(Database)
    }
    fn RequiresEffectReconciliation(&self, Effect: &SideEffect) -> bool {
        *Effect != SideEffect::None
    }
    async fn SavedCall(&self, Call: &ToolCall) -> Result<Option<ToolResult>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        self.Scope()
            .Row(&mut Transaction, "Tool", &Call.Id)
            .await?
            .as_ref()
            .map(|Row| self.Scope().KnownResult(Row, Call))
            .transpose()
            .map(Option::flatten)
    }
    async fn BeginCall(
        &self,
        Call: &ToolCall,
        Effect: &SideEffect,
        Attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>> {
        self.BeginPreparedCall(Call, Effect, None, Attributes).await
    }
    async fn BeginPreparedCall(
        &self,
        Call: &ToolCall,
        Effect: &SideEffect,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>> {
        Attributes.RequireDelegable(&Call.Name)?;
        let Body = PreparedBody(Call, Preview)?;
        ArmillaryServerPorts::Workflow::Bounded(&Body)?;
        let Spec = self
            .Snapshot
            .ToolDefinitions
            .iter()
            .find(|Definition| Definition.Name == Call.Name)
            .ok_or_else(|| Fault::New("Agent.Permission", "Tool is not pinned"))?;
        if &Spec.SideEffect != Effect {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Effect differs from frozen definition",
            ));
        }
        if Attributes.GatesDelegatedEffect(Effect) && Preview.is_none() {
            return Err(Fault::New(
                "Agent.Preview",
                "Effect requires a prepared preview",
            ));
        }
        loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            if let Err(Error) = self.Guard(&mut Transaction).await {
                if Error.Code == "Agent.Paused" {
                    continue;
                }
                return Err(Error);
            }
            if let Some(Result) = self
                .Scope()
                .EnsureCall(&mut Transaction, Call, self.Epoch, Attributes.Capture)
                .await?
            {
                return Ok(Some(Result));
            }
            let Row = self
                .Scope()
                .Row(&mut Transaction, "Tool", &Call.Id)
                .await?
                .ok_or_else(NotFound)?;
            crate::RunEffects::AgentCaller(&mut Transaction, &self.Execution).await?;
            if Row.get::<i64, _>("Dispatched") != 0 && Row.get::<String, _>("State") == "Running" {
                return Err(Fault::New("Agent.Busy", "Tool call already dispatched"));
            }
            if Row.get::<Option<String>, _>("ApprovalId").is_some()
                || Attributes.GatesDelegatedEffect(Effect)
                || self
                    .Snapshot
                    .Recipe
                    .Permissions
                    .RequireApproval
                    .contains(&Call.Name)
            {
                let Key: String = Row.get::<Option<String>, _>("ApprovalId").ok_or_else(|| {
                    Fault::New("Approval.Required", "Agent call requires approval")
                })?;
                let Changed = sqlx::query("UPDATE ExecutionApprovals SET Consumed=1 WHERE OwnerKind='Agent' AND Id=? AND SessionId=? AND AgentId=? AND ExecutionId=? AND Epoch=? AND CallId=? AND Body=? AND State='Approved' AND Consumed=0")
                    .bind(Key).bind(&self.Session).bind(&self.Agent).bind(&self.Execution).bind(self.Epoch as i64).bind(&Call.Id).bind(Encode(&Body)?).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
                if Changed != 1 {
                    return Err(Fault::New(
                        "Approval.Expired",
                        "Matching live approval is required before dispatch",
                    ));
                }
            }
            sqlx::query("UPDATE AgentActivities SET SideEffect=?,Preview=?,Dispatched=1,State='Running',Attempt=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?")
                .bind(Wire(Effect)?).bind(Preview.map(Encode).transpose()?).bind(self.Epoch as i64).bind(Row.get::<i64,_>("Sequence")).execute(&mut **Transaction).await.map_err(Database)?;
            self.ActivityNotice(&mut Transaction, "Tool", &Call.Id)
                .await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(None);
        }
    }
    async fn RecordCallResult(&self, Result: &ToolResult) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Result(&mut Transaction, Result).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn RecordRejection(
        &self,
        Call: &ToolCall,
        Result: &ToolResult,
        Attributes: &ToolAttributes,
    ) -> Result<()> {
        if !Result.IsError {
            return Err(Fault::New(
                "Tool.InvalidRejection",
                "Rejected call requires an error result",
            ));
        }
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        self.Scope()
            .EnsureCall(&mut Transaction, Call, self.Epoch, Attributes.Capture)
            .await?;
        self.Result(&mut Transaction, Result).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn FinishCall(&self, Result: &ToolResult) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Result(&mut Transaction, Result).await?;
        let Message = Message {
            Native: None,
            Id: format!(
                "tool:{}:{}",
                self.Execution,
                Digest(Result.CallId.as_bytes())
            ),
            Role: "Tool".into(),
            Skill: None,
            Source: None,
            Blocks: vec![ContentBlock {
                Kind: "ToolResult".into(),
                Text: None,
                ToolCall: None,
                ToolResult: Some(Result.clone()),
                Artifact: None,
                NativeTool: None,
            }],
        };
        self.Message(&mut Transaction, &Message).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl CompactionJournal for SessionAgentJournal {
    fn SummaryPrograms(&self) -> Option<&dyn SummaryProgramJournal> {
        None
    }
    async fn BeginAutomaticCompaction(&self, Attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        self.BeginAttempt(Attempt).await
    }
    async fn FailAutomaticCompaction(&self, Id: &str, Error: &Fault) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        sqlx::query("UPDATE AgentCompactionAttempts SET State='Failed',ErrorCode=? WHERE Id=? AND ExecutionId=? AND State='Started'")
            .bind(&Error.Code).bind(Id).bind(&self.Execution).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn CommitAutomaticCompaction(
        &self,
        Id: &str,
        Checkpoint: &ContextCompaction,
    ) -> Result<()> {
        self.CommitCheckpoint(Id, Checkpoint).await
    }
}

#[async_trait]
impl AgentJournal for SessionAgentJournal {
    async fn Deadline(&self) -> Result<Option<tokio::time::Instant>> {
        self.BudgetState().await?.Deadline().map(Some)
    }
    fn AutomaticCompaction(&self) -> Option<&dyn CompactionJournal> {
        Some(self)
    }
    async fn PendingModel(&self) -> Result<Option<SamplingReservation>> {
        self.Ready().await?;
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        let Value = self
            .Scope()
            .PendingModel(&mut Transaction, self.Epoch)
            .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Value)
    }

    async fn State(&self) -> Result<AgentState> {
        let View = self
            .Store
            .AgentExecution(&self.Session, &self.Agent, &self.Execution)
            .await?;
        Ok(AgentState {
            Messages: self.Messages().await?,
            Turns: View.Usage.Turns,
            ChargedTokens: View.Usage.OwnTokens
                + View.Usage.ReservedTokens
                + View.Usage.DelegatedTokens,
        })
    }
    async fn ReserveModel(&self, Tokens: u64) -> Result<String> {
        self.ReserveSelectedModel(Tokens, None).await
    }
    async fn ReserveSelectedModel(&self, Tokens: u64, Selection: Option<&str>) -> Result<String> {
        loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            let View = match self.Guard(&mut Transaction).await {
                Ok(Execution) => Execution,
                Err(Error) if Error.Code == "Agent.Paused" => continue,
                Err(Error) => return Err(Error),
            };
            if Tokens == 0 || Tokens > View.Budget.MaxTokensPerTurn {
                return Err(Fault::New(
                    "Agent.Budget",
                    "Sampling exceeds per-turn limit",
                ));
            }
            let Selected = crate::ModelSelectors::Selected(
                &mut Transaction,
                &self.Snapshot,
                &self.GatewayAuthority().Owner,
                Selection,
            )
            .await?;
            let Snapshot = &Selected;
            let Request = json!({"Model":Snapshot.Binding.ProviderModel,"Binding":{"Id":Snapshot.Binding.Id,"Revision":Snapshot.Binding.Revision},"Instance":{"Id":Snapshot.Instance.Id,"Revision":Snapshot.Instance.Revision}});
            let Id = self
                .Scope()
                .ReserveModel(
                    &mut Transaction,
                    &Request,
                    Tokens,
                    &Snapshot.Recipe.Budget,
                    self.Epoch,
                )
                .await?;
            let Account = format!("agent:{}", self.Execution);
            Budgets::Reserve(
                &mut Transaction,
                &Account,
                &Account,
                &Id,
                SamplingKind::Main,
                Tokens,
            )
            .await
            .map_err(|Error| {
                if Error.Code.starts_with("Budget.") {
                    Fault::New("Agent.Budget", Error.Message)
                } else {
                    Error
                }
            })?;
            crate::ModelSelectors::Sampling::Reserve(
                &mut Transaction,
                Snapshot,
                &self.GatewayAuthority().Owner,
                &SamplingReservation {
                    Id: Id.clone(),
                    Tokens,
                },
                crate::ModelSelectors::Sampling::OwnerBudget::Account(&Account),
            )
            .await?;
            self.ActivityNotice(&mut Transaction, "Model", &Id).await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Id);
        }
    }
    async fn CommitModel(&self, Reservation: &str, Output: &ModelOutput) -> Result<()> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Row = self
            .Scope()
            .Row(&mut Transaction, "Model", Reservation)
            .await?
            .ok_or_else(NotFound)?;
        let Tokens = Row.get::<i64, _>("ReservedTokens") as u64;
        drop(Transaction);
        self.ConfirmModel(
            &SamplingReservation {
                Id: Reservation.into(),
                Tokens,
            },
            Output,
        )
        .await
    }
}
/// Summary samplings are charged to the execution's account without a model turn.
const SummaryPrefix: &str = "summary:";
impl SessionAgentJournal {
    async fn ReserveSummary(
        &self,
        Tokens: u64,
        Selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            match self.Guard(&mut Transaction).await {
                Ok(_) => {}
                Err(Error) if Error.Code == "Agent.Paused" => continue,
                Err(Error) => return Err(Error),
            }
            let Owner = self.GatewayAuthority().Owner;
            let Snapshot = crate::ModelSelectors::SelectedSummary(
                &mut Transaction,
                &self.Snapshot,
                &Owner,
                Selection,
            )
            .await?;
            let Reservation = SamplingReservation {
                Id: format!("{SummaryPrefix}{}", ArmillaryServerPorts::Id()),
                Tokens,
            };
            let Account = format!("agent:{}", self.Execution);
            Budgets::Reserve(
                &mut Transaction,
                &Account,
                &Account,
                &Reservation.Id,
                SamplingKind::Summary,
                Tokens,
            )
            .await?;
            crate::ModelSelectors::Sampling::Reserve(
                &mut Transaction,
                &Snapshot,
                &Owner,
                &Reservation,
                crate::ModelSelectors::Sampling::OwnerBudget::Account(&Account),
            )
            .await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Reservation);
        }
    }
    async fn ConfirmSummary(
        &self,
        Reservation: &SamplingReservation,
        Output: &ModelOutput,
    ) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        let Account = format!("agent:{}", self.Execution);
        Budgets::Confirm(&mut Transaction, &Account, &Account, Reservation, Output).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Admits an automatic attempt within the policy's per-execution attempts and the
    /// Agent's consecutive failures. An attempt left started by a stopped worker counts as failed.
    async fn BeginAttempt(&self, Attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        let Some(Policy) = self
            .Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .and_then(|Policy| Policy.Automatic.as_ref())
        else {
            return Ok(false);
        };
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        sqlx::query("UPDATE AgentCompactionAttempts SET State='Failed',ErrorCode='Compaction.Interrupted' WHERE AgentId=? AND State='Started'")
            .bind(&self.Agent).execute(&mut **Transaction).await.map_err(Database)?;
        let Attempts: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM AgentCompactionAttempts WHERE ExecutionId=?")
                .bind(&self.Execution)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Failures: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM AgentCompactionAttempts WHERE AgentId=?1 AND State='Failed' AND Sequence>coalesce((SELECT max(Sequence) FROM AgentCompactionAttempts WHERE AgentId=?1 AND State='Committed'),0)")
            .bind(&self.Agent).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Attempts as u64 >= Policy.MaxAttemptsPerRun
            || Failures as u64 >= Policy.MaxConsecutiveFailures
        {
            return Ok(false);
        }
        let Source = super::Projection(&mut Transaction, &self.Agent).await?;
        if ArmillaryServerPorts::Compaction::SourceDigest(&Source) != Attempt.SourceDigest {
            return Err(Fault::New(
                "Compaction.Stale",
                "Agent transcript changed before automatic compaction",
            ));
        }
        sqlx::query("INSERT INTO AgentCompactionAttempts(AgentId,ExecutionId,Id,State,WindowTokens,WindowSource) VALUES(?,?,?,'Started',?,?)")
            .bind(&self.Agent)
            .bind(&self.Execution)
            .bind(&Attempt.Id)
            .bind(Attempt.WindowTokens.map(|Tokens| Tokens as i64))
            .bind(Attempt.WindowSource.as_ref().map(|Source| json!(Source).as_str().expect("source enum serializes as a string").to_owned()))
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(true)
    }
    /// Publishes a checkpoint over the projection it summarized; later turns read its
    /// summary followed by the retained messages.
    async fn CommitCheckpoint(&self, Attempt: &str, Checkpoint: &ContextCompaction) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        let Projection = super::Projection(&mut Transaction, &self.Agent).await?;
        let Stale = || {
            Fault::New(
                "Compaction.Stale",
                "Agent transcript changed while it was summarized",
            )
        };
        if ArmillaryServerPorts::Compaction::SourceDigest(&Projection) != Checkpoint.SourceDigest
            || Checkpoint.Summary.trim().is_empty()
            || Checkpoint.Trigger.as_deref() != Some("Automatic")
            || Checkpoint.SummarizedMessages + Checkpoint.RetainedMessages
                != Projection.len() as u64
            || Checkpoint
                .SummarizedMessages
                .checked_sub(1)
                .and_then(|Last| Projection.get(Last as usize))
                .is_none_or(|Message| Message.Id != Checkpoint.ThroughMessageId)
        {
            return Err(Stale());
        }
        let Through: i64 =
            sqlx::query_scalar("SELECT Ordinal FROM AgentMessages WHERE AgentId=? AND Id=?")
                .bind(&self.Agent)
                .bind(&Checkpoint.ThroughMessageId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
                .ok_or_else(Stale)?;
        let Admitted = sqlx::query("UPDATE AgentCompactionAttempts SET State='Committed' WHERE Id=? AND ExecutionId=? AND State='Started'")
            .bind(Attempt).bind(&self.Execution).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Admitted != 1 {
            return Err(Fault::New(
                "Compaction.Attempt",
                "Automatic attempt is not pending for this execution",
            ));
        }
        sqlx::query("INSERT INTO AgentCompactions(AgentId,ExecutionId,Id,ThroughOrdinal,Body) VALUES(?,?,?,?,?)")
            .bind(&self.Agent)
            .bind(&self.Execution)
            .bind(&Checkpoint.Id)
            .bind(Through)
            .bind(Encode(Checkpoint)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(
            &mut Transaction,
            &self.Session,
            "Compaction",
            json!({"AgentId":self.Agent,"ExecutionId":self.Execution,"Compaction":Checkpoint}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn ConfirmModel(
        &self,
        Reservation: &SamplingReservation,
        Output: &ModelOutput,
    ) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Fence(&mut Transaction).await?;
        let Account = format!("agent:{}", self.Execution);
        if Budgets::Confirm(&mut Transaction, &Account, &Account, Reservation, Output).await? {
            self.Scope()
                .CommitModel(&mut Transaction, &Reservation.Id, Output)
                .await?;
            let mut Message = Output.Message.clone();
            Message.Id = format!("model:{}:{}", self.Execution, Reservation.Id);
            self.Message(&mut Transaction, &Message).await?;
            self.ActivityNotice(&mut Transaction, "Model", &Reservation.Id)
                .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

impl SessionAgentJournal {
    /// Called after the owned execution future has stopped. This fences late
    /// workers, preserves uncertain sampling costs and returns only unused holds.
    pub async fn FinishExecution(
        &self,
        Requested: AgentExecutionState,
        Error: Option<&Fault>,
    ) -> Result<AgentExecution> {
        if !matches!(
            Requested,
            AgentExecutionState::Completed
                | AgentExecutionState::Failed
                | AgentExecutionState::Cancelled
                | AgentExecutionState::Interrupted
        ) {
            return Err(Fault::New(
                "Agent.State",
                "Execution finish requires a terminal or interrupted state",
            ));
        }
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let mut View = ExecutionTransaction(
            &mut Transaction,
            &self.Session,
            &self.Agent,
            &self.Execution,
        )
        .await?;
        let Epoch: i64 = sqlx::query_scalar("SELECT Epoch FROM AgentExecutions WHERE Id=?")
            .bind(&self.Execution)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Epoch as u64 == self.Epoch + 1 && View.State == Requested {
            return Ok(View);
        }
        self.Fence(&mut Transaction).await?;
        let Unknown:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Agent' AND OwnerId=?)")
            .bind(&self.Execution).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Unknown
            && Requested == AgentExecutionState::Interrupted
            && super::RequeueApprovalTurn(&mut Transaction, &mut View).await?
        {
            Transaction.Commit().await.map_err(Database)?;
            return Ok(View);
        }
        if Requested == AgentExecutionState::Completed {
            let InputPending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentInbox WHERE AgentId=? AND State='Queued') OR EXISTS(SELECT 1 FROM AgentNotifications WHERE OriginKind='Execution' AND OriginId=? AND Consumed=0)")
                .bind(&self.Agent).bind(&self.Execution).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if InputPending {
                return Err(Fault::New(
                    "Agent.InputPending",
                    "Input arrived before finalization; continue at the next safe point",
                ));
            }
            let Pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentActivities WHERE ExecutionId=? AND State='Running')")
                .bind(&self.Execution).fetch_one(&mut **Transaction).await.map_err(Database)?;
            let Last: Option<String> = sqlx::query_scalar(
                "SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
            )
            .bind(&self.Agent)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            let Last: Option<Message> = Last.as_deref().map(Decode).transpose()?;
            if Pending
                || Unknown
                || Last.as_ref().is_none_or(|Message| {
                    Message.Role != "Assistant"
                        || Message.Blocks.iter().any(|Block| Block.ToolCall.is_some())
                })
            {
                return Err(Fault::New(
                    "Agent.State",
                    "Completed execution needs a confirmed final response and no pending activity",
                ));
            }
            View.ResultText = Last.map(|Message| {
                Message
                    .Blocks
                    .into_iter()
                    .filter(|Block| Block.Kind == "Text")
                    .filter_map(|Block| Block.Text)
                    .collect::<String>()
            });
        }
        let Stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(&self.Execution)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        View.State = if Unknown {
            AgentExecutionState::ReconcileRequired
        } else if Stopped {
            AgentExecutionState::Cancelled
        } else {
            Requested
        };
        View.UpdatedAt = Now();
        View.Error = Error.map(|Error| Error.ErrorInfo(&self.Execution));
        sqlx::query("UPDATE AgentActivities SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE ExecutionId=? AND State='Running'")
            .bind(&self.Execution).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE ExecutionApprovals SET State='Expired' WHERE OwnerKind='Agent' AND ExecutionId=? AND Consumed=0 AND State IN ('Pending','Approved')")
            .bind(&self.Execution).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE AgentExecutions SET State=?,Body=?,Epoch=Epoch+1 WHERE Id=?")
            .bind(Wire(&View.State)?)
            .bind(Encode(&View)?)
            .bind(&self.Execution)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        if matches!(
            View.State,
            AgentExecutionState::Completed
                | AgentExecutionState::Failed
                | AgentExecutionState::Cancelled
        ) {
            Budgets::Close(&mut Transaction, &format!("agent:{}", self.Execution)).await?;
        }
        View = ExecutionUsage(&mut Transaction, View).await?;
        ValidateDocument("AgentExecution", &json!(View)).map_err(Agents::Invalid)?;
        Notifications::Publish(&mut Transaction, &View).await?;
        Notice(
            &mut Transaction,
            &self.Session,
            "State",
            json!({"AgentId":self.Agent,"ExecutionId":self.Execution,"State":View.State}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }
}
