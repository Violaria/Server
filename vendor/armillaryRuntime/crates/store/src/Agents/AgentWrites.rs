//! Private execution journal; no main Run or workflow identity is fabricated.
use super::*;
use crate::ActivityLog::ActivityScope;
use crate::Budgets;
use ArmillaryCore::{
    AgentJournal, AgentState, BudgetState, ModelOutput, SamplingKind, SamplingReservation,
};

/// How often a waiting execution rechecks conditions that no change of its
/// Session record announces: its deadline, stop intent, epoch and owner.
pub(super) const GUARD_RECHECK: Duration = Duration::from_secs(1);

pub struct SessionAgentJournal {
    pub(super) store: Store,
    pub(super) session: String,
    pub(super) agent: String,
    pub(super) execution: String,
    pub(super) epoch: u64,
    pub(super) snapshot: SessionSnapshot,
    pub(super) cancel: CancellationToken,
}
impl Store {
    pub async fn agentJournal(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        cancel: CancellationToken,
    ) -> Result<Arc<SessionAgentJournal>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let (_, mut snapshot) = agentTransaction(&mut transaction, session, agent).await?;
        let view = executionTransaction(&mut transaction, session, agent, execution).await?;
        snapshot.recipe.budget = Budget {
            maxTurns: view.budget.maxTurns,
            maxOutputTokens: view.budget.maxOutputTokens,
            timeoutSeconds: view.budget.timeoutSeconds,
        };
        ArmillaryCore::MemoryAccessRules::agent(&mut snapshot, agent, execution);
        let epoch: i64 = sqlx::query_scalar("SELECT Epoch FROM AgentExecutions WHERE Id=?")
            .bind(execution)
            .fetch_one(&mut *transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        let journal = Arc::new(SessionAgentJournal {
            store: self.clone(),
            session: session.into(),
            agent: agent.into(),
            execution: execution.into(),
            epoch: epoch as u64,
            snapshot,
            cancel,
        });
        Ok(journal)
    }
}
impl SessionAgentJournal {
    pub fn gatewayAuthority(&self) -> ArmillaryCore::Gateway::Ledger::DispatchAuthority {
        ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Agent(GatewayAgentOwner {
                kind: "agent".into(),
                sessionId: self.session.clone(),
                agentId: self.agent.clone(),
                executionId: self.execution.clone(),
            }),
            fence: Some(GatewayExecutionFence {
                kind: "agent".into(),
                epoch: self.epoch,
            }),
        }
    }

    pub(super) fn scope(&self) -> ActivityScope<'_> {
        ActivityScope::Agent {
            agent: &self.agent,
            execution: &self.execution,
        }
    }
    /// Results may arrive after cancellation, but never after ownership has moved to a new epoch.
    pub(super) async fn fence(&self, transaction: &mut Transaction<'_, Sqlite>) -> Result<()> {
        let matches: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=? AND Epoch=?)")
            .bind(&self.execution).bind(&self.agent).bind(&self.session).bind(self.epoch as i64).fetch_one(&mut **transaction).await.map_err(database)?;
        if !matches {
            return Err(Fault::new(
                "agent.staleExecution",
                "Journal ownership changed during recovery",
            ));
        }
        Ok(())
    }
    pub(super) async fn guard(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
    ) -> Result<AgentExecution> {
        self.fence(transaction).await?;
        if self.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let state: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(&self.session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let view =
            executionTransaction(transaction, &self.session, &self.agent, &self.execution).await?;
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(&self.execution)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if stopped {
            return Err(Fault::cancelled());
        }
        Controls::originLive(transaction, &self.session, &view.origin).await?;
        if !matches!(state.as_str(), "active" | "paused" | "pausing")
            || view.state != AgentExecutionState::Running
        {
            return Err(Fault::new("agent.state", "Agent execution cannot dispatch"));
        }
        if DateTime::parse_from_rfc3339(&view.deadlineAt).map_err(database)? <= instant() {
            return Err(Fault::new("agent.budget", "Execution deadline expired"));
        }
        if matches!(state.as_str(), "paused" | "pausing") {
            return Err(Fault::new("agent.paused", "Session is paused"));
        }
        Ok(view)
    }
    pub(super) async fn ready(&self) -> Result<()> {
        let mut session = self
            .store
            .subscribe(Topic::Session(self.session.clone()))
            .await?;
        loop {
            let mut transaction = self.store.pool.begin().await.map_err(database)?;
            let result = self.guard(&mut transaction).await;
            drop(transaction);
            match result {
                Ok(_) => return Ok(()),
                Err(error) if error.code == "agent.paused" => {}
                Err(error) => return Err(error),
            }
            // A paused Session resumes through its own record. The execution
            // deadline, stop intent and owner are compared with the clock or
            // other records, so they are also checked on a timer.
            tokio::select! { _=self.cancel.cancelled()=>return Err(Fault::cancelled()), _=session.changed()=>{}, _=tokio::time::sleep(GUARD_RECHECK)=>{} }
        }
    }
    pub(super) async fn activityNotice(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        kind: &str,
        id: &str,
    ) -> Result<()> {
        let row = self
            .scope()
            .row(transaction, kind, id)
            .await?
            .ok_or_else(notFound)?;
        notice(transaction, &self.session, "activity", json!({"agentId":self.agent,"executionId":self.execution,"sequence":row.get::<i64,_>("Sequence").to_string()})).await
    }
    async fn message(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        message: &Message,
    ) -> Result<()> {
        appendMessage(
            transaction,
            &self.agent,
            &self.execution,
            message,
            Agents::policy(&self.snapshot)?.maxTranscriptBytes,
        )
        .await
    }
    async fn result(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        result: &ToolResult,
    ) -> Result<()> {
        self.fence(transaction).await?;
        if self.scope().saveResult(transaction, result).await? {
            self.activityNotice(transaction, "tool", &result.callId)
                .await?;
        }
        Ok(())
    }
}
#[async_trait]
impl EventSink for SessionAgentJournal {
    fn executionAuthority(&self) -> Option<ArmillaryCore::Gateway::Ledger::DispatchAuthority> {
        self.inferenceAuthority().ok()
    }
    async fn emit(&self, _kind: &str, _payload: Value) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Journal for SessionAgentJournal {
    async fn selectorSampling(
        &self,
        parent: &SamplingReservation,
    ) -> Result<ArmillaryCore::ModelResults::Selectors::SelectorSampling> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.guard(&mut transaction).await?;
        crate::ModelSelectors::Sampling::load(
            &mut transaction,
            &self.gatewayAuthority().owner,
            parent,
        )
        .await
    }
    fn inferenceAuthority(&self) -> Result<ArmillaryCore::Gateway::Ledger::DispatchAuthority> {
        Ok(self.gatewayAuthority())
    }
    async fn inferenceReservation(
        &self,
        reservation: &SamplingReservation,
    ) -> Result<ArmillaryCore::Gateway::Ledger::ExecutionReservation> {
        Ok(
            ArmillaryCore::Gateway::Ledger::ExecutionReservation::Account(
                GatewayExecutionBudgetRef {
                    accountId: format!("agent:{}", self.execution),
                    reservationId: reservation.id.clone(),
                    reservedOutputTokens: reservation.tokens,
                },
            ),
        )
    }

    async fn sourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        if self.snapshot.recipe.sourceMemory.is_none() {
            return Ok(None);
        }
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.fence(&mut transaction).await?;
        crate::PrivateMemory::loadContext(
            &mut transaction,
            &self.snapshot,
            &self.session,
            &self.execution,
        )
        .await
    }
    async fn freezeSourceMemory(
        &self,
        context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await.map_err(|error| {
            if error.code == "agent.paused" {
                Fault::new("memory.paused", "Session is paused")
            } else {
                error
            }
        })?;
        ArmillaryCore::SourceContext::validateContext(
            context,
            &self.snapshot,
            &self.session,
            &self.execution,
        )?;
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? AND Id=?")
                .bind(&self.agent)
                .bind(&context.queryMessageId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let message = decode(body.as_deref().ok_or_else(|| {
            Fault::new(
                "memory.contextQuery",
                "Query input is outside this Agent transcript",
            )
        })?)?;
        let workspace: String = sqlx::query_scalar("SELECT WorkspaceId FROM Sessions WHERE Id=?")
            .bind(&self.session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let saved = crate::PrivateMemory::freezeContext(
            &mut transaction,
            &self.snapshot,
            &workspace,
            context,
            message,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(saved)
    }
    async fn consumeInputs(&self, _woke: bool) -> Result<()> {
        loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            match self.guard(&mut transaction).await {
                Err(error) if error.code == "agent.paused" => continue,
                other => {
                    other?;
                }
            }
            let count = Inbox::consumeTransaction(
                &mut transaction,
                &self.session,
                &self.agent,
                &self.execution,
                Agents::policy(&self.snapshot)?.maxTranscriptBytes,
            )
            .await?;
            transaction.commit().await.map_err(database)?;
            if count < 16 {
                return Ok(());
            }
        }
    }
    async fn budgetState(&self) -> Result<BudgetState> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.fence(&mut transaction).await?;
        Budgets::state(&mut transaction, &format!("agent:{}", self.execution)).await
    }
    async fn reserveSampling(
        &self,
        kind: SamplingKind,
        tokens: u64,
    ) -> Result<SamplingReservation> {
        self.reserveSelectedSampling(kind, tokens, None).await
    }
    async fn reserveSelectedSampling(
        &self,
        kind: SamplingKind,
        tokens: u64,
        selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        match kind {
            SamplingKind::Main => Ok(SamplingReservation {
                id: self.reserveModel(tokens).await?,
                tokens,
            }),
            SamplingKind::Summary | SamplingKind::Judgment => {
                self.reserveSummary(tokens, selection).await
            }
        }
    }
    async fn commitSampling(
        &self,
        reservation: &SamplingReservation,
        output: &ModelOutput,
    ) -> Result<()> {
        if reservation.id.starts_with(SUMMARY_PREFIX) {
            self.confirmSummary(reservation, output).await
        } else {
            self.confirmModel(reservation, output).await
        }
    }
    async fn toolCallIds(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT Id FROM AgentActivities WHERE AgentId=? AND Kind='tool'")
            .bind(&self.agent)
            .fetch_all(&self.store.pool)
            .await
            .map_err(database)
    }
    async fn beginAutomaticCompaction(&self, attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        self.beginAttempt(attempt).await
    }
    async fn failAutomaticCompaction(&self, id: &str, error: &Fault) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.fence(&mut transaction).await?;
        sqlx::query("UPDATE AgentCompactionAttempts SET State='failed',ErrorCode=? WHERE Id=? AND ExecutionId=? AND State='started'")
            .bind(&error.code).bind(id).bind(&self.execution).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn commitAutomaticCompaction(
        &self,
        id: &str,
        checkpoint: &ContextCompaction,
    ) -> Result<()> {
        self.commitCheckpoint(id, checkpoint).await
    }
    fn requiresEffectReconciliation(&self, effect: &SideEffect) -> bool {
        *effect != SideEffect::None
    }
    async fn messages(&self) -> Result<Vec<Message>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let messages = super::projection(&mut transaction, &self.agent).await?;
        transaction.commit().await.map_err(database)?;
        Ok(messages)
    }
    async fn appendMessage(&self, message: &Message) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        self.message(&mut transaction, message).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn transition(&self, _state: RunState, _error: Option<&Fault>) -> Result<()> {
        Err(Fault::new(
            "agent.parentState",
            "A child journal cannot transition its parent Run",
        ))
    }
    async fn savedCall(&self, call: &ToolCall) -> Result<Option<ToolResult>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.fence(&mut transaction).await?;
        self.scope()
            .row(&mut transaction, "tool", &call.id)
            .await?
            .as_ref()
            .map(|row| self.scope().knownResult(row, call))
            .transpose()
            .map(Option::flatten)
    }
    async fn beginCall(
        &self,
        call: &ToolCall,
        effect: &SideEffect,
        attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>> {
        self.beginPreparedCall(call, effect, None, attributes).await
    }
    async fn beginPreparedCall(
        &self,
        call: &ToolCall,
        effect: &SideEffect,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
    ) -> Result<Option<ToolResult>> {
        attributes.requireDelegable(&call.name)?;
        let body = preparedBody(call, preview)?;
        ArmillaryCore::Workflow::bounded(&body)?;
        let spec = self
            .snapshot
            .toolDefinitions
            .iter()
            .find(|definition| definition.name == call.name)
            .ok_or_else(|| Fault::new("agent.permission", "Tool is not pinned"))?;
        if &spec.sideEffect != effect {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Effect differs from frozen definition",
            ));
        }
        if attributes.gatesDelegatedEffect(effect) && preview.is_none() {
            return Err(Fault::new(
                "agent.preview",
                "Effect requires a prepared preview",
            ));
        }
        loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            if let Err(error) = self.guard(&mut transaction).await {
                if error.code == "agent.paused" {
                    continue;
                }
                return Err(error);
            }
            if let Some(result) = self
                .scope()
                .ensureCall(&mut transaction, call, self.epoch, attributes.capture)
                .await?
            {
                return Ok(Some(result));
            }
            let row = self
                .scope()
                .row(&mut transaction, "tool", &call.id)
                .await?
                .ok_or_else(notFound)?;
            crate::RunEffects::agentCaller(&mut transaction, &self.execution).await?;
            if row.get::<i64, _>("Dispatched") != 0 && row.get::<String, _>("State") == "running" {
                return Err(Fault::new("agent.busy", "Tool call already dispatched"));
            }
            if row.get::<Option<String>, _>("ApprovalId").is_some()
                || attributes.gatesDelegatedEffect(effect)
                || self
                    .snapshot
                    .recipe
                    .permissions
                    .requireApproval
                    .contains(&call.name)
            {
                let key: String = row.get::<Option<String>, _>("ApprovalId").ok_or_else(|| {
                    Fault::new("approval.required", "Agent call requires approval")
                })?;
                let changed = sqlx::query("UPDATE ExecutionApprovals SET Consumed=1 WHERE OwnerKind='agent' AND Id=? AND SessionId=? AND AgentId=? AND ExecutionId=? AND Epoch=? AND CallId=? AND Body=? AND State='approved' AND Consumed=0")
                    .bind(key).bind(&self.session).bind(&self.agent).bind(&self.execution).bind(self.epoch as i64).bind(&call.id).bind(encode(&body)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
                if changed != 1 {
                    return Err(Fault::new(
                        "approval.expired",
                        "Matching live approval is required before dispatch",
                    ));
                }
            }
            sqlx::query("UPDATE AgentActivities SET SideEffect=?,Preview=?,Dispatched=1,State='running',Attempt=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?")
                .bind(wire(effect)?).bind(preview.map(encode).transpose()?).bind(self.epoch as i64).bind(row.get::<i64,_>("Sequence")).execute(&mut **transaction).await.map_err(database)?;
            self.activityNotice(&mut transaction, "tool", &call.id)
                .await?;
            transaction.commit().await.map_err(database)?;
            return Ok(None);
        }
    }
    async fn recordCallResult(&self, result: &ToolResult) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.result(&mut transaction, result).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn recordRejection(
        &self,
        call: &ToolCall,
        result: &ToolResult,
        attributes: &ToolAttributes,
    ) -> Result<()> {
        if !result.isError {
            return Err(Fault::new(
                "tool.invalidRejection",
                "Rejected call requires an error result",
            ));
        }
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        self.scope()
            .ensureCall(&mut transaction, call, self.epoch, attributes.capture)
            .await?;
        self.result(&mut transaction, result).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn finishCall(&self, result: &ToolResult) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.result(&mut transaction, result).await?;
        let message = Message {
            native: None,
            id: format!(
                "tool:{}:{}",
                self.execution,
                digest(result.callId.as_bytes())
            ),
            role: "tool".into(),
            skill: None,
            source: None,
            blocks: vec![ContentBlock {
                kind: "toolResult".into(),
                text: None,
                toolCall: None,
                toolResult: Some(result.clone()),
                artifact: None,
                nativeTool: None,
            }],
        };
        self.message(&mut transaction, &message).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn judges(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        hook: Option<&HookNotice>,
    ) -> Result<bool> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let asked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentApprovals WHERE AgentId=? AND ExecutionId=? AND CallId=?)",
        )
        .bind(&self.agent)
        .bind(&self.execution)
        .bind(&call.id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(database)?;
        let request = crate::PermissionRules::Request {
            call,
            preview,
            hook,
        };
        Ok(!asked
            && crate::ApprovalModes::judges(&mut transaction, &self.session, &request).await?)
    }
    async fn parkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        let mut tx = self.store.pool.begin().await.map_err(database)?;
        self.fence(&mut tx).await?;
        let row =
            sqlx::query("SELECT Snapshot,Calls,CallId FROM AgentApprovalTurns WHERE ExecutionId=?")
                .bind(&self.execution)
                .fetch_optional(&mut *tx)
                .await
                .map_err(database)?;
        row.map(crate::RunJournal::parkedTurn).transpose()
    }
    async fn approvalForTurn(
        &self,
        context: &ArmillaryCore::SessionContext,
        calls: &[ToolCall],
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        notes: ArmillaryCore::ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.requestApproval(
            call,
            preview,
            attributes,
            notes,
            &context.control.cancel,
            Some((&context.snapshot, calls)),
        )
        .await
    }
    async fn approval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let notes = ArmillaryCore::ApprovalNotes {
            hook,
            judgment: None,
        };
        self.requestApproval(call, preview, attributes, notes, cancel, None)
            .await
    }
    async fn checkpoint(&self, label: &str) -> Result<()> {
        if label == "toolsCompleted" {
            let mut tx = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            self.fence(&mut tx).await?;
            sqlx::query("DELETE FROM AgentApprovalTurns WHERE ExecutionId=?")
                .bind(&self.execution)
                .execute(&mut **tx)
                .await
                .map_err(database)?;
            tx.commit().await.map_err(database)?;
        }
        self.ready().await
    }
}
#[async_trait]
impl AgentJournal for SessionAgentJournal {
    fn compacts(&self) -> bool {
        true
    }
    async fn pendingModel(&self) -> Result<Option<SamplingReservation>> {
        self.ready().await?;
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        let value = self
            .scope()
            .pendingModel(&mut transaction, self.epoch)
            .await?;
        transaction.commit().await.map_err(database)?;
        Ok(value)
    }

    async fn state(&self) -> Result<AgentState> {
        let view = self
            .store
            .agentExecution(&self.session, &self.agent, &self.execution)
            .await?;
        Ok(AgentState {
            messages: self.messages().await?,
            turns: view.usage.turns,
            chargedTokens: view.usage.ownTokens
                + view.usage.reservedTokens
                + view.usage.delegatedTokens,
        })
    }
    async fn reserveModel(&self, tokens: u64) -> Result<String> {
        self.reserveSelectedModel(tokens, None).await
    }
    async fn reserveSelectedModel(&self, tokens: u64, selection: Option<&str>) -> Result<String> {
        loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            let view = match self.guard(&mut transaction).await {
                Ok(execution) => execution,
                Err(error) if error.code == "agent.paused" => continue,
                Err(error) => return Err(error),
            };
            if tokens == 0 || tokens > view.budget.maxTokensPerTurn {
                return Err(Fault::new(
                    "agent.budget",
                    "Sampling exceeds per-turn limit",
                ));
            }
            let selected = crate::ModelSelectors::selected(
                &mut transaction,
                &self.snapshot,
                &self.gatewayAuthority().owner,
                selection,
            )
            .await?;
            let snapshot = &selected;
            let request = json!({"model":snapshot.binding.providerModel,"binding":{"id":snapshot.binding.id,"revision":snapshot.binding.revision},"instance":{"id":snapshot.instance.id,"revision":snapshot.instance.revision}});
            let id = self
                .scope()
                .reserveModel(
                    &mut transaction,
                    &request,
                    tokens,
                    &snapshot.recipe.budget,
                    self.epoch,
                )
                .await?;
            let account = format!("agent:{}", self.execution);
            Budgets::reserve(
                &mut transaction,
                &account,
                &account,
                &id,
                SamplingKind::Main,
                tokens,
            )
            .await
            .map_err(|error| {
                if error.code.starts_with("budget.") {
                    Fault::new("agent.budget", error.message)
                } else {
                    error
                }
            })?;
            crate::ModelSelectors::Sampling::reserve(
                &mut transaction,
                snapshot,
                &self.gatewayAuthority().owner,
                &SamplingReservation {
                    id: id.clone(),
                    tokens,
                },
                crate::ModelSelectors::Sampling::OwnerBudget::Account(&account),
            )
            .await?;
            self.activityNotice(&mut transaction, "model", &id).await?;
            transaction.commit().await.map_err(database)?;
            return Ok(id);
        }
    }
    async fn commitModel(&self, reservation: &str, output: &ModelOutput) -> Result<()> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let row = self
            .scope()
            .row(&mut transaction, "model", reservation)
            .await?
            .ok_or_else(notFound)?;
        let tokens = row.get::<i64, _>("ReservedTokens") as u64;
        drop(transaction);
        self.confirmModel(
            &SamplingReservation {
                id: reservation.into(),
                tokens,
            },
            output,
        )
        .await
    }
}
/// Summary samplings are charged to the execution's account without a model turn.
const SUMMARY_PREFIX: &str = "summary:";
impl SessionAgentJournal {
    async fn reserveSummary(
        &self,
        tokens: u64,
        selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            match self.guard(&mut transaction).await {
                Ok(_) => {}
                Err(error) if error.code == "agent.paused" => continue,
                Err(error) => return Err(error),
            }
            let owner = self.gatewayAuthority().owner;
            let snapshot = crate::ModelSelectors::selectedSummary(
                &mut transaction,
                &self.snapshot,
                &owner,
                selection,
            )
            .await?;
            let reservation = SamplingReservation {
                id: format!("{SUMMARY_PREFIX}{}", ArmillaryCore::id()),
                tokens,
            };
            let account = format!("agent:{}", self.execution);
            Budgets::reserve(
                &mut transaction,
                &account,
                &account,
                &reservation.id,
                SamplingKind::Summary,
                tokens,
            )
            .await?;
            crate::ModelSelectors::Sampling::reserve(
                &mut transaction,
                &snapshot,
                &owner,
                &reservation,
                crate::ModelSelectors::Sampling::OwnerBudget::Account(&account),
            )
            .await?;
            transaction.commit().await.map_err(database)?;
            return Ok(reservation);
        }
    }
    async fn confirmSummary(
        &self,
        reservation: &SamplingReservation,
        output: &ModelOutput,
    ) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.fence(&mut transaction).await?;
        let account = format!("agent:{}", self.execution);
        Budgets::confirm(&mut transaction, &account, &account, reservation, output).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Admits an automatic attempt within the policy's per-execution attempts and the
    /// Agent's consecutive failures. An attempt left started by a stopped worker counts as failed.
    async fn beginAttempt(&self, attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        let Some(policy) = self
            .snapshot
            .recipe
            .compaction
            .as_ref()
            .and_then(|policy| policy.automatic.as_ref())
        else {
            return Ok(false);
        };
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        sqlx::query("UPDATE AgentCompactionAttempts SET State='failed',ErrorCode='compaction.interrupted' WHERE AgentId=? AND State='started'")
            .bind(&self.agent).execute(&mut **transaction).await.map_err(database)?;
        let attempts: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM AgentCompactionAttempts WHERE ExecutionId=?")
                .bind(&self.execution)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let failures: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM AgentCompactionAttempts WHERE AgentId=?1 AND State='failed' AND Sequence>coalesce((SELECT max(Sequence) FROM AgentCompactionAttempts WHERE AgentId=?1 AND State='committed'),0)")
            .bind(&self.agent).fetch_one(&mut **transaction).await.map_err(database)?;
        if attempts as u64 >= policy.maxAttemptsPerRun
            || failures as u64 >= policy.maxConsecutiveFailures
        {
            return Ok(false);
        }
        let source = super::projection(&mut transaction, &self.agent).await?;
        if ArmillaryCore::Compaction::sourceDigest(&source) != attempt.sourceDigest {
            return Err(Fault::new(
                "compaction.stale",
                "Agent transcript changed before automatic compaction",
            ));
        }
        sqlx::query("INSERT INTO AgentCompactionAttempts(AgentId,ExecutionId,Id,State,WindowTokens,WindowSource) VALUES(?,?,?,'started',?,?)")
            .bind(&self.agent)
            .bind(&self.execution)
            .bind(&attempt.id)
            .bind(attempt.windowTokens.map(|tokens| tokens as i64))
            .bind(attempt.windowSource.as_ref().map(|source| json!(source).as_str().unwrap_or_default().to_owned()))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(true)
    }
    /// Publishes a checkpoint over the projection it summarized; later turns read its
    /// summary followed by the retained messages.
    async fn commitCheckpoint(&self, attempt: &str, checkpoint: &ContextCompaction) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        let projection = super::projection(&mut transaction, &self.agent).await?;
        let stale = || {
            Fault::new(
                "compaction.stale",
                "Agent transcript changed while it was summarized",
            )
        };
        if ArmillaryCore::Compaction::sourceDigest(&projection) != checkpoint.sourceDigest
            || checkpoint.summary.trim().is_empty()
            || checkpoint.trigger.as_deref() != Some("automatic")
            || checkpoint.summarizedMessages + checkpoint.retainedMessages
                != projection.len() as u64
            || checkpoint
                .summarizedMessages
                .checked_sub(1)
                .and_then(|last| projection.get(last as usize))
                .is_none_or(|message| message.id != checkpoint.throughMessageId)
        {
            return Err(stale());
        }
        let through: i64 =
            sqlx::query_scalar("SELECT Ordinal FROM AgentMessages WHERE AgentId=? AND Id=?")
                .bind(&self.agent)
                .bind(&checkpoint.throughMessageId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
                .ok_or_else(stale)?;
        let admitted = sqlx::query("UPDATE AgentCompactionAttempts SET State='committed' WHERE Id=? AND ExecutionId=? AND State='started'")
            .bind(attempt).bind(&self.execution).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if admitted != 1 {
            return Err(Fault::new(
                "compaction.attempt",
                "Automatic attempt is not pending for this execution",
            ));
        }
        sqlx::query("INSERT INTO AgentCompactions(AgentId,ExecutionId,Id,ThroughOrdinal,Body) VALUES(?,?,?,?,?)")
            .bind(&self.agent)
            .bind(&self.execution)
            .bind(&checkpoint.id)
            .bind(through)
            .bind(encode(checkpoint)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(
            &mut transaction,
            &self.session,
            "compaction",
            json!({"agentId":self.agent,"executionId":self.execution,"compaction":checkpoint}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn confirmModel(
        &self,
        reservation: &SamplingReservation,
        output: &ModelOutput,
    ) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.fence(&mut transaction).await?;
        let account = format!("agent:{}", self.execution);
        if Budgets::confirm(&mut transaction, &account, &account, reservation, output).await? {
            self.scope()
                .commitModel(&mut transaction, &reservation.id, output)
                .await?;
            let mut message = output.message.clone();
            message.id = format!("model:{}:{}", self.execution, reservation.id);
            self.message(&mut transaction, &message).await?;
            self.activityNotice(&mut transaction, "model", &reservation.id)
                .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

impl SessionAgentJournal {
    /// Called after the owned execution future has stopped. This fences late
    /// workers, preserves uncertain sampling costs and returns only unused holds.
    pub async fn finishExecution(
        &self,
        requested: AgentExecutionState,
        error: Option<&Fault>,
    ) -> Result<AgentExecution> {
        if !matches!(
            requested,
            AgentExecutionState::Completed
                | AgentExecutionState::Failed
                | AgentExecutionState::Cancelled
                | AgentExecutionState::Interrupted
        ) {
            return Err(Fault::new(
                "agent.state",
                "Execution finish requires a terminal or interrupted state",
            ));
        }
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let mut view = executionTransaction(
            &mut transaction,
            &self.session,
            &self.agent,
            &self.execution,
        )
        .await?;
        let epoch: i64 = sqlx::query_scalar("SELECT Epoch FROM AgentExecutions WHERE Id=?")
            .bind(&self.execution)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if epoch as u64 == self.epoch + 1 && view.state == requested {
            return Ok(view);
        }
        self.fence(&mut transaction).await?;
        let unknown:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='agent' AND OwnerId=?)")
            .bind(&self.execution).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unknown
            && requested == AgentExecutionState::Interrupted
            && super::requeueApprovalTurn(&mut transaction, &mut view).await?
        {
            transaction.commit().await.map_err(database)?;
            return Ok(view);
        }
        if requested == AgentExecutionState::Completed {
            let inputPending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentInbox WHERE AgentId=? AND State='queued') OR EXISTS(SELECT 1 FROM AgentNotifications WHERE OriginKind='execution' AND OriginId=? AND Consumed=0)")
                .bind(&self.agent).bind(&self.execution).fetch_one(&mut **transaction).await.map_err(database)?;
            if inputPending {
                return Err(Fault::new(
                    "agent.inputPending",
                    "Input arrived before finalization; continue at the next safe point",
                ));
            }
            let pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentActivities WHERE ExecutionId=? AND State='running')")
                .bind(&self.execution).fetch_one(&mut **transaction).await.map_err(database)?;
            let last: Option<String> = sqlx::query_scalar(
                "SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
            )
            .bind(&self.agent)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
            let last: Option<Message> = last.as_deref().map(decode).transpose()?;
            if pending
                || unknown
                || last.as_ref().is_none_or(|message| {
                    message.role != "assistant"
                        || message.blocks.iter().any(|block| block.toolCall.is_some())
                })
            {
                return Err(Fault::new(
                    "agent.state",
                    "Completed execution needs a confirmed final response and no pending activity",
                ));
            }
            view.resultText = last.map(|message| {
                message
                    .blocks
                    .into_iter()
                    .filter(|block| block.kind == "text")
                    .filter_map(|block| block.text)
                    .collect::<String>()
            });
        }
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(&self.execution)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        view.state = if unknown {
            AgentExecutionState::ReconcileRequired
        } else if stopped {
            AgentExecutionState::Cancelled
        } else {
            requested
        };
        view.updatedAt = now();
        view.error = error.map(|error| error.errorInfo(&self.execution));
        sqlx::query("UPDATE AgentActivities SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE ExecutionId=? AND State='running'")
            .bind(&self.execution).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE ExecutionApprovals SET State='expired' WHERE OwnerKind='agent' AND ExecutionId=? AND Consumed=0 AND State IN ('pending','approved')")
            .bind(&self.execution).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE AgentExecutions SET State=?,Body=?,Epoch=Epoch+1 WHERE Id=?")
            .bind(wire(&view.state)?)
            .bind(encode(&view)?)
            .bind(&self.execution)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        if matches!(
            view.state,
            AgentExecutionState::Completed
                | AgentExecutionState::Failed
                | AgentExecutionState::Cancelled
        ) {
            Budgets::close(&mut transaction, &format!("agent:{}", self.execution)).await?;
        }
        view = executionUsage(&mut transaction, view).await?;
        ValidateDocument("AgentExecution", &json!(view)).map_err(Agents::invalid)?;
        Notifications::publish(&mut transaction, &view).await?;
        notice(
            &mut transaction,
            &self.session,
            "state",
            json!({"agentId":self.agent,"executionId":self.execution,"state":view.state}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
}
