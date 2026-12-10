//! The journal a main Run writes through.
use super::*;

pub(crate) fn parkedTurn(row: SqliteRow) -> Result<ParkedToolTurn> {
    Ok(ParkedToolTurn {
        snapshot: decode(row.get("snapshot"))?,
        calls: decode(row.get("calls"))?,
        waitingCall: row.get("callId"),
    })
}

pub struct StoreJournal {
    pub(crate) store: Store,
    pub(crate) sessionId: String,
    pub(crate) runId: String,
}
#[async_trait]
impl EventSink for StoreJournal {
    fn executionAuthority(&self) -> Option<armillaryCore::gateway::ledger::DispatchAuthority> {
        self.inferenceAuthority().ok()
    }
    async fn emit(&self, kind: &str, payload: Value) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            kind,
            payload,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
#[async_trait]
impl Journal for StoreJournal {
    async fn pendingSummaryProgram(&self) -> Result<Option<armillaryCore::SummaryProgram>> {
        self.summaryProgram().await
    }
    async fn beginSummaryProgram(
        &self,
        program: &armillaryCore::SummaryProgram,
    ) -> Result<armillaryCore::SummaryProgram> {
        self.beginSummary(program).await
    }
    async fn stageSummaryStep(
        &self,
        program: &armillaryCore::SummaryProgram,
        step: &armillaryCore::SummaryStep,
    ) -> Result<armillaryCore::SummaryProgram> {
        self.stageSummary(program, step).await
    }
    async fn commitSummaryStep(
        &self,
        program: &armillaryCore::SummaryProgram,
        output: &armillaryCore::ModelOutput,
    ) -> Result<armillaryCore::SummaryProgram> {
        self.commitSummaryProgress(program, output).await
    }

    async fn selectorSampling(
        &self,
        parent: &armillaryCore::SamplingReservation,
    ) -> Result<armillaryCore::modelResults::selectors::SelectorSampling> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.samplingGuard(&mut transaction, true).await?;
        crate::modelSelectors::sampling::load(
            &mut transaction,
            &self.inferenceAuthority()?.owner,
            parent,
        )
        .await
    }
    async fn pendingSampling(&self) -> Result<Option<armillaryCore::SamplingReservation>> {
        if let Some(remote) = self.pendingRemoteSample().await? {
            return Ok(Some(remote));
        }
        self.pendingCandidateSample().await
    }
    async fn toolCallIds(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT callId FROM calls WHERE runId=?")
            .bind(&self.runId)
            .fetch_all(&self.store.pool)
            .await
            .map_err(database)
    }
    fn inferenceAuthority(&self) -> Result<armillaryCore::gateway::ledger::DispatchAuthority> {
        Ok(armillaryCore::gateway::ledger::DispatchAuthority {
            owner: GatewayCallOwner::Run(GatewayRunOwner {
                kind: "run".into(),
                sessionId: self.sessionId.clone(),
                runId: self.runId.clone(),
                agentExecutionId: None,
            }),
            fence: None,
        })
    }
    async fn inferenceReservation(
        &self,
        reservation: &armillaryCore::SamplingReservation,
    ) -> Result<armillaryCore::gateway::ledger::ExecutionReservation> {
        let account: Option<String> = sqlx::query_scalar("SELECT b.accountId FROM budgetSamples b JOIN agentBudgetAccounts a ON a.id=b.accountId WHERE b.owner=? AND b.id=? AND a.sessionId=? AND b.reservedTokens=?")
            .bind(format!("run:{}",self.runId)).bind(&reservation.id).bind(&self.sessionId).bind(reservation.tokens as i64).fetch_optional(&self.store.pool).await.map_err(database)?;
        Ok(
            armillaryCore::gateway::ledger::ExecutionReservation::Account(
                GatewayExecutionBudgetRef {
                    accountId: account.ok_or_else(|| {
                        Fault::new("gateway.budget", "Journal reservation is absent or changed")
                    })?,
                    reservationId: reservation.id.clone(),
                    reservedOutputTokens: reservation.tokens,
                },
            ),
        )
    }

    async fn budgetState(&self) -> Result<armillaryCore::BudgetState> {
        self.samplingState().await
    }
    async fn reserveSampling(
        &self,
        kind: armillaryCore::SamplingKind,
        tokens: u64,
    ) -> Result<armillaryCore::SamplingReservation> {
        self.reserveSample(kind, tokens, None).await
    }
    async fn reserveSelectedSampling(
        &self,
        kind: armillaryCore::SamplingKind,
        tokens: u64,
        selection: Option<&str>,
    ) -> Result<armillaryCore::SamplingReservation> {
        self.reserveSample(kind, tokens, selection).await
    }
    async fn commitSampling(
        &self,
        reservation: &armillaryCore::SamplingReservation,
        output: &armillaryCore::ModelOutput,
    ) -> Result<()> {
        self.commitSample(reservation, output).await
    }
    async fn freezeSourceMemory(
        &self,
        context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        self.freezeSourceContext(context).await
    }
    async fn freezeMemory(&self, context: &MemoryContext) -> Result<MemoryContext> {
        self.freezeMemoryContext(context).await
    }
    async fn consumeInputs(&self, woke: bool) -> Result<()> {
        self.consumeNextInputs(woke).await
    }
    fn requiresEffectReconciliation(&self, effect: &SideEffect) -> bool {
        *effect != SideEffect::None
    }
    async fn savedCall(&self, call: &ToolCall) -> Result<Option<ToolResult>> {
        self.savedSubmissionOrCall(call).await
    }
    async fn messages(&self) -> Result<Vec<Message>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let messages = compaction::projection(&mut transaction, &self.sessionId).await?;
        transaction.commit().await.map_err(database)?;
        Ok(messages)
    }
    async fn commitCompaction(&self, checkpoint: &ContextCompaction) -> Result<()> {
        self.commitContext(checkpoint, None).await
    }
    async fn reuseCompaction(&self, request: &CompactionReuse) -> Result<()> {
        self.reuseContextCheckpoint(request).await
    }
    async fn beginAutomaticCompaction(&self, attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        self.beginAutomatic(attempt).await
    }
    async fn failAutomaticCompaction(&self, id: &str, error: &Fault) -> Result<()> {
        self.failAutomatic(id, error).await
    }
    async fn commitAutomaticCompaction(
        &self,
        id: &str,
        checkpoint: &ContextCompaction,
    ) -> Result<()> {
        self.commitContext(checkpoint, Some(id)).await
    }
    async fn appendMessage(&self, message: &Message) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        messageTransaction(&mut transaction, &self.sessionId, &self.runId, message).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn transition(&self, state: RunState, error: Option<&Fault>) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        if state == RunState::Interrupted {
            let parked = sqlx::query("UPDATE runApprovalTurns SET needsWorker=1 WHERE runId=? AND runId IN (SELECT runId FROM recoverableApprovalTurns)")
                .bind(&self.runId).execute(&mut **transaction).await.map_err(database)?.rows_affected();
            if parked == 1 {
                transaction.commit().await.map_err(database)?;
                return Ok(());
            }
        }
        let mut state = state;
        if matches!(
            state,
            RunState::Completed
                | RunState::Failed
                | RunState::Cancelled
                | RunState::Interrupted
                | RunState::ReconcileRequired
        ) && (state != RunState::Interrupted
            || !summaryProgram::preserve(&mut transaction, &self.runId).await?)
        {
            summaryProgram::abandon(&mut transaction, &self.runId).await?;
            automaticCompaction::settleRun(&mut transaction, &self.runId).await?;
        }
        // Cancellation/timeout is not proof that an external effect did not happen.
        if matches!(
            state,
            RunState::Failed | RunState::Cancelled | RunState::Interrupted
        ) {
            let unknown: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM unresolvedToolAttempts WHERE ownerKind='run' AND ownerId=?",
            )
            .bind(&self.runId)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            if unknown > 0 {
                state = RunState::ReconcileRequired;
            }
        }
        let error = error.map(|error| error.errorInfo(&self.runId));
        let next = wire(&state)?;
        if matches!(
            state,
            RunState::Failed | RunState::Cancelled | RunState::Interrupted
        ) {
            repairResultsTransaction(&mut transaction, &self.sessionId, &self.runId).await?;
        }
        enterRunState(
            &mut transaction,
            &self.runId,
            &state,
            error.as_ref().map(encode).transpose()?,
        )
        .await?;
        if !matches!(
            state,
            RunState::Queued | RunState::Running | RunState::AwaitingPermission
        ) {
            sqlx::query("DELETE FROM runApprovalTurns WHERE runId=?")
                .bind(&self.runId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query("UPDATE executionApprovals SET state='expired' WHERE ownerKind='run' AND runId=? AND state='pending'")
                .bind(&self.runId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            "run.state",
            json!({"runId":self.runId,"state":next,"error":error}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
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
        let body = preparedBody(call, preview)?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        if let Some(row) =
            sqlx::query("SELECT intent,result,effect FROM calls WHERE runId=? AND callId=?")
                .bind(&self.runId)
                .bind(&call.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if decode::<Value>(&row.get::<String, _>("intent"))? != body
                || row.get::<String, _>("effect") != wire(effect)?
            {
                return Err(Fault::new(
                    "tool.callConflict",
                    "Tool call ID was reused with different arguments or effects",
                ));
            }
            return match row.get::<Option<String>, _>("result") {
                Some(result) => Ok(Some(decode(&result)?)),
                None => Err(Fault::new(
                    "tool.pendingEffect",
                    "Call already has an unresolved intent",
                )),
            };
        }
        crate::runEffects::runCaller(&mut transaction, &self.runId).await?;
        if let Some(row)=sqlx::query("SELECT id,body,state,consumed FROM executionApprovals WHERE ownerKind='run' AND runId=? AND callId=? AND state!='expired'")
            .bind(&self.runId).bind(&call.id).fetch_optional(&mut **transaction).await.map_err(database)? {
            if row.get::<&str,_>("state")!="approved" || row.get::<bool,_>("consumed") || decode::<Value>(row.get("body"))? != body {
                return Err(Fault::new("approval.expired","Dispatch requires the approved preview"));
            }
            sqlx::query("UPDATE executionApprovals SET consumed=1 WHERE id=?").bind(row.get::<String,_>("id")).execute(&mut **transaction).await.map_err(database)?;
        }
        sqlx::query("INSERT INTO calls(runId,callId,intent,effect,capture,dispatchRunId) VALUES(?1,?2,?3,?4,?5,?1)")
            .bind(&self.runId)
            .bind(&call.id)
            .bind(encode(&body)?)
            .bind(wire(effect)?)
            .bind(attributes.capture)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let mut payload = json!({"call":call,"sideEffect":effect});
        if let Some(preview) = preview {
            payload["preview"] = json!(preview);
        }
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            Some(&call.id),
            "tool.intent",
            payload,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(None)
    }
    async fn recordCallResult(&self, result: &ToolResult) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let exists: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE runId=? AND callId=?")
                .bind(&self.runId)
                .bind(&result.callId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if exists != 1 {
            return Err(Fault::new(
                "tool.missingIntent",
                "Result requires a durable call intent",
            ));
        }
        saveResultTransaction(&mut transaction, &self.sessionId, &self.runId, result).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn recordRejection(
        &self,
        call: &ToolCall,
        result: &ToolResult,
        attributes: &ToolAttributes,
    ) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        rejectResultTransaction(
            &mut transaction,
            &self.sessionId,
            &self.runId,
            call,
            result,
            attributes.capture,
        )
        .await?;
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
        finishResultTransaction(&mut transaction, &self.sessionId, &self.runId, result).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn planning(&self) -> Result<bool> {
        Ok(self.store.approvalMode(&self.sessionId).await?.mode
            == armillaryProtocol::ApprovalMode::Plan)
    }
    async fn parkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        let row = sqlx::query("SELECT snapshot,calls,callId FROM runApprovalTurns WHERE runId=?")
            .bind(&self.runId)
            .fetch_optional(&self.store.pool)
            .await
            .map_err(database)?;
        row.map(crate::journal::parkedTurn).transpose()
    }
    async fn approvalForTurn(
        &self,
        context: &armillaryCore::SessionContext,
        calls: &[ToolCall],
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
    ) -> Result<bool> {
        self.waitForApproval(
            Some((context, calls)),
            call,
            preview,
            attributes,
            hook,
            &context.control.cancel,
        )
        .await
    }
    async fn approval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        _attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        self.waitForApproval(None, call, preview, _attributes, hook, cancel)
            .await
    }
    async fn checkpoint(&self, label: &str) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        if matches!(label, "toolsCompleted" | "workflowSubmitted") {
            sqlx::query("DELETE FROM runApprovalTurns WHERE runId=?")
                .bind(&self.runId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        if label == "paused" {
            let changed =
                sqlx::query("UPDATE sessions SET state='paused' WHERE id=? AND state='pausing'")
                    .bind(&self.sessionId)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?
                    .rows_affected();
            if changed > 0 {
                eventTransaction(
                    &mut transaction,
                    &self.sessionId,
                    Some(&self.runId),
                    None,
                    "session.state",
                    json!({"state":"paused"}),
                )
                .await?;
            }
        }
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            "checkpoint.saved",
            json!({"label":label}),
        )
        .await?;
        sqlx::query("INSERT INTO checkpoints(runId,label,sequence,snapshot) SELECT r.id,?,s.seq,r.snapshot FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? ON CONFLICT(runId) DO UPDATE SET label=excluded.label,sequence=excluded.sequence,snapshot=excluded.snapshot")
            .bind(label).bind(&self.runId).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

impl StoreJournal {
    async fn waitForApproval(
        &self,
        turn: Option<(&armillaryCore::SessionContext, &[ToolCall])>,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        _attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let body = preparedBody(call, preview)?;
        let key = loop {
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            if let Some((context, calls)) = turn {
                sqlx::query("INSERT INTO runApprovalTurns(runId,callId,calls,snapshot) VALUES(?,?,?,?) ON CONFLICT(runId) DO UPDATE SET callId=excluded.callId,calls=excluded.calls,snapshot=excluded.snapshot")
                    .bind(&self.runId).bind(&call.id).bind(encode(&calls)?).bind(encode(&context.snapshot)?)
                    .execute(&mut **transaction).await.map_err(database)?;
            }
            let prior = sqlx::query("SELECT id,body,state,hook FROM approvals WHERE runId=? AND callId=? AND state!='expired'").bind(&self.runId).bind(&call.id).fetch_optional(&mut **transaction).await.map_err(database)?;
            let stale = prior.is_some();
            if let Some(row) = prior {
                let key: String = row.get("id");
                let state: String = row.get("state");
                if state == "denied"
                    || (row.get::<String, _>("body") == encode(&body)?
                        && crate::hooks::rowNotice(&row)?.as_ref() == hook)
                {
                    if state == "pending" {
                        enterRunState(
                            &mut transaction,
                            &self.runId,
                            &RunState::AwaitingPermission,
                            None,
                        )
                        .await?;
                    }
                    transaction.commit().await.map_err(database)?;
                    if state == "pending" {
                        break key;
                    }
                    return Ok(state == "approved");
                }
                sqlx::query("UPDATE executionApprovals SET state='expired' WHERE id=?")
                    .bind(key)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
            let key = id();
            // Under the Session's approveAll mode or a permission rule the
            // request is stored as approved and the Run goes on without waiting.
            let request = crate::permissionRules::Request {
                call,
                preview,
                hook,
            };
            if !stale
                && let Some(decider) = crate::approvalModes::automaticDecider(
                    &mut transaction,
                    &self.sessionId,
                    &request,
                )
                .await?
            {
                sqlx::query("INSERT INTO executionApprovals(ownerKind,id,sessionId,runId,callId,body,state,decider,hook) VALUES('run',?,?,?,?,?,'approved',?,?)")
                    .bind(&key).bind(&self.sessionId).bind(&self.runId).bind(&call.id).bind(encode(&body)?).bind(encode(&decider)?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
                let approval = ApprovalView {
                    id: key.clone(),
                    sessionId: self.sessionId.clone(),
                    runId: self.runId.clone(),
                    call: call.clone(),
                    status: "approved".into(),
                    preview: preview.cloned(),
                    workflow: None,
                    decider: Some(decider),
                    hook: hook.cloned(),
                    suggestedRules: None,
                };
                eventTransaction(
                    &mut transaction,
                    &self.sessionId,
                    Some(&self.runId),
                    Some(&call.id),
                    "approval.requested",
                    json!(approval),
                )
                .await?;
                transaction.commit().await.map_err(database)?;
                return Ok(true);
            }
            sqlx::query("INSERT INTO executionApprovals(ownerKind,id,sessionId,runId,callId,body,state,hook) VALUES('run',?,?,?,?,?,'pending',?)")
                .bind(&key).bind(&self.sessionId).bind(&self.runId).bind(&call.id).bind(encode(&body)?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            enterRunState(
                &mut transaction,
                &self.runId,
                &RunState::AwaitingPermission,
                None,
            )
            .await?;
            let approval = ApprovalView {
                id: key.clone(),
                sessionId: self.sessionId.clone(),
                runId: self.runId.clone(),
                call: call.clone(),
                status: "pending".into(),
                preview: preview.cloned(),
                workflow: None,
                decider: None,
                hook: hook.cloned(),
                suggestedRules: request.suggestion("pending"),
            };
            eventTransaction(
                &mut transaction,
                &self.sessionId,
                Some(&self.runId),
                Some(&call.id),
                "approval.requested",
                json!(approval),
            )
            .await?;
            eventTransaction(
                &mut transaction,
                &self.sessionId,
                Some(&self.runId),
                None,
                "run.state",
                json!({"runId":self.runId,"state":"awaitingPermission"}),
            )
            .await?;
            transaction.commit().await.map_err(database)?;
            break key;
        };
        let mut approvals = self.store.subscribe(Topic::Approvals).await?;
        loop {
            let state: String = sqlx::query_scalar("SELECT state FROM approvals WHERE id=?")
                .bind(&key)
                .fetch_one(&self.store.pool)
                .await
                .map_err(database)?;
            if state == "pending" {
                tokio::select! { _ = cancel.cancelled() => return Err(Fault::cancelled()), _ = approvals.changed() => {} }
                continue;
            }
            // An approval expires only when its Run left awaiting_permission
            // without a decision; that Run is no longer this caller's to resume.
            if state == "expired" {
                return Err(Fault::cancelled());
            }
            self.transition(RunState::Running, None).await?;
            return Ok(state == "approved");
        }
    }
}
