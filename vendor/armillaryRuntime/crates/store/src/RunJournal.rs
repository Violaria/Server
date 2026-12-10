//! The journal a main Run writes through.
use super::*;

pub(crate) fn parkedTurn(row: SqliteRow) -> Result<ParkedToolTurn> {
    Ok(ParkedToolTurn {
        snapshot: decode(row.get("Snapshot"))?,
        calls: decode(row.get("Calls"))?,
        waitingCall: row.get("CallId"),
    })
}

pub struct StoreJournal {
    pub(crate) store: Store,
    pub(crate) sessionId: String,
    pub(crate) runId: String,
}
#[async_trait]
impl EventSink for StoreJournal {
    fn executionAuthority(&self) -> Option<ArmillaryCore::Gateway::Ledger::DispatchAuthority> {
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
    async fn pendingSummaryProgram(&self) -> Result<Option<ArmillaryCore::SummaryProgram>> {
        self.RecoverActiveSummary().await
    }
    async fn beginSummaryProgram(
        &self,
        program: &ArmillaryCore::SummaryProgram,
    ) -> Result<ArmillaryCore::SummaryProgram> {
        self.beginSummary(program).await
    }
    async fn stageSummaryStep(
        &self,
        program: &ArmillaryCore::SummaryProgram,
        step: &ArmillaryCore::SummaryStep,
    ) -> Result<ArmillaryCore::SummaryProgram> {
        self.stageSummary(program, step).await
    }
    async fn commitSummaryStep(
        &self,
        program: &ArmillaryCore::SummaryProgram,
        output: &ArmillaryCore::ModelOutput,
    ) -> Result<ArmillaryCore::SummaryProgram> {
        self.commitSummaryProgress(program, output).await
    }

    async fn selectorSampling(
        &self,
        parent: &ArmillaryCore::SamplingReservation,
    ) -> Result<ArmillaryCore::ModelResults::Selectors::SelectorSampling> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.samplingGuard(&mut transaction, true).await?;
        crate::ModelSelectors::Sampling::load(
            &mut transaction,
            &self.inferenceAuthority()?.owner,
            parent,
        )
        .await
    }
    async fn pendingSampling(&self) -> Result<Option<ArmillaryCore::SamplingReservation>> {
        if let Some(remote) = self.pendingRemoteSample().await? {
            return Ok(Some(remote));
        }
        self.pendingCandidateSample().await
    }
    async fn toolCallIds(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT CallId FROM Calls WHERE RunId=?")
            .bind(&self.runId)
            .fetch_all(&self.store.pool)
            .await
            .map_err(database)
    }
    fn inferenceAuthority(&self) -> Result<ArmillaryCore::Gateway::Ledger::DispatchAuthority> {
        Ok(ArmillaryCore::Gateway::Ledger::DispatchAuthority {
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
        reservation: &ArmillaryCore::SamplingReservation,
    ) -> Result<ArmillaryCore::Gateway::Ledger::ExecutionReservation> {
        let account: Option<String> = sqlx::query_scalar("SELECT b.AccountId FROM BudgetSamples b JOIN AgentBudgetAccounts a ON a.Id=b.AccountId WHERE b.Owner=? AND b.Id=? AND a.SessionId=? AND b.ReservedTokens=?")
            .bind(format!("run:{}",self.runId)).bind(&reservation.id).bind(&self.sessionId).bind(reservation.tokens as i64).fetch_optional(&self.store.pool).await.map_err(database)?;
        Ok(
            ArmillaryCore::Gateway::Ledger::ExecutionReservation::Account(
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

    async fn budgetState(&self) -> Result<ArmillaryCore::BudgetState> {
        self.samplingState().await
    }
    async fn reserveSampling(
        &self,
        kind: ArmillaryCore::SamplingKind,
        tokens: u64,
    ) -> Result<ArmillaryCore::SamplingReservation> {
        self.reserveSample(kind, tokens, None).await
    }
    async fn reserveSelectedSampling(
        &self,
        kind: ArmillaryCore::SamplingKind,
        tokens: u64,
        selection: Option<&str>,
    ) -> Result<ArmillaryCore::SamplingReservation> {
        self.reserveSample(kind, tokens, selection).await
    }
    async fn commitSampling(
        &self,
        reservation: &ArmillaryCore::SamplingReservation,
        output: &ArmillaryCore::ModelOutput,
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
        let messages = Compaction::projection(&mut transaction, &self.sessionId).await?;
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
            let parked = sqlx::query("UPDATE RunApprovalTurns SET NeedsWorker=1 WHERE RunId=? AND RunId IN (SELECT RunId FROM RecoverableApprovalTurns)")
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
            || !SummaryJournal::preserve(&mut transaction, &self.runId).await?)
        {
            SummaryJournal::abandon(&mut transaction, &self.runId).await?;
            AutomaticCompaction::settleRun(&mut transaction, &self.runId).await?;
        }
        // Cancellation/timeout is not proof that an external effect did not happen.
        if matches!(
            state,
            RunState::Failed | RunState::Cancelled | RunState::Interrupted
        ) {
            let unknown: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='run' AND OwnerId=?",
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
            sqlx::query("DELETE FROM RunApprovalTurns WHERE RunId=?")
                .bind(&self.runId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query("UPDATE ExecutionApprovals SET State='expired' WHERE OwnerKind='run' AND RunId=? AND State='pending'")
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
            sqlx::query("SELECT Intent,Result,Effect FROM Calls WHERE RunId=? AND CallId=?")
                .bind(&self.runId)
                .bind(&call.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if decode::<Value>(&row.get::<String, _>("Intent"))? != body
                || row.get::<String, _>("Effect") != wire(effect)?
            {
                return Err(Fault::new(
                    "tool.callConflict",
                    "Tool call ID was reused with different arguments or effects",
                ));
            }
            return match row.get::<Option<String>, _>("Result") {
                Some(result) => Ok(Some(decode(&result)?)),
                None => Err(Fault::new(
                    "tool.pendingEffect",
                    "Call already has an unresolved intent",
                )),
            };
        }
        crate::RunEffects::runCaller(&mut transaction, &self.runId).await?;
        if let Some(row)=sqlx::query("SELECT Id,Body,State,Consumed FROM ExecutionApprovals WHERE OwnerKind='run' AND RunId=? AND CallId=? AND State!='expired'")
            .bind(&self.runId).bind(&call.id).fetch_optional(&mut **transaction).await.map_err(database)? {
            if row.get::<&str,_>("State")!="approved" || row.get::<bool,_>("Consumed") || decode::<Value>(row.get("Body"))? != body {
                return Err(Fault::new("approval.expired","Dispatch requires the approved preview"));
            }
            sqlx::query("UPDATE ExecutionApprovals SET Consumed=1 WHERE Id=?").bind(row.get::<String,_>("Id")).execute(&mut **transaction).await.map_err(database)?;
        }
        sqlx::query("INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture,DispatchRunId) VALUES(?1,?2,?3,?4,?5,?1)")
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
            sqlx::query_scalar("SELECT COUNT(*) FROM Calls WHERE RunId=? AND CallId=?")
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
    async fn judges(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        hook: Option<&HookNotice>,
    ) -> Result<bool> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        // A call already put to a person stays with the person.
        let asked: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Approvals WHERE RunId=? AND CallId=?)")
                .bind(&self.runId)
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
            && crate::ApprovalModes::judges(&mut transaction, &self.sessionId, &request).await?)
    }
    async fn planning(&self) -> Result<bool> {
        Ok(self.store.approvalMode(&self.sessionId).await?.mode
            == ArmillaryProtocol::ApprovalMode::Plan)
    }
    async fn parkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        let row = sqlx::query("SELECT Snapshot,Calls,CallId FROM RunApprovalTurns WHERE RunId=?")
            .bind(&self.runId)
            .fetch_optional(&self.store.pool)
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
        _attributes: &ToolAttributes,
        notes: ArmillaryCore::ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.waitForApproval(
            Some((context, calls)),
            call,
            preview,
            notes,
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
        let notes = ArmillaryCore::ApprovalNotes {
            hook,
            judgment: None,
        };
        self.waitForApproval(None, call, preview, notes, cancel)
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
            sqlx::query("DELETE FROM RunApprovalTurns WHERE RunId=?")
                .bind(&self.runId)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        if label == "paused" {
            let changed =
                sqlx::query("UPDATE Sessions SET State='paused' WHERE Id=? AND State='pausing'")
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
        sqlx::query("INSERT INTO Checkpoints(RunId,Label,Sequence,Snapshot) SELECT r.Id,?,s.Seq,r.Snapshot FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? ON CONFLICT(RunId) DO UPDATE SET Label=excluded.Label,Sequence=excluded.Sequence,Snapshot=excluded.Snapshot")
            .bind(label).bind(&self.runId).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

impl StoreJournal {
    async fn waitForApproval(
        &self,
        turn: Option<(&ArmillaryCore::SessionContext, &[ToolCall])>,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        notes: ArmillaryCore::ApprovalNotes<'_>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let hook = notes.hook;
        let body = preparedBody(call, preview)?;
        let key = loop {
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            if let Some((context, calls)) = turn {
                sqlx::query("INSERT INTO RunApprovalTurns(RunId,CallId,Calls,Snapshot) VALUES(?,?,?,?) ON CONFLICT(RunId) DO UPDATE SET CallId=excluded.CallId,Calls=excluded.Calls,Snapshot=excluded.Snapshot")
                    .bind(&self.runId).bind(&call.id).bind(encode(&calls)?).bind(encode(&context.snapshot)?)
                    .execute(&mut **transaction).await.map_err(database)?;
            }
            let prior = sqlx::query("SELECT Id,Body,State,Hook FROM Approvals WHERE RunId=? AND CallId=? AND State!='expired'").bind(&self.runId).bind(&call.id).fetch_optional(&mut **transaction).await.map_err(database)?;
            let stale = prior.is_some();
            if let Some(row) = prior {
                let key: String = row.get("Id");
                let state: String = row.get("State");
                if state == "denied"
                    || (row.get::<String, _>("Body") == encode(&body)?
                        && crate::Hooks::rowNotice(&row)?.as_ref() == hook)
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
                sqlx::query("UPDATE ExecutionApprovals SET State='expired' WHERE Id=?")
                    .bind(key)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
            let key = id();
            // A request the mode, a permission rule or a judgment approves is
            // stored as approved and the Run goes on without waiting.
            let request = crate::PermissionRules::Request {
                call,
                preview,
                hook,
            };
            let raised = crate::ApprovalModes::raised(
                &mut transaction,
                &self.sessionId,
                &request,
                notes.judgment,
                stale,
            )
            .await?;
            let decider = raised.decider.as_ref().map(encode).transpose()?;
            if raised.approved {
                sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State,Decider,Hook) VALUES('run',?,?,?,?,?,'approved',?,?)")
                    .bind(&key).bind(&self.sessionId).bind(&self.runId).bind(&call.id).bind(encode(&body)?).bind(decider).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
                let approval = ApprovalView {
                    id: key.clone(),
                    sessionId: self.sessionId.clone(),
                    runId: self.runId.clone(),
                    call: call.clone(),
                    status: "approved".into(),
                    preview: preview.cloned(),
                    workflow: None,
                    decider: raised.decider,
                    judgment: None,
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
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State,Decider,Hook) VALUES('run',?,?,?,?,?,'pending',?,?)")
                .bind(&key).bind(&self.sessionId).bind(&self.runId).bind(&call.id).bind(encode(&body)?).bind(decider).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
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
                judgment: raised.shown().1,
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
            let state: String = sqlx::query_scalar("SELECT State FROM Approvals WHERE Id=?")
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
