use super::*;
#[async_trait]
impl EventSink for StepJournal {
    fn executionAuthority(&self) -> Option<armillaryCore::gateway::ledger::DispatchAuthority> {
        self.inferenceAuthority().ok()
    }
    async fn emit(&self, _kind: &str, _payload: Value) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Journal for StepJournal {
    async fn selectorSampling(
        &self,
        parent: &armillaryCore::SamplingReservation,
    ) -> Result<armillaryCore::modelResults::selectors::SelectorSampling> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        self.guard(&mut transaction).await?;
        crate::modelSelectors::sampling::load(
            &mut transaction,
            &self.gatewayAuthority().owner,
            parent,
        )
        .await
    }
    fn inferenceAuthority(&self) -> Result<armillaryCore::gateway::ledger::DispatchAuthority> {
        Ok(self.gatewayAuthority())
    }
    async fn inferenceReservation(
        &self,
        reservation: &armillaryCore::SamplingReservation,
    ) -> Result<armillaryCore::gateway::ledger::ExecutionReservation> {
        Ok(
            armillaryCore::gateway::ledger::ExecutionReservation::Workflow(
                GatewayWorkflowBudgetRef {
                    sessionId: self.context.session.sessionId.clone(),
                    jobId: self.context.workflowId.clone(),
                    stepId: self.context.stepPath.clone(),
                    reservationId: reservation.id.clone(),
                    reservedOutputTokens: reservation.tokens,
                },
            ),
        )
    }

    async fn sourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        let session = &self.context.session;
        if session.snapshot.recipe.sourceMemory.is_none() {
            return Ok(None);
        }
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        // Reading the already frozen reference does not dispatch work. Preserve
        // attempt fencing, while a concurrent pause is handled at the next safe point.
        self.guard(&mut transaction).await.or_else(|error| {
            if error.code == "workflow.paused" {
                Ok(())
            } else {
                Err(error)
            }
        })?;
        crate::privateMemory::loadContext(
            &mut transaction,
            &session.snapshot,
            &session.sessionId,
            &session.runId,
        )
        .await
    }
    async fn freezeSourceMemory(
        &self,
        context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let session = &self.context.session;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await.map_err(|error| {
            if error.code == "workflow.paused" {
                Fault::new("memory.paused", "Session is paused")
            } else {
                error
            }
        })?;
        armillaryCore::sourceContext::validateContext(
            context,
            &session.snapshot,
            &session.sessionId,
            &session.runId,
        )?;
        let body: Option<String> = sqlx::query_scalar(
            "SELECT body FROM workflowMessages WHERE jobId=? AND stepPath=? AND id=?",
        )
        .bind(&self.context.workflowId)
        .bind(&self.context.stepPath)
        .bind(&context.queryMessageId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        let message = decode(body.as_deref().ok_or_else(|| {
            Fault::new(
                "memory.contextQuery",
                "Query input is outside this workflow step",
            )
        })?)?;
        let saved = crate::privateMemory::freezeContext(
            &mut transaction,
            &session.snapshot,
            &session.workspaceId,
            context,
            message,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(saved)
    }
    fn requiresEffectReconciliation(&self, effect: &SideEffect) -> bool {
        *effect != SideEffect::None
    }
    async fn messages(&self) -> Result<Vec<Message>> {
        transcript(
            &self.store.pool,
            &self.context.workflowId,
            &self.context.stepPath,
        )
        .await
    }
    async fn appendMessage(&self, message: &Message) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.recordMessage(&mut transaction, message).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn transition(&self, _state: RunState, _error: Option<&Fault>) -> Result<()> {
        Err(Fault::new(
            "workflow.parentState",
            "A node cannot transition its parent Run",
        ))
    }
    async fn savedCall(&self, call: &ToolCall) -> Result<Option<ToolResult>> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let scope = self.scope();
        let row = scope.row(&mut transaction, "tool", &call.id).await?;
        row.as_ref()
            .map(|row| scope.knownResult(row, call))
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
        let body = preparedBody(call, preview)?;
        armillaryCore::workflow::bounded(&body)?;
        if *effect != SideEffect::None && preview.is_none() {
            return Err(Fault::new(
                "workflow.preview",
                "Effect tool requires a preview",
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
                if error.code == "workflow.paused" {
                    continue;
                }
                return Err(error);
            }
            if let Some(result) = self
                .ensureCall(&mut transaction, call, attributes.capture)
                .await?
            {
                return Ok(Some(result));
            }
            crate::runEffects::runCaller(&mut transaction, &self.context.session.runId).await?;
            let row=sqlx::query("SELECT dispatched,state,approvalId FROM workflowActivities WHERE jobId=? AND stepPath=? AND kind='tool' AND id=?").bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).fetch_one(&mut **transaction).await.map_err(database)?;
            if row.get::<i64, _>("dispatched") != 0 && row.get::<String, _>("state") == "running" {
                return Err(Fault::new("workflow.busy", "Tool call is already running"));
            }
            if attributes.gatesDelegatedEffect(effect)
                || self
                    .context
                    .session
                    .snapshot
                    .recipe
                    .permissions
                    .requireApproval
                    .contains(&call.name)
            {
                let key = row.get::<Option<String>, _>("approvalId").ok_or_else(|| {
                    Fault::new("approval.required", "Workflow call requires approval")
                })?;
                let changed=sqlx::query("UPDATE executionApprovals SET consumed=1 WHERE ownerKind='workflow' AND id=? AND jobId=? AND stepPath=? AND attempt=? AND callId=? AND body=? AND state='approved' AND consumed=0").bind(key).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(self.context.attempt as i64).bind(&call.id).bind(encode(&body)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
                if changed != 1 {
                    return Err(Fault::new(
                        "approval.expired",
                        "Matching live approval is required before dispatch",
                    ));
                }
            }
            sqlx::query("UPDATE workflowActivities SET sideEffect=?,preview=?,dispatched=1,state='running',attempt=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE jobId=? AND stepPath=? AND kind='tool' AND id=?").bind(wire(effect)?).bind(preview.map(encode).transpose()?).bind(self.context.attempt as i64).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            self.notice(&mut transaction, "tool", &call.id).await?;
            transaction.commit().await.map_err(database)?;
            return Ok(None);
        }
    }
    async fn recordCallResult(&self, result: &ToolResult) -> Result<()> {
        armillaryCore::workflow::bounded(&json!(result))?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.saveResult(&mut transaction, result).await?;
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
        self.ensureCall(&mut transaction, call, attributes.capture)
            .await?;
        self.saveResult(&mut transaction, result).await?;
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
        self.saveResult(&mut transaction, result).await?;
        let message = Message {
            native: None,
            skill: None,
            source: None,
            id: format!("tool:{}", digest(result.callId.as_bytes())),
            role: "tool".into(),
            blocks: vec![ContentBlock {
                kind: "toolResult".into(),
                text: None,
                toolCall: None,
                toolResult: Some(result.clone()),
                artifact: None,
                nativeTool: None,
            }],
        };
        self.recordMessage(&mut transaction, &message).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    async fn approval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        self.requestApproval(call, preview, attributes, hook, cancel)
            .await
    }
    async fn checkpoint(&self, _label: &str) -> Result<()> {
        self.ready().await
    }
}
impl StepJournal {
    async fn saveResult(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        result: &ToolResult,
    ) -> Result<()> {
        if self.scope().saveResult(transaction, result).await? {
            self.notice(transaction, "tool", &result.callId).await?;
        }
        Ok(())
    }
    pub(super) async fn ensureCall(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        call: &ToolCall,
        capture: bool,
    ) -> Result<Option<ToolResult>> {
        self.scope()
            .ensureCall(transaction, call, self.context.attempt, capture)
            .await
    }
}
