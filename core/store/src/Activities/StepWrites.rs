use super::*;
#[async_trait]
impl EventSink for StepJournal {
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
impl CheckpointJournal for StepJournal {
    async fn Checkpoint(&self, _Label: &str) -> Result<()> {
        self.Ready().await
    }
}

#[async_trait]
impl InferenceJournal for StepJournal {
    fn InferenceAuthority(
        &self,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        Ok(self.GatewayAuthority())
    }
    async fn InferenceReservation(
        &self,
        Reservation: &ArmillaryServerPorts::SamplingReservation,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation> {
        Ok(
            ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation::Workflow(
                GatewayWorkflowBudgetRef {
                    SessionId: self.Context.Session.SessionId.clone(),
                    JobId: self.Context.WorkflowId.clone(),
                    StepId: self.Context.StepPath.clone(),
                    ReservationId: Reservation.Id.clone(),
                    ReservedOutputTokens: Reservation.Tokens,
                },
            ),
        )
    }
    async fn SelectorSampling(
        &self,
        Parent: &ArmillaryServerPorts::SamplingReservation,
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
impl TranscriptJournal for StepJournal {
    async fn Messages(&self) -> Result<Vec<Message>> {
        Transcript(
            &self.Store.Pool,
            &self.Context.WorkflowId,
            &self.Context.StepPath,
        )
        .await
    }
    async fn AppendMessage(&self, Message: &Message) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.RecordMessage(&mut Transaction, Message).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl ContextJournal for StepJournal {
    async fn SourceMemoryContext(&self) -> Result<Option<SourceMemoryContext>> {
        let Session = &self.Context.Session;
        if Session.Snapshot.Recipe.SourceMemory.is_none() {
            return Ok(None);
        }
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        // Reading the already frozen reference does not dispatch work. Preserve
        // attempt fencing, while a concurrent pause is handled at the next safe point.
        self.Guard(&mut Transaction).await.or_else(|Error| {
            if Error.Code == "Workflow.Paused" {
                Ok(())
            } else {
                Err(Error)
            }
        })?;
        crate::PrivateMemory::LoadContext(
            &mut Transaction,
            &Session.Snapshot,
            &Session.SessionId,
            &Session.RunId,
        )
        .await
    }
    async fn FreezeSourceMemory(
        &self,
        Context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let Session = &self.Context.Session;
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await.map_err(|Error| {
            if Error.Code == "Workflow.Paused" {
                Fault::New("Memory.Paused", "Session is paused")
            } else {
                Error
            }
        })?;
        ArmillaryServerPorts::SourceContext::ValidateContext(
            Context,
            &Session.Snapshot,
            &Session.SessionId,
            &Session.RunId,
        )?;
        let Body: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? AND Id=?",
        )
        .bind(&self.Context.WorkflowId)
        .bind(&self.Context.StepPath)
        .bind(&Context.QueryMessageId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Message = Decode(Body.as_deref().ok_or_else(|| {
            Fault::New(
                "Memory.ContextQuery",
                "Query input is outside this workflow step",
            )
        })?)?;
        let Saved = crate::PrivateMemory::FreezeContext(
            &mut Transaction,
            &Session.Snapshot,
            &Session.WorkspaceId,
            Context,
            Message,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Saved)
    }
}

#[async_trait]
impl ApprovalJournal for StepJournal {
    async fn Approval(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Hook: Option<&HookNotice>,
        Cancel: &CancellationToken,
    ) -> Result<bool> {
        self.RequestApproval(Call, Preview, Attributes, Hook, Cancel)
            .await
    }
}

#[async_trait]
impl ToolJournal for StepJournal {
    fn RequiresEffectReconciliation(&self, Effect: &SideEffect) -> bool {
        *Effect != SideEffect::None
    }
    async fn SavedCall(&self, Call: &ToolCall) -> Result<Option<ToolResult>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Scope = self.Scope();
        let Row = Scope.Row(&mut Transaction, "Tool", &Call.Id).await?;
        Row.as_ref()
            .map(|Row| Scope.KnownResult(Row, Call))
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
        let Body = PreparedBody(Call, Preview)?;
        ArmillaryServerPorts::Workflow::Bounded(&Body)?;
        if *Effect != SideEffect::None && Preview.is_none() {
            return Err(Fault::New(
                "Workflow.Preview",
                "Effect tool requires a preview",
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
                if Error.Code == "Workflow.Paused" {
                    continue;
                }
                return Err(Error);
            }
            if let Some(Result) = self
                .EnsureCall(&mut Transaction, Call, Attributes.Capture)
                .await?
            {
                return Ok(Some(Result));
            }
            crate::RunEffects::RunCaller(&mut Transaction, &self.Context.Session.RunId).await?;
            let Row=sqlx::query("SELECT Dispatched,State,ApprovalId FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Kind='Tool' AND Id=?").bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(&Call.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Row.get::<i64, _>("Dispatched") != 0 && Row.get::<String, _>("State") == "Running" {
                return Err(Fault::New("Workflow.Busy", "Tool call is already running"));
            }
            if Attributes.GatesDelegatedEffect(Effect)
                || self
                    .Context
                    .Session
                    .Snapshot
                    .Recipe
                    .Permissions
                    .RequireApproval
                    .contains(&Call.Name)
            {
                let Key = Row.get::<Option<String>, _>("ApprovalId").ok_or_else(|| {
                    Fault::New("Approval.Required", "Workflow call requires approval")
                })?;
                let Changed=sqlx::query("UPDATE ExecutionApprovals SET Consumed=1 WHERE OwnerKind='Workflow' AND Id=? AND JobId=? AND StepPath=? AND Attempt=? AND CallId=? AND Body=? AND State='Approved' AND Consumed=0").bind(Key).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(self.Context.Attempt as i64).bind(&Call.Id).bind(Encode(&Body)?).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
                if Changed != 1 {
                    return Err(Fault::New(
                        "Approval.Expired",
                        "Matching live approval is required before dispatch",
                    ));
                }
            }
            sqlx::query("UPDATE WorkflowActivities SET SideEffect=?,Preview=?,Dispatched=1,State='Running',Attempt=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Kind='Tool' AND Id=?").bind(Wire(Effect)?).bind(Preview.map(Encode).transpose()?).bind(self.Context.Attempt as i64).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(&Call.Id).execute(&mut **Transaction).await.map_err(Database)?;
            self.Notice(&mut Transaction, "Tool", &Call.Id).await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(None);
        }
    }
    async fn RecordCallResult(&self, Result: &ToolResult) -> Result<()> {
        ArmillaryServerPorts::Workflow::Bounded(&json!(Result))?;
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.SaveResult(&mut Transaction, Result).await?;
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
        self.EnsureCall(&mut Transaction, Call, Attributes.Capture)
            .await?;
        self.SaveResult(&mut Transaction, Result).await?;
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
        self.SaveResult(&mut Transaction, Result).await?;
        let Message = Message {
            Native: None,
            Skill: None,
            Source: None,
            Id: format!("tool:{}", Digest(Result.CallId.as_bytes())),
            Role: "Tool".into(),
            Blocks: vec![ContentBlock {
                Kind: "ToolResult".into(),
                Text: None,
                ToolCall: None,
                ToolResult: Some(Result.clone()),
                Artifact: None,
                NativeTool: None,
            }],
        };
        self.RecordMessage(&mut Transaction, &Message).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

impl StepJournal {
    async fn SaveResult(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Result: &ToolResult,
    ) -> Result<()> {
        if self.Scope().SaveResult(Transaction, Result).await? {
            self.Notice(Transaction, "Tool", &Result.CallId).await?;
        }
        Ok(())
    }
    pub(super) async fn EnsureCall(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Call: &ToolCall,
        Capture: bool,
    ) -> Result<Option<ToolResult>> {
        self.Scope()
            .EnsureCall(Transaction, Call, self.Context.Attempt, Capture)
            .await
    }
}
