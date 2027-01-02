//! The journal a main Run writes through.
use super::*;
use ArmillaryServerPorts::RunJournal as _;

pub(crate) fn ParkedTurn(Row: SqliteRow) -> Result<ParkedToolTurn> {
    Ok(ParkedToolTurn {
        Snapshot: Decode(Row.get("Snapshot"))?,
        Calls: Decode(Row.get("Calls"))?,
        WaitingCall: Row.get("CallId"),
    })
}

pub struct StoreJournal {
    pub(crate) Store: Store,
    pub(crate) SessionId: String,
    pub(crate) RunId: String,
}
#[async_trait]
impl EventSink for StoreJournal {
    fn ExecutionAuthority(
        &self,
    ) -> Option<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        self.InferenceAuthority().ok()
    }
    async fn Emit(&self, Kind: &str, Payload: Value) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            Kind,
            Payload,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl CheckpointJournal for StoreJournal {
    async fn Checkpoint(&self, Label: &str) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        if matches!(Label, "ToolsCompleted" | "WorkflowSubmitted") {
            sqlx::query("DELETE FROM RunApprovalTurns WHERE RunId=?")
                .bind(&self.RunId)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        if Label == "Paused" {
            let Changed =
                sqlx::query("UPDATE Sessions SET State='Paused' WHERE Id=? AND State='Pausing'")
                    .bind(&self.SessionId)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?
                    .rows_affected();
            if Changed > 0 {
                EventTransaction(
                    &mut Transaction,
                    &self.SessionId,
                    Some(&self.RunId),
                    None,
                    "Session.State",
                    json!({"State":"Paused"}),
                )
                .await?;
            }
        }
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            "Checkpoint.Saved",
            json!({"Label":Label}),
        )
        .await?;
        sqlx::query("INSERT INTO Checkpoints(RunId,Label,Sequence,Snapshot) SELECT r.Id,?,s.Seq,r.Snapshot FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? ON CONFLICT(RunId) DO UPDATE SET Label=excluded.Label,Sequence=excluded.Sequence,Snapshot=excluded.Snapshot")
            .bind(Label).bind(&self.RunId).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl InferenceJournal for StoreJournal {
    fn InferenceAuthority(
        &self,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        Ok(ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Run(GatewayRunOwner {
                Kind: "Run".into(),
                SessionId: self.SessionId.clone(),
                RunId: self.RunId.clone(),
                AgentExecutionId: None,
            }),
            Fence: None,
        })
    }
    async fn InferenceReservation(
        &self,
        Reservation: &ArmillaryServerPorts::SamplingReservation,
    ) -> Result<ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation> {
        let Account: Option<String> = sqlx::query_scalar("SELECT b.AccountId FROM BudgetSamples b JOIN AgentBudgetAccounts a ON a.Id=b.AccountId WHERE b.Owner=? AND b.Id=? AND a.SessionId=? AND b.ReservedTokens=?")
            .bind(format!("run:{}",self.RunId)).bind(&Reservation.Id).bind(&self.SessionId).bind(Reservation.Tokens as i64).fetch_optional(&self.Store.Pool).await.map_err(Database)?;
        Ok(
            ArmillaryServerPorts::Gateway::Ledger::ExecutionReservation::Account(
                GatewayExecutionBudgetRef {
                    AccountId: Account.ok_or_else(|| {
                        Fault::New("Gateway.Budget", "Journal reservation is absent or changed")
                    })?,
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
        self.SamplingGuard(&mut Transaction, true).await?;
        crate::ModelSelectors::Sampling::Load(
            &mut Transaction,
            &self.InferenceAuthority()?.Owner,
            Parent,
        )
        .await
    }
}

#[async_trait]
impl TranscriptJournal for StoreJournal {
    async fn Messages(&self) -> Result<Vec<Message>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Messages = Compaction::Projection(&mut Transaction, &self.SessionId).await?;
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
        MessageTransaction(&mut Transaction, &self.SessionId, &self.RunId, Message).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn ConsumeInputs(&self, Woke: bool) -> Result<()> {
        self.ConsumeNextInputs(Woke).await
    }
}

#[async_trait]
impl ContextJournal for StoreJournal {
    async fn RunStart(&self) -> Result<ArmillaryServerPorts::RunStart> {
        let First: Option<String> =
            sqlx::query_scalar("SELECT Id FROM Messages WHERE RunId=? ORDER BY Ordinal LIMIT 1")
                .bind(&self.RunId)
                .fetch_optional(&self.Store.Pool)
                .await
                .map_err(Database)?;
        Ok(First.map_or(
            ArmillaryServerPorts::RunStart::End,
            ArmillaryServerPorts::RunStart::Message,
        ))
    }
    async fn EarlierRuns(&self) -> Result<Vec<ArmillaryServerPorts::EarlierRun>> {
        let Rows = sqlx::query("SELECT r.Id,r.Snapshot,(SELECT m.Id FROM Messages m WHERE m.RunId=r.Id ORDER BY m.Ordinal LIMIT 1) AS Start FROM Runs r WHERE r.SessionId=? AND r.Id<>? AND json_extract(r.Snapshot,'$.SourceMemoryContext') IS NOT NULL")
            .bind(&self.SessionId)
            .bind(&self.RunId)
            .fetch_all(&self.Store.Pool)
            .await
            .map_err(Database)?;
        Rows.into_iter()
            .filter_map(|Row| {
                let Start: Option<String> = Row.get("Start");
                Some((Row, Start?))
            })
            .map(|(Row, Start)| {
                Ok(ArmillaryServerPorts::EarlierRun {
                    RunId: Row.get("Id"),
                    Start,
                    Snapshot: Decode(Row.get("Snapshot"))?,
                })
            })
            .collect()
    }
    async fn FreezeSourceMemory(
        &self,
        Context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        self.FreezeSourceContext(Context).await
    }
}

#[async_trait]
impl SamplingJournal for StoreJournal {
    async fn BudgetState(&self) -> Result<ArmillaryServerPorts::BudgetState> {
        self.SamplingState().await
    }
    async fn ReserveSampling(
        &self,
        Kind: ArmillaryServerPorts::SamplingKind,
        Tokens: u64,
    ) -> Result<ArmillaryServerPorts::SamplingReservation> {
        self.ReserveSample(Kind, Tokens, None).await
    }
    async fn ReserveSelectedSampling(
        &self,
        Kind: ArmillaryServerPorts::SamplingKind,
        Tokens: u64,
        Selection: Option<&str>,
    ) -> Result<ArmillaryServerPorts::SamplingReservation> {
        self.ReserveSample(Kind, Tokens, Selection).await
    }
    async fn CommitSampling(
        &self,
        Reservation: &ArmillaryServerPorts::SamplingReservation,
        Output: &ArmillaryServerPorts::ModelOutput,
    ) -> Result<()> {
        self.CommitSample(Reservation, Output).await
    }
}

#[async_trait]
impl ApprovalJournal for StoreJournal {
    async fn Planning(&self) -> Result<bool> {
        Ok(self.Store.ApprovalMode(&self.SessionId).await?.Mode
            == ArmillaryProtocol::ApprovalMode::Plan)
    }
    async fn JudgmentSampling(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Hook: Option<&HookNotice>,
    ) -> Result<Option<&dyn SamplingJournal>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        // A call already put to a person stays with the person.
        let Asked: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Approvals WHERE RunId=? AND CallId=?)")
                .bind(&self.RunId)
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
            && crate::ApprovalModes::Judges(&mut Transaction, &self.SessionId, &Request).await?)
            .then_some(self))
    }
    async fn ParkedToolTurn(&self) -> Result<Option<ParkedToolTurn>> {
        let Row = sqlx::query("SELECT Snapshot,Calls,CallId FROM RunApprovalTurns WHERE RunId=?")
            .bind(&self.RunId)
            .fetch_optional(&self.Store.Pool)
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
        _Attributes: &ToolAttributes,
        Notes: ArmillaryServerPorts::ApprovalNotes<'_>,
    ) -> Result<bool> {
        self.WaitForApproval(
            Some((Context, Calls)),
            Call,
            Preview,
            Notes,
            &Context.Control.Cancel,
        )
        .await
    }
    async fn Approval(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        _Attributes: &ToolAttributes,
        Hook: Option<&HookNotice>,
        Cancel: &CancellationToken,
    ) -> Result<bool> {
        let Notes = ArmillaryServerPorts::ApprovalNotes {
            Hook,
            Judgment: None,
        };
        self.WaitForApproval(None, Call, Preview, Notes, Cancel)
            .await
    }
}

#[async_trait]
impl ToolJournal for StoreJournal {
    async fn ToolCallIds(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT CallId FROM Calls WHERE RunId=?")
            .bind(&self.RunId)
            .fetch_all(&self.Store.Pool)
            .await
            .map_err(Database)
    }
    fn RequiresEffectReconciliation(&self, Effect: &SideEffect) -> bool {
        *Effect != SideEffect::None
    }
    async fn SavedCall(&self, Call: &ToolCall) -> Result<Option<ToolResult>> {
        self.SavedSubmissionOrCall(Call).await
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
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        if let Some(Row) =
            sqlx::query("SELECT Intent,Result,Effect FROM Calls WHERE RunId=? AND CallId=?")
                .bind(&self.RunId)
                .bind(&Call.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Decode::<Value>(&Row.get::<String, _>("Intent"))? != Body
                || Row.get::<String, _>("Effect") != Wire(Effect)?
            {
                return Err(Fault::New(
                    "Tool.CallConflict",
                    "Tool call ID was reused with different arguments or effects",
                ));
            }
            return match Row.get::<Option<String>, _>("Result") {
                Some(Result) => Ok(Some(Decode(&Result)?)),
                None => Err(Fault::New(
                    "Tool.PendingEffect",
                    "Call already has an unresolved intent",
                )),
            };
        }
        crate::RunEffects::RunCaller(&mut Transaction, &self.RunId).await?;
        if let Some(Row)=sqlx::query("SELECT Id,Body,State,Consumed FROM ExecutionApprovals WHERE OwnerKind='Run' AND RunId=? AND CallId=? AND State!='Expired'")
            .bind(&self.RunId).bind(&Call.Id).fetch_optional(&mut **Transaction).await.map_err(Database)? {
            if Row.get::<&str,_>("State")!="Approved" || Row.get::<bool,_>("Consumed") || Decode::<Value>(Row.get("Body"))? != Body {
                return Err(Fault::New("Approval.Expired","Dispatch requires the approved preview"));
            }
            sqlx::query("UPDATE ExecutionApprovals SET Consumed=1 WHERE Id=?").bind(Row.get::<String,_>("Id")).execute(&mut **Transaction).await.map_err(Database)?;
        }
        sqlx::query("INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture,DispatchRunId) VALUES(?1,?2,?3,?4,?5,?1)")
            .bind(&self.RunId)
            .bind(&Call.Id)
            .bind(Encode(&Body)?)
            .bind(Wire(Effect)?)
            .bind(Attributes.Capture)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let mut Payload = json!({"Call":Call,"SideEffect":Effect});
        if let Some(Preview) = Preview {
            Payload["Preview"] = json!(Preview);
        }
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            Some(&Call.Id),
            "Tool.Intent",
            Payload,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(None)
    }
    async fn RecordCallResult(&self, Result: &ToolResult) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Exists: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM Calls WHERE RunId=? AND CallId=?")
                .bind(&self.RunId)
                .bind(&Result.CallId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Exists != 1 {
            return Err(Fault::New(
                "Tool.MissingIntent",
                "Result requires a durable call intent",
            ));
        }
        SaveResultTransaction(&mut Transaction, &self.SessionId, &self.RunId, Result).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn RecordRejection(
        &self,
        Call: &ToolCall,
        Result: &ToolResult,
        Attributes: &ToolAttributes,
    ) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        RejectResultTransaction(
            &mut Transaction,
            &self.SessionId,
            &self.RunId,
            Call,
            Result,
            Attributes.Capture,
        )
        .await?;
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
        FinishResultTransaction(&mut Transaction, &self.SessionId, &self.RunId, Result).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl CompactionJournal for StoreJournal {
    fn SummaryPrograms(&self) -> Option<&dyn SummaryProgramJournal> {
        Some(self)
    }
    async fn BeginAutomaticCompaction(&self, Attempt: &AutomaticCompactionAttempt) -> Result<bool> {
        self.BeginAutomatic(Attempt).await
    }
    async fn FailAutomaticCompaction(&self, Id: &str, Error: &Fault) -> Result<()> {
        self.FailAutomatic(Id, Error).await
    }
    async fn CommitAutomaticCompaction(
        &self,
        Id: &str,
        Checkpoint: &ContextCompaction,
    ) -> Result<()> {
        self.CommitContext(Checkpoint, Some(Id)).await
    }
}

#[async_trait]
impl SummaryProgramJournal for StoreJournal {
    async fn PendingSummaryProgram(&self) -> Result<Option<ArmillaryServerPorts::SummaryProgram>> {
        self.RecoverActiveSummary().await
    }
    async fn BeginSummaryProgram(
        &self,
        Program: &ArmillaryServerPorts::SummaryProgram,
    ) -> Result<ArmillaryServerPorts::SummaryProgram> {
        self.BeginSummary(Program).await
    }
    async fn StageSummaryStep(
        &self,
        Program: &ArmillaryServerPorts::SummaryProgram,
        Step: &ArmillaryServerPorts::SummaryStep,
    ) -> Result<ArmillaryServerPorts::SummaryProgram> {
        self.StageSummary(Program, Step).await
    }
    async fn CommitSummaryStep(
        &self,
        Program: &ArmillaryServerPorts::SummaryProgram,
        Output: &ArmillaryServerPorts::ModelOutput,
    ) -> Result<ArmillaryServerPorts::SummaryProgram> {
        self.CommitSummaryProgress(Program, Output).await
    }
}

#[async_trait]
impl ArmillaryServerPorts::RunJournal for StoreJournal {
    async fn PendingSampling(&self) -> Result<Option<ArmillaryServerPorts::SamplingReservation>> {
        if let Some(Remote) = self.PendingRemoteSample().await? {
            return Ok(Some(Remote));
        }
        self.PendingCandidateSample().await
    }
    async fn RecordStep(&self, Call: &ToolCall) -> Result<()> {
        self.CommitStep(Call).await
    }
    async fn CommitCompaction(&self, Checkpoint: &ContextCompaction) -> Result<()> {
        self.CommitContext(Checkpoint, None).await
    }
    async fn ReuseCompaction(&self, Request: &CompactionReuse) -> Result<()> {
        self.ReuseContextCheckpoint(Request).await
    }
    async fn Transition(&self, State: RunState, Error: Option<&Fault>) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        if State == RunState::Interrupted {
            let Parked = sqlx::query("UPDATE RunApprovalTurns SET NeedsWorker=1 WHERE RunId=? AND RunId IN (SELECT RunId FROM RecoverableApprovalTurns)")
                .bind(&self.RunId).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
            if Parked == 1 {
                Transaction.Commit().await.map_err(Database)?;
                return Ok(());
            }
        }
        let mut State = State;
        // The gateway refuses a Run that is being cancelled before the Run
        // itself notices. That refusal is the cancellation, not a failure.
        let Stopped = Fault::Cancelled();
        let mut Error = Error;
        if State == RunState::Failed
            && Error.is_some_and(|Error| Error.Code == "Gateway.Owner")
            && sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?)")
                .bind(&self.RunId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            State = RunState::Cancelled;
            Error = Some(&Stopped);
        }
        if matches!(
            State,
            RunState::Completed
                | RunState::Failed
                | RunState::Cancelled
                | RunState::Interrupted
                | RunState::ReconcileRequired
        ) && (State != RunState::Interrupted
            || !SummaryJournal::Preserve(&mut Transaction, &self.RunId).await?)
        {
            SummaryJournal::Abandon(&mut Transaction, &self.RunId).await?;
            AutomaticCompaction::SettleRun(&mut Transaction, &self.RunId).await?;
        }
        // Cancellation/timeout is not proof that an external effect did not happen.
        if matches!(
            State,
            RunState::Failed | RunState::Cancelled | RunState::Interrupted
        ) {
            let Unknown: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='Run' AND OwnerId=?",
            )
            .bind(&self.RunId)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Unknown > 0 {
                State = RunState::ReconcileRequired;
            }
        }
        let Error = Error.map(|Error| Error.ErrorInfo(&self.RunId));
        let Next = Wire(&State)?;
        if matches!(
            State,
            RunState::Failed | RunState::Cancelled | RunState::Interrupted
        ) {
            RepairResultsTransaction(&mut Transaction, &self.SessionId, &self.RunId).await?;
        }
        EnterRunState(
            &mut Transaction,
            &self.RunId,
            &State,
            Error.as_ref().map(Encode).transpose()?,
        )
        .await?;
        if !matches!(
            State,
            RunState::Queued | RunState::Running | RunState::AwaitingPermission
        ) {
            sqlx::query("DELETE FROM RunApprovalTurns WHERE RunId=?")
                .bind(&self.RunId)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            sqlx::query("UPDATE ExecutionApprovals SET State='Expired' WHERE OwnerKind='Run' AND RunId=? AND State='Pending'")
                .bind(&self.RunId)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            "Run.State",
            json!({"RunId":self.RunId,"State":Next,"Error":Error}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

impl StoreJournal {
    async fn WaitForApproval(
        &self,
        Turn: Option<(&ArmillaryServerPorts::SessionContext, &[ToolCall])>,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Notes: ArmillaryServerPorts::ApprovalNotes<'_>,
        Cancel: &CancellationToken,
    ) -> Result<bool> {
        let Hook = Notes.Hook;
        let Body = PreparedBody(Call, Preview)?;
        let Key = 'Waiting: {
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            if let Some((Context, Calls)) = Turn {
                sqlx::query("INSERT INTO RunApprovalTurns(RunId,CallId,Calls,Snapshot) VALUES(?,?,?,?) ON CONFLICT(RunId) DO UPDATE SET CallId=excluded.CallId,Calls=excluded.Calls,Snapshot=excluded.Snapshot")
                    .bind(&self.RunId).bind(&Call.Id).bind(Encode(&Calls)?).bind(Encode(&Context.Snapshot)?)
                    .execute(&mut **Transaction).await.map_err(Database)?;
            }
            let Prior = sqlx::query("SELECT Id,Body,State,Hook FROM Approvals WHERE RunId=? AND CallId=? AND State!='Expired'").bind(&self.RunId).bind(&Call.Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
            let Stale = Prior.is_some();
            if let Some(Row) = Prior {
                let Key: String = Row.get("Id");
                let State: String = Row.get("State");
                if State == "Denied"
                    || (Row.get::<String, _>("Body") == Encode(&Body)?
                        && crate::Hooks::RowNotice(&Row)?.as_ref() == Hook)
                {
                    if State == "Pending" {
                        EnterRunState(
                            &mut Transaction,
                            &self.RunId,
                            &RunState::AwaitingPermission,
                            None,
                        )
                        .await?;
                    }
                    Transaction.Commit().await.map_err(Database)?;
                    if State == "Pending" {
                        break 'Waiting Key;
                    }
                    return Ok(State == "Approved");
                }
                sqlx::query("UPDATE ExecutionApprovals SET State='Expired' WHERE Id=?")
                    .bind(Key)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
            let Key = Id();
            // A request the mode, a permission rule or a judgment approves is
            // stored as approved and the Run goes on without waiting.
            let Request = crate::PermissionRules::Request {
                Call,
                Preview,
                Hook,
            };
            let Raised = crate::ApprovalModes::Raised(
                &mut Transaction,
                &self.SessionId,
                &Request,
                Notes.Judgment,
                Stale,
            )
            .await?;
            let Decider = Raised.Decider.as_ref().map(Encode).transpose()?;
            if Raised.Approved {
                sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State,Decider,Hook) VALUES('Run',?,?,?,?,?,'Approved',?,?)")
                    .bind(&Key).bind(&self.SessionId).bind(&self.RunId).bind(&Call.Id).bind(Encode(&Body)?).bind(Decider).bind(Hook.map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
                let Approval = ApprovalView {
                    Id: Key.clone(),
                    SessionId: self.SessionId.clone(),
                    RunId: self.RunId.clone(),
                    Call: Call.clone(),
                    Status: "Approved".into(),
                    Preview: Preview.cloned(),
                    Workflow: None,
                    Decider: Raised.Decider,
                    Judgment: None,
                    Hook: Hook.cloned(),
                    SuggestedRules: None,
                };
                EventTransaction(
                    &mut Transaction,
                    &self.SessionId,
                    Some(&self.RunId),
                    Some(&Call.Id),
                    "Approval.Requested",
                    json!(Approval),
                )
                .await?;
                Transaction.Commit().await.map_err(Database)?;
                return Ok(true);
            }
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State,Decider,Hook) VALUES('Run',?,?,?,?,?,'Pending',?,?)")
                .bind(&Key).bind(&self.SessionId).bind(&self.RunId).bind(&Call.Id).bind(Encode(&Body)?).bind(Decider).bind(Hook.map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
            EnterRunState(
                &mut Transaction,
                &self.RunId,
                &RunState::AwaitingPermission,
                None,
            )
            .await?;
            let Approval = ApprovalView {
                Id: Key.clone(),
                SessionId: self.SessionId.clone(),
                RunId: self.RunId.clone(),
                Call: Call.clone(),
                Status: "Pending".into(),
                Preview: Preview.cloned(),
                Workflow: None,
                Decider: None,
                Judgment: Raised.Shown().1,
                Hook: Hook.cloned(),
                SuggestedRules: Request.Suggestion("Pending"),
            };
            EventTransaction(
                &mut Transaction,
                &self.SessionId,
                Some(&self.RunId),
                Some(&Call.Id),
                "Approval.Requested",
                json!(Approval),
            )
            .await?;
            EventTransaction(
                &mut Transaction,
                &self.SessionId,
                Some(&self.RunId),
                None,
                "Run.State",
                json!({"RunId":self.RunId,"State":"AwaitingPermission"}),
            )
            .await?;
            Transaction.Commit().await.map_err(Database)?;
            Key
        };
        let mut Approvals = self.Store.Subscribe(Topic::Approvals).await?;
        loop {
            let State: String = sqlx::query_scalar("SELECT State FROM Approvals WHERE Id=?")
                .bind(&Key)
                .fetch_one(&self.Store.Pool)
                .await
                .map_err(Database)?;
            if State == "Pending" {
                tokio::select! { _ = Cancel.cancelled() => return Err(Fault::Cancelled()), _ = Approvals.Changed() => {} }
                continue;
            }
            // An approval expires only when its Run left awaiting_permission
            // without a decision; that Run is no longer this caller's to resume.
            if State == "Expired" {
                return Err(Fault::Cancelled());
            }
            self.Transition(RunState::Running, None).await?;
            return Ok(State == "Approved");
        }
    }
}
