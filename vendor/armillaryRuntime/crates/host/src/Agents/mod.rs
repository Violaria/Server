use crate::*;
use ArmillaryCore::Journal;
mod Api;
mod Tools;
pub(crate) use Tools::AgentTools;
const Tools: &[&str] = &[
    "AgentStart",
    "AgentContinue",
    "AgentSend",
    "AgentResult",
    "AgentStop",
    "TeamCreate",
    "TeamSend",
    "TeamDelete",
];
/// The Agent tools that address a team.
const TeamTools: [&str; 3] = ["TeamCreate", "TeamSend", "TeamDelete"];
/// Whether `name` is one of the Agent tools.
pub(crate) fn Owns(Name: &str) -> bool {
    Tools.contains(&Name)
}

pub(crate) struct OwnedAgent {
    pub Session: String,
    pub Control: Arc<Control>,
}
fn RequireOperatorOrigin(Origin: &AgentOrigin) -> Result<()> {
    if matches!(Origin, AgentOrigin::Host(Host) if Host.Kind == "Host") {
        Ok(())
    } else {
        Err(Fault::New(
            "Agent.Invalid",
            "Operator commands require a Host origin",
        ))
    }
}

impl Host {
    /// Verify current dependencies against the frozen Session before admission
    /// and again immediately before dispatch/recovery.
    async fn ValidateAgentDependencies(&self, Session: &str) -> Result<SessionView> {
        let View = self.Store.Session(Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        self.ValidateSnapshot(&Snapshot)?;
        self.Tools.ValidateAccess(&Snapshot, &View.WorkspaceId)?;
        let Values = BTreeMap::from([
            ("sessionId".into(), Session.into()),
            ("workspaceId".into(), View.WorkspaceId.clone()),
        ]);
        let Resolved = self.Reresolve(&View, &Snapshot, &Values).await?;
        if Resolved != Snapshot {
            return Err(Fault::New(
                "Agent.Binding",
                "Pinned Agent dependencies or workspace changed",
            ));
        }
        Ok(View)
    }
    pub async fn StartAgent(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: &AgentStartRequest,
    ) -> Result<AgentAcceptance> {
        self.Reach(Caller, Session).await?;
        if !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Agent admission requires sessions:write",
            ));
        }
        RequireOperatorOrigin(&Request.Origin)?;
        self.StartAgentFor(
            Session,
            Key,
            Request,
            Some(Caller),
            &CancellationToken::new(),
        )
        .await
    }
    /// `caller` ends the foreground wait only; the accepted execution continues.
    pub(crate) async fn StartAgentFor(
        self: &Arc<Self>,
        Session: &str,
        Key: &str,
        Request: &AgentStartRequest,
        Operator: Option<&Caller>,
        Caller: &CancellationToken,
    ) -> Result<AgentAcceptance> {
        let Receipt = {
            let _Command = self.Sessions.Lock(Session).await;
            if self.Store.AcceptedAgent(Session, Key).await?.is_none() {
                if self.Shutdown.is_cancelled() {
                    return Err(Fault::New("Server.Stopping", "Host is stopping"));
                }
                self.ValidateAgentDependencies(Session).await?;
            }
            self.Store
                .AcceptAgentFrom(Session, Key, Request, Operator)
                .await?
        };
        self.ScheduleAgents().await?;
        self.WaitAgentFor(
            Session,
            &Receipt.AgentId,
            &Receipt.ExecutionId,
            WaitMs(&Request.Mode, Request.WaitMs),
            Caller,
        )
        .await?;
        Ok(Receipt)
    }
    pub async fn ContinueAgent(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Key: &str,
        Request: &AgentContinueRequest,
    ) -> Result<AgentAcceptance> {
        self.Reach(Caller, Session).await?;
        if !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Agent admission requires sessions:write",
            ));
        }
        RequireOperatorOrigin(&Request.Origin)?;
        self.ContinueAgentFor(
            Session,
            Agent,
            Key,
            Request,
            Some(Caller),
            &CancellationToken::new(),
        )
        .await
    }
    pub(crate) async fn ContinueAgentFor(
        self: &Arc<Self>,
        Session: &str,
        Agent: &str,
        Key: &str,
        Request: &AgentContinueRequest,
        Operator: Option<&Caller>,
        Caller: &CancellationToken,
    ) -> Result<AgentAcceptance> {
        let Receipt = {
            let _Command = self.Sessions.Lock(Session).await;
            if self.Store.AcceptedAgent(Session, Key).await?.is_none() {
                if self.Shutdown.is_cancelled() {
                    return Err(Fault::New("Server.Stopping", "Host is stopping"));
                }
                self.ValidateAgentDependencies(Session).await?;
            }
            self.Store
                .ContinueAgentFrom(Session, Agent, Key, Request, Operator)
                .await?
        };
        self.ScheduleAgents().await?;
        self.WaitAgentFor(
            Session,
            Agent,
            &Receipt.ExecutionId,
            WaitMs(&Request.Mode, Request.WaitMs),
            Caller,
        )
        .await?;
        Ok(Receipt)
    }
    pub async fn WaitAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Milliseconds: u64,
    ) -> Result<AgentExecution> {
        self.Reach(Caller, Session).await?;
        self.WaitAgentFor(
            Session,
            Agent,
            Execution,
            Milliseconds,
            &CancellationToken::new(),
        )
        .await
    }
    /// Returns the execution as it stands when it settles, the wait elapses, or
    /// the waiting `caller` is cancelled. The wait never owns the execution.
    pub(crate) async fn WaitAgentFor(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Milliseconds: u64,
        Caller: &CancellationToken,
    ) -> Result<AgentExecution> {
        if Milliseconds > crate::Limits::AgentWaitMs {
            return Err(Fault::New(
                "Agent.Invalid",
                format!(
                    "Wait must be at most {} milliseconds",
                    crate::Limits::AgentWaitMs
                ),
            ));
        }
        let End = tokio::time::Instant::now() + Duration::from_millis(Milliseconds);
        // Subscribed before the first read: a change in between completes the wait.
        let mut Executions = self.Store.Subscribe(Topic::AgentExecutions).await?;
        loop {
            let View = self.Store.AgentExecution(Session, Agent, Execution).await?;
            if !matches!(
                View.State,
                AgentExecutionState::Queued
                    | AgentExecutionState::Running
                    | AgentExecutionState::WaitingApproval
                    | AgentExecutionState::Paused
            ) || tokio::time::Instant::now() >= End
                || self.Shutdown.is_cancelled()
                || Caller.is_cancelled()
            {
                return Ok(View);
            }
            tokio::select! {
                _ = Executions.Changed() => {}
                _ = tokio::time::sleep_until(End) => {}
                _ = Caller.cancelled() => {}
                _ = self.Shutdown.cancelled() => {}
            }
        }
    }
    pub async fn RecoverAgent(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
    ) -> Result<AgentExecution> {
        self.Reach(Caller, Session).await?;
        if let Some(View) = self
            .Store
            .LookupAgentRecovery(Session, Agent, Execution, Key)
            .await?
        {
            return Ok(View);
        }
        let View = {
            let _Command = self.Sessions.Lock(Session).await;
            if self.Shutdown.is_cancelled() {
                return Err(Fault::New("Server.Stopping", "Host is stopping"));
            }
            self.ValidateAgentDependencies(Session).await?;
            self.Store
                .RecoverAgentExecution(Session, Agent, Execution, Key)
                .await?
        };
        self.ScheduleAgents().await?;
        Ok(View)
    }
    pub async fn SendAgentMessage(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Key: &str,
        Request: &AgentMessageRequest,
    ) -> Result<AgentInboxMessage> {
        self.Reach(Caller, Session).await?;
        self.Store
            .SendAgentMessage(
                Session,
                Agent,
                Key,
                &AgentOrigin::Host(AgentHostOrigin {
                    Kind: "Host".into(),
                }),
                Request,
            )
            .await
    }
    pub async fn StopAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Key: &str,
    ) -> Result<AgentView> {
        self.Reach(Caller, Session).await?;
        let _Command = self.Sessions.Lock(Session).await;
        let Ids = self.Store.RequestAgentStop(Session, Agent, Key).await?;
        self.StopAgentIds(Session, &Ids).await?;
        self.Store.Agent(Session, Agent).await
    }
    pub(crate) async fn StopAgentIds(&self, Session: &str, Ids: &[String]) -> Result<()> {
        let Controls = self.AgentControls.lock().await;
        for Id in Ids {
            if let Some(Owned) = Controls.get(Id) {
                Owned.Control.Cancel.cancel();
            } else {
                // No owned worker can publish a later result. Fence/settle idle
                // queued/interrupted executions, preserving unknown effects.
                let View = self
                    .Store
                    .Agents(Session)
                    .await?
                    .Items
                    .into_iter()
                    .find_map(|Agent| Agent.Execution.filter(|Execution| &Execution.Id == Id));
                if let Some(View) = View {
                    let Journal = self
                        .Store
                        .AgentJournal(Session, &View.AgentId, Id, CancellationToken::new())
                        .await?;
                    Journal
                        .FinishExecution(AgentExecutionState::Cancelled, None)
                        .await?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn StartAgentDispatch(self: &Arc<Self>) {
        let Host = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Store = self.Store.clone();
        let Wake = self.AgentWake.clone();
        let Retry = crate::WakeTimers::Period(self.Config.Intervals.ScanRetryMs);
        self.Tasks.spawn(async move {
            // Subscribed before the first scan: an execution queued in between
            // completes the wait below.
            let mut Queued = match Store.Subscribe(Topic::AgentExecutions).await {
                Ok(Queued) => Queued,
                Err(Error) => {
                    eprintln!("Agent scheduler: {}", Error.Code);
                    return;
                }
            };
            loop {
                let Some(Host) = Host.upgrade() else {
                    break;
                };
                let Scanned = Host.ScheduleAgents().await;
                drop(Host);
                if let Err(Error) = &Scanned {
                    eprintln!("Agent scheduler: {}", Error.Code);
                }
                tokio::select! {
                    _ = Shutdown.cancelled() => break,
                    _ = Queued.Changed() => {}
                    _ = Wake.notified() => {}
                    // A failed scan left queued work behind that no change announces.
                    _ = tokio::time::sleep(Retry), if Scanned.is_err() => {}
                }
            }
        });
    }
    async fn ScheduleAgents(self: &Arc<Self>) -> Result<()> {
        // No Session's commands wait for the scan; each execution is admitted
        // under its own Session's lock.
        if self.Shutdown.is_cancelled() {
            return Ok(());
        }
        // Each execution is admitted alone: an unreadable or failing record
        // leaves the rest of the queue schedulable. The scan reports the last
        // fault so that its caller looks again.
        let mut Outcome = Ok(());
        for Row in self.Store.QueuedAgents().await? {
            let Admitted = match Row.Record {
                Ok(View) => self.ScheduleAgent(View).await,
                Err(Error) => Err(Error),
            };
            if let Err(Error) = Admitted {
                eprintln!("Agent {} scheduling failed: {}", Row.Key, Error.Code);
                Outcome = Err(Error);
            }
        }
        Outcome
    }
    async fn ScheduleAgent(self: &Arc<Self>, View: AgentExecution) -> Result<()> {
        let _Command = self.Sessions.Lock(&View.SessionId).await;
        if self.Shutdown.is_cancelled() {
            return Ok(());
        }
        let Session = self.Store.Session(&View.SessionId).await?;
        if matches!(Session.State, SessionState::Paused | SessionState::Pausing)
            && !self.Store.HasParkedAgentTurn(&View.Id).await?
        {
            return Ok(());
        }
        let mut Controls = self.AgentControls.lock().await;
        if Controls.contains_key(&View.Id) {
            return Ok(());
        }
        let Control = Arc::new(Control::default());
        let Validation = async {
            self.ValidateAgentDependencies(&View.SessionId).await?;
            self.Store
                .ClaimAgentExecution(&View.SessionId, &View.AgentId, &View.Id)
                .await
        }
        .await;
        match Validation {
            Ok(_) => {}
            // A storage fault decides nothing about the execution: it stays queued.
            Err(Error) if crate::Supervision::StorageFault(&Error) => return Err(Error),
            Err(Error) => {
                let Journal = self
                    .Store
                    .AgentJournal(
                        &View.SessionId,
                        &View.AgentId,
                        &View.Id,
                        Control.Cancel.clone(),
                    )
                    .await?;
                Journal
                    .FinishExecution(AgentExecutionState::Failed, Some(&Error))
                    .await?;
                return Ok(());
            }
        }
        Controls.insert(
            View.Id.clone(),
            OwnedAgent {
                Session: View.SessionId.clone(),
                Control: Control.clone(),
            },
        );
        drop(Controls);
        let Worker = self.clone();
        let Host = self.clone();
        let (OwnedView, OwnedControl) = (View.clone(), Control.clone());
        crate::Supervision::Supervise(
            &self.Tasks,
            async move { Worker.DriveAgent(&OwnedView, &OwnedControl).await },
            move |Exit| async move {
                Host.SettleAgent(&View, &Control, Exit.and_then(|Result| Result))
                    .await;
            },
        );
        Ok(())
    }
    /// Runs one claimed execution until its journal accepts a final state.
    async fn DriveAgent(&self, View: &AgentExecution, Control: &Arc<Control>) -> Result<()> {
        let Journal = self
            .Store
            .AgentJournal(
                &View.SessionId,
                &View.AgentId,
                &View.Id,
                Control.Cancel.clone(),
            )
            .await?;
        let mut Snapshot = self
            .Store
            .AgentExecutionSnapshot(&View.SessionId, &View.AgentId, &View.Id)
            .await?;
        self.DescribePlace(&mut Snapshot).await?;
        let Owner = self.Store.Session(&View.SessionId).await?;
        let Context = SessionContext {
            WorktreeId: Owner.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: View.SessionId.clone(),
            RunId: View.Id.clone(),
            WorkspaceId: Owner.WorkspaceId,
            Snapshot,
            Control: Control.clone(),
        };
        let Runtime = Runtime {
            Model: self.Inference.clone(),
            Tools: Arc::new(self.Tools.Scoped(&View.Id)),
            Hooks: crate::Hooks::ScopedHooks::Agents(self.Hooks.clone()),
        };
        let Deadline = Journal.BudgetState().await?.Deadline()?;
        loop {
            let Execution =
                Runtime.RunAgent(&Context, Journal.as_ref(), View.Budget.MaxTokensPerTurn);
            tokio::pin!(Execution);
            let Ended = tokio::select! {
                biased;
                _ = Control.Cancel.cancelled() => {
                    Err(Fault::New("Run.Cancelled", "Agent execution cancelled"))
                }
                _ = tokio::time::sleep_until(Deadline) => {
                    Err(Fault::New("Budget.Timeout", "Agent execution deadline expired"))
                }
                Result = &mut Execution => Ok(Result),
            };
            let Result = match Ended {
                Ok(Result) => Result,
                Err(Fault) => {
                    Control.Cancel.cancel();
                    // The fault is the outcome; calls in flight record their own results.
                    let _ = tokio::time::timeout(ArmillaryCore::ToolSettlement, Execution).await;
                    Err(Fault)
                }
            };
            let State = if Control.Stopping.load(std::sync::atomic::Ordering::SeqCst) {
                AgentExecutionState::Interrupted
            } else if Result
                .as_ref()
                .is_err_and(|Error| Error.Code == "Budget.Timeout")
            {
                AgentExecutionState::Failed
            } else if Control.Cancel.is_cancelled() {
                AgentExecutionState::Cancelled
            } else if Result.is_ok() {
                AgentExecutionState::Completed
            } else {
                AgentExecutionState::Failed
            };
            match Journal.FinishExecution(State, Result.as_ref().err()).await {
                Err(Error) if Error.Code == "Agent.InputPending" => continue,
                Result => break Result.map(|_| ()),
            }
        }
    }
    /// The Agent task has ended. An execution still recorded as running has no
    /// worker any more and is failed here before its control is released.
    async fn SettleAgent(&self, View: &AgentExecution, Control: &Arc<Control>, Result: Result<()>) {
        if let Err(Error) = Result {
            eprintln!("Agent {} ended: {}", View.Id, Error.Code);
            if self
                .Store
                .AgentExecution(&View.SessionId, &View.AgentId, &View.Id)
                .await
                .is_ok_and(|Execution| Execution.State == AgentExecutionState::Running)
                && let Ok(Journal) = self
                    .Store
                    .AgentJournal(
                        &View.SessionId,
                        &View.AgentId,
                        &View.Id,
                        Control.Cancel.clone(),
                    )
                    .await
            {
                crate::Supervision::Settled(
                    "Failing an abandoned Agent execution",
                    Journal
                        .FinishExecution(AgentExecutionState::Failed, Some(&Error))
                        .await,
                );
            }
        }
        // Parent success leaves background children alive; all other normal exits
        // stop descendants. Host shutdown instead leaves explicit recovery records.
        if !self.Shutdown.is_cancelled()
            && self
                .Store
                .AgentExecution(&View.SessionId, &View.AgentId, &View.Id)
                .await
                .is_ok_and(|Execution| Execution.State != AgentExecutionState::Completed)
            && let Ok(Ids) = self
                .Store
                .StopOriginAgents(&View.SessionId, "Execution", &View.Id)
                .await
        {
            crate::Supervision::Settled(
                "Stopping descendants of an ended Agent",
                self.StopAgentIds(&View.SessionId, &Ids).await,
            );
        }
        self.AgentControls.lock().await.remove(&View.Id);
        crate::Supervision::Settled(
            "Settling the Session",
            self.Store.SettleSession(&View.SessionId).await,
        );
    }
}
/// How long a start waits for its Agent: the requested time, else the
/// foreground default, else not at all.
fn WaitMs(Mode: &AgentMode, Requested: Option<u64>) -> u64 {
    Requested.unwrap_or(if *Mode == AgentMode::Foreground {
        crate::Limits::AgentWaitMs
    } else {
        0
    })
}
