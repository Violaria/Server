use crate::*;
use armillaryCore::Journal;
mod api;
mod tools;
pub(crate) use tools::AgentTools;
const TOOLS: &[&str] = &[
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
const TEAM_TOOLS: [&str; 3] = ["TeamCreate", "TeamSend", "TeamDelete"];
/// Whether `name` is one of the Agent tools.
pub(crate) fn owns(name: &str) -> bool {
    TOOLS.contains(&name)
}

pub(crate) struct OwnedAgent {
    pub session: String,
    pub control: Arc<Control>,
}
fn requireOperatorOrigin(origin: &AgentOrigin) -> Result<()> {
    if matches!(origin, AgentOrigin::Host(host) if host.kind == "host") {
        Ok(())
    } else {
        Err(Fault::new(
            "agent.invalid",
            "Operator commands require a Host origin",
        ))
    }
}

impl Host {
    /// Verify current dependencies against the frozen Session before admission
    /// and again immediately before dispatch/recovery.
    async fn validateAgentDependencies(&self, session: &str) -> Result<SessionView> {
        let view = self.store.session(session).await?;
        let snapshot = self.store.sessionSnapshot(session).await?;
        self.validateSnapshot(&snapshot)?;
        self.tools.validateAccess(&snapshot, &view.workspaceId)?;
        let values = BTreeMap::from([
            ("sessionId".into(), session.into()),
            ("workspaceId".into(), view.workspaceId.clone()),
        ]);
        let mut resolved = self.store.resolve(&view.recipe, &values).await?;
        if let Some(route) = &view.model {
            crate::session::choosePrimaryRoute(&mut resolved, route);
        }
        self.capabilities.pin(&mut resolved).await?;
        self.research.pin(&mut resolved)?;
        self.restoreModelRoutes(&snapshot, &mut resolved).await?;
        resolved.toolDefinitions = self.pinnedTools(&resolved);
        resolved.workspaceFingerprint = Some(
            self.tools
                .workspaces
                .get(&view.workspaceId)
                .ok_or_else(|| Fault::new("agent.workspace", "Pinned workspace is unavailable"))?
                .fingerprint()?,
        );
        if resolved != snapshot {
            return Err(Fault::new(
                "agent.binding",
                "Pinned Agent dependencies or workspace changed",
            ));
        }
        Ok(view)
    }
    pub async fn startAgent(
        self: &Arc<Self>,
        caller: &Caller,
        session: &str,
        key: &str,
        request: &AgentStartRequest,
    ) -> Result<AgentAcceptance> {
        self.reach(caller, session).await?;
        if !caller.hasScope(&Scope::SessionsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Agent admission requires sessions:write",
            ));
        }
        requireOperatorOrigin(&request.origin)?;
        self.startAgentFor(
            session,
            key,
            request,
            Some(caller),
            &CancellationToken::new(),
        )
        .await
    }
    /// `caller` ends the foreground wait only; the accepted execution continues.
    pub(crate) async fn startAgentFor(
        self: &Arc<Self>,
        session: &str,
        key: &str,
        request: &AgentStartRequest,
        operator: Option<&Caller>,
        caller: &CancellationToken,
    ) -> Result<AgentAcceptance> {
        let receipt = {
            let _command = self.sessions.lock(session).await;
            if self.store.acceptedAgent(session, key).await?.is_none() {
                if self.shutdown.is_cancelled() {
                    return Err(Fault::new("server.stopping", "Host is stopping"));
                }
                self.validateAgentDependencies(session).await?;
            }
            self.store
                .acceptAgentFrom(session, key, request, operator)
                .await?
        };
        self.scheduleAgents().await?;
        self.waitAgentFor(
            session,
            &receipt.agentId,
            &receipt.executionId,
            waitMs(&request.mode, request.waitMs),
            caller,
        )
        .await?;
        Ok(receipt)
    }
    pub async fn continueAgent(
        self: &Arc<Self>,
        caller: &Caller,
        session: &str,
        agent: &str,
        key: &str,
        request: &AgentContinueRequest,
    ) -> Result<AgentAcceptance> {
        self.reach(caller, session).await?;
        if !caller.hasScope(&Scope::SessionsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Agent admission requires sessions:write",
            ));
        }
        requireOperatorOrigin(&request.origin)?;
        self.continueAgentFor(
            session,
            agent,
            key,
            request,
            Some(caller),
            &CancellationToken::new(),
        )
        .await
    }
    pub(crate) async fn continueAgentFor(
        self: &Arc<Self>,
        session: &str,
        agent: &str,
        key: &str,
        request: &AgentContinueRequest,
        operator: Option<&Caller>,
        caller: &CancellationToken,
    ) -> Result<AgentAcceptance> {
        let receipt = {
            let _command = self.sessions.lock(session).await;
            if self.store.acceptedAgent(session, key).await?.is_none() {
                if self.shutdown.is_cancelled() {
                    return Err(Fault::new("server.stopping", "Host is stopping"));
                }
                self.validateAgentDependencies(session).await?;
            }
            self.store
                .continueAgentFrom(session, agent, key, request, operator)
                .await?
        };
        self.scheduleAgents().await?;
        self.waitAgentFor(
            session,
            agent,
            &receipt.executionId,
            waitMs(&request.mode, request.waitMs),
            caller,
        )
        .await?;
        Ok(receipt)
    }
    pub async fn waitAgent(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        milliseconds: u64,
    ) -> Result<AgentExecution> {
        self.reach(caller, session).await?;
        self.waitAgentFor(
            session,
            agent,
            execution,
            milliseconds,
            &CancellationToken::new(),
        )
        .await
    }
    /// Returns the execution as it stands when it settles, the wait elapses, or
    /// the waiting `caller` is cancelled. The wait never owns the execution.
    pub(crate) async fn waitAgentFor(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        milliseconds: u64,
        caller: &CancellationToken,
    ) -> Result<AgentExecution> {
        if milliseconds > crate::limits::AGENT_WAIT_MS {
            return Err(Fault::new(
                "agent.invalid",
                format!(
                    "Wait must be at most {} milliseconds",
                    crate::limits::AGENT_WAIT_MS
                ),
            ));
        }
        let end = tokio::time::Instant::now() + Duration::from_millis(milliseconds);
        // Subscribed before the first read: a change in between completes the wait.
        let mut executions = self.store.subscribe(Topic::AgentExecutions).await?;
        loop {
            let view = self.store.agentExecution(session, agent, execution).await?;
            if !matches!(
                view.state,
                AgentExecutionState::Queued
                    | AgentExecutionState::Running
                    | AgentExecutionState::WaitingApproval
                    | AgentExecutionState::Paused
            ) || tokio::time::Instant::now() >= end
                || self.shutdown.is_cancelled()
                || caller.is_cancelled()
            {
                return Ok(view);
            }
            tokio::select! {
                _ = executions.changed() => {}
                _ = tokio::time::sleep_until(end) => {}
                _ = caller.cancelled() => {}
                _ = self.shutdown.cancelled() => {}
            }
        }
    }
    pub async fn recoverAgent(
        self: &Arc<Self>,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        key: &str,
    ) -> Result<AgentExecution> {
        self.reach(caller, session).await?;
        if let Some(view) = self
            .store
            .lookupAgentRecovery(session, agent, execution, key)
            .await?
        {
            return Ok(view);
        }
        let view = {
            let _command = self.sessions.lock(session).await;
            if self.shutdown.is_cancelled() {
                return Err(Fault::new("server.stopping", "Host is stopping"));
            }
            self.validateAgentDependencies(session).await?;
            self.store
                .recoverAgentExecution(session, agent, execution, key)
                .await?
        };
        self.scheduleAgents().await?;
        Ok(view)
    }
    pub async fn sendAgentMessage(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        key: &str,
        request: &AgentMessageRequest,
    ) -> Result<AgentInboxMessage> {
        self.reach(caller, session).await?;
        self.store
            .sendAgentMessage(
                session,
                agent,
                key,
                &AgentOrigin::Host(AgentHostOrigin {
                    kind: "host".into(),
                }),
                request,
            )
            .await
    }
    pub async fn stopAgent(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        key: &str,
    ) -> Result<AgentView> {
        self.reach(caller, session).await?;
        let _command = self.sessions.lock(session).await;
        let ids = self.store.requestAgentStop(session, agent, key).await?;
        self.stopAgentIds(session, &ids).await?;
        self.store.agent(session, agent).await
    }
    pub(crate) async fn stopAgentIds(&self, session: &str, ids: &[String]) -> Result<()> {
        let controls = self.agentControls.lock().await;
        for id in ids {
            if let Some(owned) = controls.get(id) {
                owned.control.cancel.cancel();
            } else {
                // No owned worker can publish a later result. Fence/settle idle
                // queued/interrupted executions, preserving unknown effects.
                let view = self
                    .store
                    .agents(session)
                    .await?
                    .items
                    .into_iter()
                    .find_map(|agent| agent.execution.filter(|execution| &execution.id == id));
                if let Some(view) = view {
                    let journal = self
                        .store
                        .agentJournal(session, &view.agentId, id, CancellationToken::new())
                        .await?;
                    journal
                        .finishExecution(AgentExecutionState::Cancelled, None)
                        .await?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn startAgentDispatch(self: &Arc<Self>) {
        let host = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let store = self.store.clone();
        let wake = self.agentWake.clone();
        let retry = crate::intervals::period(self.config.intervals.scanRetryMs);
        self.tasks.spawn(async move {
            // Subscribed before the first scan: an execution queued in between
            // completes the wait below.
            let mut queued = match store.subscribe(Topic::AgentExecutions).await {
                Ok(queued) => queued,
                Err(error) => {
                    eprintln!("Agent scheduler: {}", error.code);
                    return;
                }
            };
            loop {
                let Some(host) = host.upgrade() else {
                    break;
                };
                let scanned = host.scheduleAgents().await;
                drop(host);
                if let Err(error) = &scanned {
                    eprintln!("Agent scheduler: {}", error.code);
                }
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = queued.changed() => {}
                    _ = wake.notified() => {}
                    // A failed scan left queued work behind that no change announces.
                    _ = tokio::time::sleep(retry), if scanned.is_err() => {}
                }
            }
        });
    }
    async fn scheduleAgents(self: &Arc<Self>) -> Result<()> {
        // No Session's commands wait for the scan; each execution is admitted
        // under its own Session's lock.
        if self.shutdown.is_cancelled() {
            return Ok(());
        }
        // Each execution is admitted alone: an unreadable or failing record
        // leaves the rest of the queue schedulable. The scan reports the last
        // fault so that its caller looks again.
        let mut outcome = Ok(());
        for row in self.store.queuedAgents().await? {
            let admitted = match row.record {
                Ok(view) => self.scheduleAgent(view).await,
                Err(error) => Err(error),
            };
            if let Err(error) = admitted {
                eprintln!("Agent {} scheduling failed: {}", row.key, error.code);
                outcome = Err(error);
            }
        }
        outcome
    }
    async fn scheduleAgent(self: &Arc<Self>, view: AgentExecution) -> Result<()> {
        let _command = self.sessions.lock(&view.sessionId).await;
        if self.shutdown.is_cancelled() {
            return Ok(());
        }
        let session = self.store.session(&view.sessionId).await?;
        if matches!(session.state, SessionState::Paused | SessionState::Pausing) {
            return Ok(());
        }
        let mut controls = self.agentControls.lock().await;
        if controls.contains_key(&view.id) {
            return Ok(());
        }
        let control = Arc::new(Control::default());
        let validation = async {
            self.validateAgentDependencies(&view.sessionId).await?;
            self.store
                .claimAgentExecution(&view.sessionId, &view.agentId, &view.id)
                .await
        }
        .await;
        match validation {
            Ok(_) => {}
            // A storage fault decides nothing about the execution: it stays queued.
            Err(error) if crate::supervision::storageFault(&error) => return Err(error),
            Err(error) => {
                let journal = self
                    .store
                    .agentJournal(
                        &view.sessionId,
                        &view.agentId,
                        &view.id,
                        control.cancel.clone(),
                    )
                    .await?;
                journal
                    .finishExecution(AgentExecutionState::Failed, Some(&error))
                    .await?;
                return Ok(());
            }
        }
        controls.insert(
            view.id.clone(),
            OwnedAgent {
                session: view.sessionId.clone(),
                control: control.clone(),
            },
        );
        drop(controls);
        let worker = self.clone();
        let host = self.clone();
        let (ownedView, ownedControl) = (view.clone(), control.clone());
        crate::supervision::supervise(
            &self.tasks,
            async move { worker.driveAgent(&ownedView, &ownedControl).await },
            move |exit| async move {
                host.settleAgent(&view, &control, exit.and_then(|result| result))
                    .await;
            },
        );
        Ok(())
    }
    /// Runs one claimed execution until its journal accepts a final state.
    async fn driveAgent(&self, view: &AgentExecution, control: &Arc<Control>) -> Result<()> {
        let journal = self
            .store
            .agentJournal(
                &view.sessionId,
                &view.agentId,
                &view.id,
                control.cancel.clone(),
            )
            .await?;
        let snapshot = self
            .store
            .agentExecutionSnapshot(&view.sessionId, &view.agentId, &view.id)
            .await?;
        let owner = self.store.session(&view.sessionId).await?;
        let context = SessionContext {
            worktreeId: owner.worktree.as_ref().map(|worktree| worktree.id.clone()),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: view.sessionId.clone(),
            runId: view.id.clone(),
            workspaceId: owner.workspaceId,
            snapshot,
            control: control.clone(),
        };
        let runtime = Runtime {
            model: self.inference.clone(),
            tools: Arc::new(self.tools.scoped(&view.id)),
            hooks: crate::hooks::ScopedHooks::agents(self.hooks.clone()),
        };
        let deadline = journal.budgetState().await?.deadline()?;
        loop {
            let execution =
                runtime.runAgent(&context, journal.as_ref(), view.budget.maxTokensPerTurn);
            tokio::pin!(execution);
            let ended = tokio::select! {
                biased;
                _ = control.cancel.cancelled() => {
                    Err(Fault::new("run.cancelled", "Agent execution cancelled"))
                }
                _ = tokio::time::sleep_until(deadline) => {
                    Err(Fault::new("budget.timeout", "Agent execution deadline expired"))
                }
                result = &mut execution => Ok(result),
            };
            let result = match ended {
                Ok(result) => result,
                Err(fault) => {
                    control.cancel.cancel();
                    // The fault is the outcome; calls in flight record their own results.
                    let _ = tokio::time::timeout(armillaryCore::TOOL_SETTLEMENT, execution).await;
                    Err(fault)
                }
            };
            let state = if control.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                AgentExecutionState::Interrupted
            } else if result
                .as_ref()
                .is_err_and(|error| error.code == "budget.timeout")
            {
                AgentExecutionState::Failed
            } else if control.cancel.is_cancelled() {
                AgentExecutionState::Cancelled
            } else if result.is_ok() {
                AgentExecutionState::Completed
            } else {
                AgentExecutionState::Failed
            };
            match journal.finishExecution(state, result.as_ref().err()).await {
                Err(error) if error.code == "agent.inputPending" => continue,
                result => break result.map(|_| ()),
            }
        }
    }
    /// The Agent task has ended. An execution still recorded as running has no
    /// worker any more and is failed here before its control is released.
    async fn settleAgent(&self, view: &AgentExecution, control: &Arc<Control>, result: Result<()>) {
        if let Err(error) = result {
            eprintln!("Agent {} ended: {}", view.id, error.code);
            if self
                .store
                .agentExecution(&view.sessionId, &view.agentId, &view.id)
                .await
                .is_ok_and(|execution| execution.state == AgentExecutionState::Running)
                && let Ok(journal) = self
                    .store
                    .agentJournal(
                        &view.sessionId,
                        &view.agentId,
                        &view.id,
                        control.cancel.clone(),
                    )
                    .await
            {
                crate::supervision::settled(
                    "Failing an abandoned Agent execution",
                    journal
                        .finishExecution(AgentExecutionState::Failed, Some(&error))
                        .await,
                );
            }
        }
        // Parent success leaves background children alive; all other normal exits
        // stop descendants. Host shutdown instead leaves explicit recovery records.
        if !self.shutdown.is_cancelled()
            && self
                .store
                .agentExecution(&view.sessionId, &view.agentId, &view.id)
                .await
                .is_ok_and(|execution| execution.state != AgentExecutionState::Completed)
            && let Ok(ids) = self
                .store
                .stopOriginAgents(&view.sessionId, "execution", &view.id)
                .await
        {
            crate::supervision::settled(
                "Stopping descendants of an ended Agent",
                self.stopAgentIds(&view.sessionId, &ids).await,
            );
        }
        self.agentControls.lock().await.remove(&view.id);
        crate::supervision::settled(
            "Settling the Session",
            self.store.settleSession(&view.sessionId).await,
        );
    }
}
/// How long a start waits for its Agent: the requested time, else the
/// foreground default, else not at all.
fn waitMs(mode: &AgentMode, requested: Option<u64>) -> u64 {
    requested.unwrap_or(if *mode == AgentMode::Foreground {
        crate::limits::AGENT_WAIT_MS
    } else {
        0
    })
}
