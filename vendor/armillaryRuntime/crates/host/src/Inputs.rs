use crate::*;

impl Host {
    pub async fn inputs(&self, caller: &Caller, session: &str) -> Result<SessionInputList> {
        self.reach(caller, session).await?;
        self.store.inputs(session).await
    }
    pub async fn input(&self, caller: &Caller, session: &str, input: &str) -> Result<SessionInput> {
        self.reach(caller, session).await?;
        self.store.input(session, input).await
    }
    pub async fn enqueueInput(
        &self,
        caller: &Caller,
        session: &str,
        key: &str,
        request: SessionInputRequest,
    ) -> Result<SessionInput> {
        self.reach(caller, session).await?;
        if key.starts_with("cron:") || key.starts_with("job-notice:") {
            return Err(Fault::new(
                "idempotency.reserved",
                "Notification keys are reserved",
            ));
        }
        let _command = self.sessions.lock(session).await;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        let item = if let Some(saved) = self.store.lookupInput(session, key, &request).await? {
            saved
        } else {
            let view = self.store.session(session).await?;
            let snapshot = if let Some(head) = self.store.familyHead(&view.recipe).await? {
                Some(
                    self.freezeSession(
                        caller,
                        session,
                        &head,
                        &view.workspaceId,
                        view.model.as_ref().map(|m| m.id.as_str()),
                        view.controls.as_ref(),
                    )
                    .await?
                    .0,
                )
            } else {
                None
            };
            self.store
                .enqueueInputWithSnapshot(session, key, &request, snapshot.as_ref(), Some(caller))
                .await?
        };
        if item.state == InputState::Pending
            && item.request.priority == InputPriority::Now
            && self.store.session(session).await?.state == SessionState::Active
        {
            self.cancelForInput(session).await?;
        } else if item.state == InputState::Pending
            && let Some(run) = self.store.unsampledIdleCompaction(session).await?
        {
            // An idle compaction only saves work for a later request; one that has not
            // started summarizing yields to the request that arrived.
            self.store.requestRunCancel(&run).await?;
            if let Some((_, control)) = self.controls.lock().await.get(&run) {
                control.cancel.cancel();
            }
        }
        Ok(item)
    }
    pub async fn enqueueJobNotice(
        &self,
        caller: &Caller,
        session: &str,
        job: &str,
    ) -> Result<SessionInput> {
        self.reach(caller, session).await?;
        self.store
            .enqueueJobNotice(session, job, crate::Triggers::nowMs()?, caller)
            .await
    }
    pub async fn withdrawInput(
        &self,
        caller: &Caller,
        session: &str,
        input: &str,
    ) -> Result<SessionInput> {
        self.reach(caller, session).await?;
        self.store.withdrawInput(session, input).await
    }
    async fn cancelForInput(&self, session: &str) -> Result<()> {
        self.store.requestSessionRunCancel(session).await?;
        for (owner, control) in self.controls.lock().await.values() {
            if owner == session {
                control.cancel.cancel();
            }
        }
        Ok(())
    }
    pub(crate) fn startInputDispatch(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let store = self.store.clone();
        let wake = self.inputWake.clone();
        let retry = crate::WakeTimers::period(self.config.intervals.scanRetryMs);
        self.tasks.spawn(async move {
            // A queue becomes servable when an input arrives, when the Jobs and
            // Agents of an ended Run settle, or when the Host releases or resumes
            // the Session. Subscribed before the first scan, so nothing is missed.
            let subscribed = async {
                Ok::<_, Fault>((
                    store.subscribe(Topic::SessionInputs).await?,
                    store.subscribe(Topic::Jobs).await?,
                    store.subscribe(Topic::AgentExecutions).await?,
                ))
            };
            let (mut inputs, mut jobs, mut agents) = match subscribed.await {
                Ok(subscribed) => subscribed,
                Err(error) => {
                    eprintln!("Input dispatch: {}", error.code);
                    return;
                }
            };
            loop {
                let Some(host) = weak.upgrade() else { break };
                let scanned = host.dispatchInputs().await;
                drop(host);
                if let Err(error) = &scanned {
                    eprintln!("Input dispatch: {}", error.code);
                }
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = inputs.changed() => {}
                    _ = jobs.changed() => {}
                    _ = agents.changed() => {}
                    _ = wake.notified() => {}
                    // A failed scan left pending inputs behind that no change announces.
                    _ = tokio::time::sleep(retry), if scanned.is_err() => {}
                }
            }
        });
    }
    async fn dispatchInputs(self: &Arc<Self>) -> Result<()> {
        // Each Session's queue is dispatched alone: an unreadable queue leaves
        // the others served. The scan reports the last fault so that its caller
        // looks again.
        let mut outcome = Ok(());
        for session in self.store.inputSessions().await? {
            if self.shutdown.is_cancelled() {
                break;
            }
            if let Err(error) = self.dispatchSessionInputs(&session).await {
                eprintln!("Input dispatch for {session}: {}", error.code);
                outcome = Err(error);
            }
        }
        outcome
    }
    async fn dispatchSessionInputs(self: &Arc<Self>, session: &str) -> Result<()> {
        let mut items = self.store.inputs(session).await?.pending;
        if self.store.computerAway(session).await? {
            items.retain(|input| input.request.whenOnline != Some(true));
        }
        if items.is_empty() {
            return Ok(());
        }
        if items
            .iter()
            .any(|input| input.request.priority == InputPriority::Now)
        {
            self.cancelForInput(session).await?;
        }
        // A finishing Run retains ownership until its tools/jobs have settled.
        if self
            .controls
            .lock()
            .await
            .values()
            .any(|(owner, _)| owner == session)
        {
            return Ok(());
        }
        let (caller, batch) = match self.store.nextInputBatch(session).await {
            Ok(Some(batch)) => batch,
            Ok(None) => return Ok(()),
            Err(error) if crate::Supervision::storageFault(&error) => return Err(error),
            Err(error) => return self.store.blockInputs(session, Some(&error.code)).await,
        };
        let first = &batch[0];
        let request = RunRequest {
            compactionWindow: first.request.compactionWindow.clone(),
            controls: None,
            compaction: None,
            skill: first.request.skill.clone(),
            input: first.request.input.clone(),
            attemptOf: None,
            workflow: None,
            attachments: None,
        };
        let key = format!("queue:{}", first.id);
        match self
            .startSelected(
                &caller,
                ExecutionActor::Host(HostActor {
                    kind: "host".into(),
                    task: "sessionInputs".into(),
                }),
                session,
                &key,
                request,
                Some(batch),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "input.changedConflict"
                        | "input.settling"
                        | "session.notActive"
                        | "server.stopping"
                ) =>
            {
                Ok(())
            }
            // A storage fault decides nothing about the queue: it stays open.
            Err(error) if crate::Supervision::storageFault(&error) => Err(error),
            Err(error) => self.store.blockInputs(session, Some(&error.code)).await,
        }
    }
}
