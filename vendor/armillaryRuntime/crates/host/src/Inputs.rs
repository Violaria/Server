use crate::*;

impl Host {
    pub async fn Inputs(&self, Caller: &Caller, Session: &str) -> Result<SessionInputList> {
        self.Reach(Caller, Session).await?;
        self.Store.Inputs(Session).await
    }
    pub async fn Input(&self, Caller: &Caller, Session: &str, Input: &str) -> Result<SessionInput> {
        self.Reach(Caller, Session).await?;
        self.Store.Input(Session, Input).await
    }
    pub async fn EnqueueInput(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionInputRequest,
    ) -> Result<SessionInput> {
        self.Reach(Caller, Session).await?;
        if Key.starts_with("cron:")
            || Key.starts_with("job-notice:")
            || Key.starts_with("session-message:")
        {
            return Err(Fault::New(
                "Idempotency.Reserved",
                "Notification keys are reserved",
            ));
        }
        let _Command = self.Sessions.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        let Item = if let Some(Saved) = self.Store.LookupInput(Session, Key, &Request).await? {
            Saved
        } else {
            let View = self.Store.Session(Session).await?;
            let Snapshot = if let Some(Head) = self.Store.FamilyHead(&View.Recipe).await? {
                Some(
                    self.FreezeSession(
                        Caller,
                        Session,
                        &Head,
                        &View.WorkspaceId,
                        View.Model.as_ref().map(|M| M.Id.as_str()),
                        View.Controls.as_ref(),
                    )
                    .await?
                    .0,
                )
            } else {
                None
            };
            self.Store
                .EnqueueInputWithSnapshot(Session, Key, &Request, Snapshot.as_ref(), Some(Caller))
                .await?
        };
        if Item.State == InputState::Pending
            && Item.Request.Priority == InputPriority::Now
            && self.Store.Session(Session).await?.State == SessionState::Active
        {
            self.CancelForInput(Session).await?;
        } else if Item.State == InputState::Pending
            && let Some(Run) = self.Store.UnsampledIdleCompaction(Session).await?
        {
            // An idle compaction only saves work for a later request; one that has not
            // started summarizing yields to the request that arrived.
            self.Store.RequestRunCancel(&Run).await?;
            if let Some((_, Control)) = self.Controls.lock().await.get(&Run) {
                Control.Cancel.cancel();
            }
        }
        Ok(Item)
    }
    pub async fn EnqueueJobNotice(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
    ) -> Result<SessionInput> {
        self.Reach(Caller, Session).await?;
        self.Store
            .EnqueueJobNotice(Session, Job, crate::Triggers::NowMs()?, Caller)
            .await
    }
    /// Sets what a Session does with messages from other Sessions.
    pub async fn SetSessionMessages(
        &self,
        Caller: &Caller,
        Session: &str,
        Update: ArmillaryProtocol::SessionMessagesUpdate,
    ) -> Result<SessionView> {
        let _Command = self.Sessions.Lock(Session).await;
        self.Reach(Caller, Session).await?;
        let View = self.Store.SetMessageMode(Session, &Update.Mode).await?;
        // Messages it held may now be served.
        self.InputWake.notify_one();
        Ok(View)
    }
    pub async fn WithdrawInput(
        &self,
        Caller: &Caller,
        Session: &str,
        Input: &str,
    ) -> Result<SessionInput> {
        self.Reach(Caller, Session).await?;
        self.Store.WithdrawInput(Session, Input).await
    }
    async fn CancelForInput(&self, Session: &str) -> Result<()> {
        self.Store.RequestSessionRunCancel(Session).await?;
        for (Owner, Control) in self.Controls.lock().await.values() {
            if Owner == Session {
                Control.Cancel.cancel();
            }
        }
        Ok(())
    }
    pub(crate) fn StartInputDispatch(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Store = self.Store.clone();
        let Wake = self.InputWake.clone();
        let Retry = crate::WakeTimers::Period(self.Config.Intervals.ScanRetryMs);
        self.Tasks.spawn(async move {
            // A queue becomes servable when an input arrives, when the Jobs and
            // Agents of an ended Run settle, or when the Host releases or resumes
            // the Session. Subscribed before the first scan, so nothing is missed.
            let Subscribed = async {
                Ok::<_, Fault>((
                    Store.Subscribe(Topic::SessionInputs).await?,
                    Store.Subscribe(Topic::Jobs).await?,
                    Store.Subscribe(Topic::AgentExecutions).await?,
                ))
            };
            let (mut Inputs, mut Jobs, mut Agents) = match Subscribed.await {
                Ok(Subscribed) => Subscribed,
                Err(Error) => {
                    eprintln!("Input dispatch: {}", Error.Code);
                    return;
                }
            };
            loop {
                let Some(Host) = Weak.upgrade() else { break };
                let Scanned = Host.DispatchInputs().await;
                drop(Host);
                if let Err(Error) = &Scanned {
                    eprintln!("Input dispatch: {}", Error.Code);
                }
                tokio::select! {
                    _ = Shutdown.cancelled() => break,
                    _ = Inputs.Changed() => {}
                    _ = Jobs.Changed() => {}
                    _ = Agents.Changed() => {}
                    _ = Wake.notified() => {}
                    // A failed scan left pending inputs behind that no change announces.
                    _ = tokio::time::sleep(Retry), if Scanned.is_err() => {}
                }
            }
        });
    }
    async fn DispatchInputs(self: &Arc<Self>) -> Result<()> {
        // Each Session's queue is dispatched alone: an unreadable queue leaves
        // the others served. The scan reports the last fault so that its caller
        // looks again.
        let mut Outcome = Ok(());
        for Session in self.Store.InputSessions().await? {
            if self.Shutdown.is_cancelled() {
                break;
            }
            if let Err(Error) = self.DispatchSessionInputs(&Session).await {
                eprintln!("Input dispatch for {Session}: {}", Error.Code);
                Outcome = Err(Error);
            }
        }
        Outcome
    }
    async fn DispatchSessionInputs(self: &Arc<Self>, Session: &str) -> Result<()> {
        let mut Items = self.Store.Inputs(Session).await?.Pending;
        if self.Store.DeviceAway(Session).await? {
            Items.retain(|Input| Input.Request.WhenOnline != Some(true));
        }
        if Items.is_empty() {
            return Ok(());
        }
        // Messages alone wait for the operator when the Session holds them or
        // when they alone started its latest Runs.
        if Items.iter().all(ArmillaryStore::IsMessage)
            && self.Store.MessagesWait(Session).await?.is_some()
        {
            return Ok(());
        }
        if Items
            .iter()
            .any(|Input| Input.Request.Priority == InputPriority::Now)
        {
            self.CancelForInput(Session).await?;
        }
        // A finishing Run retains ownership until its tools/jobs have settled.
        if self
            .Controls
            .lock()
            .await
            .values()
            .any(|(Owner, _)| Owner == Session)
        {
            return Ok(());
        }
        let (Caller, Batch) = match self.Store.NextInputBatch(Session).await {
            Ok(Some(Batch)) => Batch,
            Ok(None) => return Ok(()),
            Err(Error) if crate::Supervision::StorageFault(&Error) => return Err(Error),
            Err(Error) => return self.Store.BlockInputs(Session, Some(&Error.Code)).await,
        };
        let First = &Batch[0];
        let Request = RunRequest {
            CompactionWindow: First.Request.CompactionWindow.clone(),
            Controls: None,
            Compaction: None,
            Skill: First.Request.Skill.clone(),
            Input: First.Request.Input.clone(),
            AttemptOf: None,
            Workflow: None,
            Attachments: None,
        };
        let Key = format!("queue:{}", First.Id);
        match self
            .StartSelected(
                &Caller,
                ExecutionActor::Host(HostActor {
                    Kind: "Host".into(),
                    Task: "sessionInputs".into(),
                }),
                Session,
                &Key,
                Request,
                Some(Batch),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(Error)
                if matches!(
                    Error.Code.as_str(),
                    "Input.ChangedConflict"
                        | "Input.Settling"
                        | "Session.NotActive"
                        | "Server.Stopping"
                ) =>
            {
                Ok(())
            }
            // A storage fault decides nothing about the queue: it stays open.
            Err(Error) if crate::Supervision::StorageFault(&Error) => Err(Error),
            Err(Error) => self.Store.BlockInputs(Session, Some(&Error.Code)).await,
        }
    }
}
