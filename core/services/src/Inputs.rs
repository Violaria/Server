use crate::*;

impl ServerCore {
    pub(crate) fn StartInputDispatch(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Store = self.Store.clone();
        let Wake = self.Sessions.InputSignal();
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
            self.Sessions.CancelForInput(Session).await?;
        }
        // A finishing Run retains ownership until its tools/jobs have settled.
        if self.Sessions.Busy(Session).await {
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
            TimeZone: None,
            CompactionWindow: First.Request.CompactionWindow.clone(),
            Controls: None,
            Compaction: None,
            Skill: First.Request.Skill.clone(),
            Input: First.Request.Input.clone(),
            AttemptOf: None,
            Driven: None,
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
