use super::*;
impl SessionService {
    pub async fn Inputs(&self, Caller: &Caller, Session: &str) -> Result<SessionInputList> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Inputs(Session).await
    }
    pub async fn Input(&self, Caller: &Caller, Session: &str, Input: &str) -> Result<SessionInput> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Input(Session, Input).await
    }
    pub async fn EnqueueInput(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionInputRequest,
    ) -> Result<SessionInput> {
        self.Identity.Reach(Caller, Session).await?;
        if Key.starts_with("cron:")
            || Key.starts_with("job-notice:")
            || Key.starts_with("session-message:")
        {
            return Err(Fault::New(
                "Idempotency.Reserved",
                "Notification keys are reserved",
            ));
        }
        let _Command = self.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        let Item = if let Some(Saved) = self.Store.LookupInput(Session, Key, &Request).await? {
            Saved
        } else {
            let View = self.Store.Session(Session).await?;
            let Snapshot = if let Some(Head) = self.Store.FamilyHead(&View.Recipe).await? {
                Some(
                    self.Configuration
                        .FreezeSession(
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
            self.CancelRun(&Run).await;
        }
        Ok(Item)
    }
    pub async fn EnqueueJobNotice(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
    ) -> Result<SessionInput> {
        self.Identity.Reach(Caller, Session).await?;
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
        let _Command = self.Lock(Session).await;
        self.Identity.Reach(Caller, Session).await?;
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
        self.Identity.Reach(Caller, Session).await?;
        self.Store.WithdrawInput(Session, Input).await
    }
    pub(crate) async fn CancelForInput(&self, Session: &str) -> Result<()> {
        self.Store.RequestSessionRunCancel(Session).await?;
        for (Owner, Control) in self.Controls.lock().await.values() {
            if Owner == Session {
                Control.Cancel.cancel();
            }
        }
        Ok(())
    }
}
