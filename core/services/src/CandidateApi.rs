use crate::*;

impl ServerCore {
    pub async fn ModelCandidateSelections(
        &self,
        Caller: &Caller,
        Session: &str,
        After: u64,
    ) -> Result<ModelSelectionPage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.ModelCandidateSelections(Session, After).await
    }
    pub async fn ModelCandidateDetail(
        &self,
        Caller: &Caller,
        Session: &str,
        Attempt: &str,
    ) -> Result<ModelSelectionDetail> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.ModelCandidateDetail(Session, Attempt).await
    }
    pub async fn DecideModelCandidate(
        &self,
        Caller: &Caller,
        Session: &str,
        Attempt: &str,
        Decision: &ModelCandidateDecision,
    ) -> Result<ModelSelectionSummary> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store
            .DecideModelCandidate(Session, Attempt, Decision)
            .await
    }
    pub async fn RecoverRunCandidates(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Run: &str,
        Key: &str,
        Request: &RunCandidateRecoveryRequest,
    ) -> Result<RunView> {
        self.Identity.Reach(Caller, Session).await?;
        let _Command = self.Sessions.Lock(Session).await;
        if let Some(Saved) = self
            .Store
            .LookupRunCandidateRecovery(Session, Run, Key, Request)
            .await?
        {
            return Ok(Saved);
        }
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        if self.Sessions.OwnsRun(Run).await {
            return Err(Fault::New(
                "Run.Active",
                "Original Run worker has not stopped",
            ));
        }
        let View = self.Store.Session(Session).await?;
        let Original = self.Store.RunRequest(Session, Run).await?;
        let Snapshot = self.Store.RunSnapshot(Run).await?;
        self.Configuration.ValidateSnapshot(&Snapshot)?;
        let (Run, Accepted) = self
            .Store
            .RecoverRunCandidates(Session, Run, Key, Request)
            .await?;
        if Accepted {
            self.SpawnRun(Session, &Run, Original, Snapshot, &View)
                .await;
        }
        Ok(Run)
    }
}
