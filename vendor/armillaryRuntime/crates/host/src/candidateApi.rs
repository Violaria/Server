use crate::*;

impl Host {
    pub async fn modelCandidateSelections(
        &self,
        caller: &Caller,
        session: &str,
        after: u64,
    ) -> Result<ModelSelectionPage> {
        self.reach(caller, session).await?;
        self.store.modelCandidateSelections(session, after).await
    }
    pub async fn modelCandidateDetail(
        &self,
        caller: &Caller,
        session: &str,
        attempt: &str,
    ) -> Result<ModelSelectionDetail> {
        self.reach(caller, session).await?;
        self.store.modelCandidateDetail(session, attempt).await
    }
    pub async fn decideModelCandidate(
        &self,
        caller: &Caller,
        session: &str,
        attempt: &str,
        decision: &ModelCandidateDecision,
    ) -> Result<ModelSelectionSummary> {
        self.reach(caller, session).await?;
        self.store
            .decideModelCandidate(session, attempt, decision)
            .await
    }
    pub async fn recoverRunCandidates(
        self: &Arc<Self>,
        caller: &Caller,
        session: &str,
        run: &str,
        key: &str,
        request: &RunCandidateRecoveryRequest,
    ) -> Result<RunView> {
        self.reach(caller, session).await?;
        let _command = self.sessions.lock(session).await;
        if let Some(saved) = self
            .store
            .lookupRunCandidateRecovery(session, run, key, request)
            .await?
        {
            return Ok(saved);
        }
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        if self.controls.lock().await.contains_key(run) {
            return Err(Fault::new(
                "run.active",
                "Original Run worker has not stopped",
            ));
        }
        let view = self.store.session(session).await?;
        let original = self.store.runRequest(session, run).await?;
        let snapshot = self.store.runSnapshot(run).await?;
        self.validateSnapshot(&snapshot)?;
        self.tools.validateAccess(&snapshot, &view.workspaceId)?;
        let (run, accepted) = self
            .store
            .recoverRunCandidates(session, run, key, request)
            .await?;
        if accepted {
            self.spawnRun(session, &run, original, snapshot, &view)
                .await;
        }
        Ok(run)
    }
}
