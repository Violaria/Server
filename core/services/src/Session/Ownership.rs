//! A Session command takes its command lock first. If both control tables are
//! needed, Runs precede Agents. The storage transaction comes last.
use super::*;

impl SessionService {
    pub(crate) async fn OwnsRun(&self, Run: &str) -> bool {
        self.Controls.lock().await.contains_key(Run)
    }
    pub(crate) async fn Busy(&self, Session: &str) -> bool {
        self.Controls
            .lock()
            .await
            .values()
            .any(|(Owner, _)| Owner == Session)
    }
    /// The Runs of a Session that are at work in this process.
    pub(crate) async fn Working(&self, Session: &str) -> Vec<String> {
        self.Controls
            .lock()
            .await
            .iter()
            .filter(|(_, (Owner, _))| Owner == Session)
            .map(|(Run, _)| Run.clone())
            .collect()
    }
    pub(crate) async fn BeginRun(&self, Session: &str, Run: &str, Control: Arc<Control>) {
        self.Controls
            .lock()
            .await
            .insert(Run.into(), (Session.into(), Control));
    }
    pub(crate) async fn EndRun(&self, Run: &str) {
        self.Controls.lock().await.remove(Run);
    }
    pub(crate) async fn Control(&self, Run: &str) -> Option<Arc<Control>> {
        let Runs = self.Controls.lock().await;
        Runs.get(Run).map(|(_, Control)| Control.clone())
    }
    pub(crate) async fn CancelRun(&self, Run: &str) {
        if let Some((_, Control)) = self.Controls.lock().await.get(Run) {
            Control.Cancel.cancel();
        }
    }
    pub(crate) async fn Active(&self, Key: &str) -> Vec<Arc<Control>> {
        let Runs = self.Controls.lock().await;
        let Agents = self.AgentControls.lock().await;
        Runs.values()
            .chain(Agents.values())
            .filter(|(Session, _)| Session == Key)
            .map(|(_, Control)| Control.clone())
            .collect()
    }
    pub(crate) async fn Interrupt(&self) {
        for (_, Control) in self.Controls.lock().await.values() {
            Control.Interrupt();
        }
        for (_, Control) in self.AgentControls.lock().await.values() {
            Control.Interrupt();
        }
    }
    pub(crate) async fn BeginAgent(
        &self,
        View: &AgentExecution,
        Control: Arc<Control>,
        Claim: impl Future<Output = Result<bool>>,
    ) -> Result<bool> {
        let mut Agents = self.AgentControls.lock().await;
        if Agents.contains_key(&View.Id) || !Claim.await? {
            return Ok(false);
        }
        Agents.insert(View.Id.clone(), (View.SessionId.clone(), Control));
        Ok(true)
    }
    pub(crate) async fn EndAgent(&self, Id: &str) {
        self.AgentControls.lock().await.remove(Id);
    }
    pub(crate) async fn StopAgentIds(&self, Session: &str, Ids: &[String]) -> Result<()> {
        let Controls = self.AgentControls.lock().await;
        for Id in Ids {
            if let Some((_, Control)) = Controls.get(Id) {
                Control.Cancel.cancel();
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
}
