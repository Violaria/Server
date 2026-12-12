//! Durable cancellation is independent of the cancelled Session worker's control.
use super::*;
fn Now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero, which makes every cleanup due.
        .unwrap_or_default()
        .as_millis() as u64
}
impl GatewayService {
    pub(crate) fn StartRemoteCleanup(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Intervals = self.Config.Intervals;
        self.Tasks.spawn(async move {
            let mut Clock = tokio::time::interval(crate::WakeTimers::Period(Intervals.RemoteCleanupMs));
            Clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut After = 0;
            loop {
                tokio::select! { _ = Shutdown.cancelled() => break, _ = Clock.tick() => {} }
                let Some(Gateway) = Weak.upgrade() else { break };
                let Page = match Gateway.Store.RemoteCleanupPage(After, 32, Now()).await {
                    Ok(Page) => Page,
                    Err(Error) => {
                        eprintln!("Remote cleanup scan: {}", Error.Code);
                        continue;
                    }
                };
                After = Page.last().map_or(0, |Row| Row.0);
                let mut Work = tokio::task::JoinSet::new();
                for (_, Id) in Page {
                    if Shutdown.is_cancelled() { break; }
                    if Work.len() == 4 {
                        tokio::select! { _ = Shutdown.cancelled() => break, _ = Work.join_next() => {} }
                    }
                    let Gateway = Gateway.clone();
                    Work.spawn(async move { Gateway.CleanupRemoteAttempt(&Id).await; });
                }
                while !Work.is_empty() {
                    tokio::select! { _ = Shutdown.cancelled() => { Work.abort_all(); break; }, _ = Work.join_next() => {} }
                }
                // JoinSet aborts any in-flight bounded HTTP cleanup on shutdown.
            }
        });
    }
    async fn CleanupRemoteAttempt(&self, Id: &str) {
        let Result = tokio::select! {
            biased;
            _ = self.Shutdown.cancelled() => return,
            // A cleanup that outlives its transport deadline is recorded as a fault and retried.
            Result = tokio::time::timeout(Duration::from_secs(10), self.Inference.CleanupOperation(Id)) => Result.unwrap_or_else(|_| Err(Fault::New("Model.CleanupTimeout", "Remote cleanup exceeded its transport deadline"))),
        };
        let (Code, Retry) = match &Result {
            Ok(true) => return,
            Ok(false) => (None, None),
            Err(Error) => {
                eprintln!("Remote cleanup {Id}: {}", Error.Code);
                (
                    Some(Error.Code.as_str()),
                    Error
                        .Inference
                        .as_ref()
                        .and_then(|Failure| Failure.RetryAfterMs),
                )
            }
        };
        if let Err(Error) = self.Store.RecordRemoteCleanup(Id, Code, Retry, Now()).await {
            eprintln!("Remote cleanup receipt {Id}: {}", Error.Code);
        }
    }
}
