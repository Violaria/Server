//! Durable cancellation is independent of the cancelled Session worker's control.
use crate::*;
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero, which makes every cleanup due.
        .unwrap_or_default()
        .as_millis() as u64
}
impl Host {
    pub(crate) fn startRemoteCleanup(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        self.tasks.spawn(async move {
            let mut clock = tokio::time::interval(crate::WakeTimers::period(intervals.remoteCleanupMs));
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut after = 0;
            loop {
                tokio::select! { _ = shutdown.cancelled() => break, _ = clock.tick() => {} }
                let Some(host) = weak.upgrade() else { break };
                let page = match host.store.remoteCleanupPage(after, 32, now()).await {
                    Ok(page) => page,
                    Err(error) => {
                        eprintln!("Remote cleanup scan: {}", error.code);
                        continue;
                    }
                };
                after = page.last().map_or(0, |row| row.0);
                let mut work = tokio::task::JoinSet::new();
                for (_, id) in page {
                    if shutdown.is_cancelled() { break; }
                    if work.len() == 4 {
                        tokio::select! { _ = shutdown.cancelled() => break, _ = work.join_next() => {} }
                    }
                    let host = host.clone();
                    work.spawn(async move { host.cleanupRemoteAttempt(&id).await; });
                }
                while !work.is_empty() {
                    tokio::select! { _ = shutdown.cancelled() => { work.abort_all(); break; }, _ = work.join_next() => {} }
                }
                // JoinSet aborts any in-flight bounded HTTP cleanup on shutdown.
            }
        });
    }
    async fn cleanupRemoteAttempt(&self, id: &str) {
        let result = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => return,
            // A cleanup that outlives its transport deadline is recorded as a fault and retried.
            result = tokio::time::timeout(Duration::from_secs(10), self.inference.cleanupOperation(id)) => result.unwrap_or_else(|_| Err(Fault::new("model.cleanupTimeout", "Remote cleanup exceeded its transport deadline"))),
        };
        let (code, retry) = match &result {
            Ok(true) => return,
            Ok(false) => (None, None),
            Err(error) => {
                eprintln!("Remote cleanup {id}: {}", error.code);
                (
                    Some(error.code.as_str()),
                    error
                        .inference
                        .as_ref()
                        .and_then(|failure| failure.retryAfterMs),
                )
            }
        };
        if let Err(error) = self.store.recordRemoteCleanup(id, code, retry, now()).await {
            eprintln!("Remote cleanup receipt {id}: {}", error.code);
        }
    }
}
