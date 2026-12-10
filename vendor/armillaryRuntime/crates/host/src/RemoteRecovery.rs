//! Reattach an original Run to a durable approval, provider operation or summary.
use crate::*;
impl Host {
    pub(crate) fn startRemoteRecovery(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let store = self.store.clone();
        let wake = self.recoveryWake.clone();
        let retry = crate::WakeTimers::period(self.config.intervals.scanRetryMs);
        self.tasks.spawn(async move {
            // A Run becomes recoverable when it or its remote operation changes,
            // when its instance or route is enabled again, when its Session
            // resumes, or when its former worker has ended. Subscribed before the
            // first scan, so nothing in between is missed.
            let subscribed = async {
                Ok::<_, Fault>((
                    store.subscribe(Topic::Runs).await?,
                    store.subscribe(Topic::GatewayConfiguration).await?,
                ))
            };
            let (mut runs, mut gateway) = match subscribed.await {
                Ok(subscribed) => subscribed,
                Err(error) => {
                    eprintln!("Remote Run recovery: {}", error.code);
                    return;
                }
            };
            loop {
                let Some(host) = weak.upgrade() else { break };
                let unsettled = host.recoverRemoteRuns().await;
                drop(host);
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = runs.changed() => {}
                    _ = gateway.changed() => {}
                    _ = wake.notified() => {}
                    // A scan cut short by storage left Runs no change announces.
                    _ = tokio::time::sleep(retry), if unsettled => {}
                }
            }
        });
    }
    /// Offers every recoverable Run once. True when storage cut the scan short.
    async fn recoverRemoteRuns(self: &Arc<Self>) -> bool {
        let mut after = 0;
        loop {
            let page = match self.store.recoverableRemoteRuns(after, 32).await {
                Ok(page) => page,
                Err(error) => {
                    eprintln!("Remote Run recovery: {}", error.code);
                    return true;
                }
            };
            let Some(last) = page.last() else {
                return false;
            };
            after = last.0;
            for (_, session, run) in page {
                if self.shutdown.is_cancelled() {
                    return false;
                }
                match self.recoverRemoteRun(&session, &run).await {
                    Ok(()) => {}
                    // Each of these is lifted by a change this loop is woken for,
                    // or stands until an operator changes the configuration.
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "run.recoveryConflict"
                                | "run.active"
                                | "budget.timeout"
                                | "model.operationContext"
                                | "gateway.instanceDisabled"
                                | "gateway.routeDisabled"
                        ) => {}
                    Err(error) if crate::Supervision::storageFault(&error) => {
                        eprintln!("Remote Run {run} recovery: {}", error.code);
                        return true;
                    }
                    Err(error) => eprintln!("Remote Run {run} recovery: {}", error.code),
                }
            }
        }
    }
    async fn recoverRemoteRun(self: &Arc<Self>, session: &str, run: &str) -> Result<()> {
        let _command = self.sessions.lock(session).await;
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
        let claimed = self.store.recoverRemoteRun(session, run).await?;
        self.spawnRun(session, &claimed, original, snapshot, &view)
            .await;
        Ok(())
    }
}
