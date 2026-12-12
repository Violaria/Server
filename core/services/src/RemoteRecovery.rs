//! Reattach an original Run to a durable approval, provider operation or summary.
use crate::*;
impl ServerCore {
    pub(crate) fn StartRemoteRecovery(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Store = self.Store.clone();
        let Wake = self.RecoveryWake.clone();
        let Retry = crate::WakeTimers::Period(self.Config.Intervals.ScanRetryMs);
        self.Tasks.spawn(async move {
            // A Run becomes recoverable when it or its remote operation changes,
            // when its instance or route is enabled again, when its Session
            // resumes, or when its former worker has ended. Subscribed before the
            // first scan, so nothing in between is missed.
            let Subscribed = async {
                Ok::<_, Fault>((
                    Store.Subscribe(Topic::Runs).await?,
                    Store.Subscribe(Topic::GatewayConfiguration).await?,
                ))
            };
            let (mut Runs, mut Gateway) = match Subscribed.await {
                Ok(Subscribed) => Subscribed,
                Err(Error) => {
                    eprintln!("Remote Run recovery: {}", Error.Code);
                    return;
                }
            };
            loop {
                let Some(Host) = Weak.upgrade() else { break };
                let Unsettled = Host.RecoverRemoteRuns().await;
                drop(Host);
                tokio::select! {
                    _ = Shutdown.cancelled() => break,
                    _ = Runs.Changed() => {}
                    _ = Gateway.Changed() => {}
                    _ = Wake.notified() => {}
                    // A scan cut short by storage left Runs no change announces.
                    _ = tokio::time::sleep(Retry), if Unsettled => {}
                }
            }
        });
    }
    /// Offers every recoverable Run once. True when storage cut the scan short.
    async fn RecoverRemoteRuns(self: &Arc<Self>) -> bool {
        let mut After = 0;
        loop {
            let Page = match self.Store.RecoverableRemoteRuns(After, 32).await {
                Ok(Page) => Page,
                Err(Error) => {
                    eprintln!("Remote Run recovery: {}", Error.Code);
                    return true;
                }
            };
            let Some(Last) = Page.last() else {
                return false;
            };
            After = Last.0;
            for (_, Session, Run) in Page {
                if self.Shutdown.is_cancelled() {
                    return false;
                }
                match self.RecoverRemoteRun(&Session, &Run).await {
                    Ok(()) => {}
                    // Each of these is lifted by a change this loop is woken for,
                    // or stands until an operator changes the configuration.
                    Err(Error)
                        if matches!(
                            Error.Code.as_str(),
                            "Run.RecoveryConflict"
                                | "Run.Active"
                                | "Budget.Timeout"
                                | "Model.OperationContext"
                                | "Gateway.InstanceDisabled"
                                | "Gateway.RouteDisabled"
                        ) => {}
                    Err(Error) if crate::Supervision::StorageFault(&Error) => {
                        eprintln!("Remote Run {Run} recovery: {}", Error.Code);
                        return true;
                    }
                    Err(Error) => eprintln!("Remote Run {Run} recovery: {}", Error.Code),
                }
            }
        }
    }
    async fn RecoverRemoteRun(self: &Arc<Self>, Session: &str, Run: &str) -> Result<()> {
        let _Command = self.Sessions.Lock(Session).await;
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
        if self
            .Identity
            .CheckSandboxSnapshot(Session, &Snapshot)
            .await?
        {
            self.Store.RunDispatchCaller(Run).await?;
        }
        let Claimed = self.Store.RecoverRemoteRun(Session, Run).await?;
        self.SpawnRun(Session, &Claimed, Original, Snapshot, &View)
            .await;
        Ok(())
    }
}
