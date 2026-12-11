use crate::*;

fn Now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; capture timestamps only order events.
        .unwrap_or_default()
        .as_millis()
        .min(crate::Limits::ExactTimestampMs) as u64
}

impl Host {
    pub(crate) fn StartMemoryCapture(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Intervals = self.Config.Intervals;
        let Store = self.Store.clone();
        self.Tasks.spawn(async move {
            // New work arrives as a change; an expired lease or a due retry of
            // other work arrives only with the clock.
            let mut Work = match Store.Subscribe(Topic::MemoryWork).await {
                Ok(Work) => Work,
                Err(Error) => {
                    eprintln!("Memory capture dispatcher: {}", Error.Code);
                    return;
                }
            };
            let mut Clock =
                tokio::time::interval(crate::WakeTimers::Period(Intervals.MemoryLeaseScanMs));
            Clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { biased; _=Shutdown.cancelled()=>break, _=Clock.tick()=>{}, _=Work.Changed()=>{} }
                let Some(Host) = Weak.upgrade() else { break };
                // One bounded batch per tick yields to inference and ordinary
                // journal writes. This worker never starts an Agent Session.
                for _ in 0..8 {
                    if Shutdown.is_cancelled() {
                        break;
                    }
                    match Host.Store.ClaimMemoryCapture(Now(), crate::Limits::MemoryLeaseMs).await {
                        Ok(Some(Lease)) => {
                            if let Err(Error) =
                                Host.Store.CompleteMemoryCapture(&Lease, Now()).await
                            {
                                eprintln!("Memory capture {}: {}", Lease.Id, Error.Code);
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(Error) => {
                            eprintln!("Memory capture dispatcher: {}", Error.Code);
                            break;
                        }
                    }
                }
            }
        });
    }
}
