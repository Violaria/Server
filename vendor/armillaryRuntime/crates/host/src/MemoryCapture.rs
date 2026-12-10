use crate::*;

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; capture timestamps only order events.
        .unwrap_or_default()
        .as_millis()
        .min(crate::Limits::EXACT_TIMESTAMP_MS) as u64
}

impl Host {
    pub(crate) fn startMemoryCapture(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        let store = self.store.clone();
        self.tasks.spawn(async move {
            // New work arrives as a change; an expired lease or a due retry of
            // other work arrives only with the clock.
            let mut work = match store.subscribe(Topic::MemoryWork).await {
                Ok(work) => work,
                Err(error) => {
                    eprintln!("Memory capture dispatcher: {}", error.code);
                    return;
                }
            };
            let mut clock =
                tokio::time::interval(crate::WakeTimers::period(intervals.memoryLeaseScanMs));
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { biased; _=shutdown.cancelled()=>break, _=clock.tick()=>{}, _=work.changed()=>{} }
                let Some(host) = weak.upgrade() else { break };
                // One bounded batch per tick yields to inference and ordinary
                // journal writes. This worker never starts an Agent Session.
                for _ in 0..8 {
                    if shutdown.is_cancelled() {
                        break;
                    }
                    match host.store.claimMemoryCapture(now(), crate::Limits::MEMORY_LEASE_MS).await {
                        Ok(Some(lease)) => {
                            if let Err(error) =
                                host.store.completeMemoryCapture(&lease, now()).await
                            {
                                eprintln!("Memory capture {}: {}", lease.id, error.code);
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            eprintln!("Memory capture dispatcher: {}", error.code);
                            break;
                        }
                    }
                }
            }
        });
    }
}
