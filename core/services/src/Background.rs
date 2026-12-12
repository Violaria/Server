//! The Host owns the lifetime of registered periodic services.
use crate::*;
use ArmillaryServerPorts::Orchestration::BackgroundServices;

pub(super) fn Start(
    Services: BackgroundServices,
    Tasks: &TaskTracker,
    Shutdown: &CancellationToken,
) {
    for (Name, Entry) in Services.IntoEntries() {
        let ArmillaryServerPorts::Orchestration::Registration {
            Every,
            Service,
            mut Signal,
        } = Entry;
        let Stop = Shutdown.child_token();
        Tasks.spawn(async move {
            let mut Ticks = tokio::time::interval(Every);
            Ticks.set_missed_tick_behavior(if Signal.is_some() {
                tokio::time::MissedTickBehavior::Delay
            } else {
                tokio::time::MissedTickBehavior::Skip
            });
            loop {
                tokio::select! {
                    biased;
                    _ = Stop.cancelled() => break,
                    _ = Ticks.tick() => {}
                    _ = async {
                        match Signal.as_mut() {
                            Some(Watch) => Watch.Changed().await,
                            None => std::future::pending().await,
                        }
                    } => {}
                }
                // Finish the current transaction on shutdown. The service gets
                // its own cancellation token and cannot cancel its siblings.
                if let Err(Error) = Service.Wake(Stop.child_token()).await {
                    eprintln!("{Name}: {}", Error.Code);
                }
            }
        });
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use ArmillaryServerPorts::Orchestration::BackgroundService;
    use tokio::sync::Semaphore;

    struct Worker {
        Started: Semaphore,
        Ended: Semaphore,
    }
    #[async_trait::async_trait]
    impl BackgroundService for Worker {
        async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
            self.Started.add_permits(1);
            Shutdown.cancelled().await;
            self.Ended.add_permits(1);
            Ok(())
        }
    }

    #[tokio::test]
    async fn SupervisionWakesOnceAndWaitsForTheActiveServiceToStop() {
        let Tasks = TaskTracker::new();
        let Shutdown = CancellationToken::new();
        let Worker = Arc::new(Worker {
            Started: Semaphore::new(0),
            Ended: Semaphore::new(0),
        });
        let mut Services = BackgroundServices::default();
        let Tick = Duration::from_millis(1);
        assert!(
            Services
                .Register("worker", Duration::ZERO, Worker.clone())
                .is_err()
        );
        Services.Register("worker", Tick, Worker.clone()).unwrap();
        assert!(Services.Register("worker", Tick, Worker.clone()).is_err());
        Start(Services, &Tasks, &Shutdown);
        Tasks.close();
        tokio::time::timeout(Duration::from_secs(2), Worker.Started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        Shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(2), Tasks.wait())
            .await
            .unwrap();
        assert_eq!(Worker.Started.available_permits(), 0);
        assert_eq!(Worker.Ended.available_permits(), 1);

        let mut Late = BackgroundServices::default();
        Late.Register("late", Tick, Worker.clone()).unwrap();
        Start(Late, &Tasks, &Shutdown);
        Tasks.wait().await;
        assert_eq!(Worker.Started.available_permits(), 0);
    }
}
