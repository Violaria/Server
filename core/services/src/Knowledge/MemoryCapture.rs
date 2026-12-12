//! Each operation owns a single lease. The schedule decides when to claim another.
use super::MemoryIndexMaintenance::Now;
use super::*;
use ArmillaryServerPorts::Orchestration::{
    BackgroundServices, ChangeSignal, Maintenance, Schedule,
};

struct Changes(Subscription);

#[async_trait::async_trait]
impl ChangeSignal for Changes {
    async fn Changed(&mut self) {
        self.0.Changed().await;
    }
}

impl MemoryService {
    pub(crate) async fn RegisterMaintenance(
        self: &Arc<Self>,
        Schedule: &dyn Schedule,
        Background: &mut BackgroundServices,
    ) -> Result<()> {
        let Intervals = self.Config.Intervals;
        let Subscribe = || async {
            let Signal = Changes(self.Store.Subscribe(Topic::MemoryWork).await?);
            Ok::<Box<dyn ChangeSignal>, Fault>(Box::new(Signal))
        };
        Schedule.Memory(
            Background,
            self.clone(),
            WakeTimers::Period(Intervals.MemoryLeaseScanMs),
            WakeTimers::Period(Intervals.MemoryIndexUpkeepMs),
            [Subscribe().await?, Subscribe().await?, Subscribe().await?],
        )
    }
}

#[async_trait::async_trait]
impl Maintenance for MemoryService {
    async fn Capture(&self) -> Result<bool> {
        let Some(Lease) = self
            .Store
            .ClaimMemoryCapture(Now(), crate::Limits::MemoryLeaseMs)
            .await?
        else {
            return Ok(false);
        };
        self.Store.CompleteMemoryCapture(&Lease, Now()).await?;
        Ok(true)
    }

    async fn Generate(&self, Shutdown: &CancellationToken) -> Result<bool> {
        self.GenerateIndex(Shutdown).await
    }
    async fn Upkeep(&self) -> Result<()> {
        self.UpkeepMemoryIndexes().await
    }
    async fn Cleanup(&self, Shutdown: &CancellationToken) -> Result<()> {
        self.CleanupIndex(Shutdown).await
    }
}
