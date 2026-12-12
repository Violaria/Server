use super::*;
use crate::MemoryIndexMaintenance::Now;
use ArmillaryServerPorts::MemoryGeneration::GenerationBuild;

impl MemoryService {
    pub async fn InspectMemoryIndex(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
    ) -> Result<Option<GenerationBuild>> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        let Some(Build) = self
            .Store
            .PublishedMemoryGeneration(&Archive, Workspace)
            .await?
        else {
            return Ok(None);
        };
        if let Some(Snapshot) = &Build.Snapshot
            && let Err(Error) = self.MemoryIndexEngine().await?.Verify(Snapshot).await
        {
            self.MemoryVerified
                .lock()
                .await
                .remove(&Snapshot.Target.Generation);
            self.Store.InvalidateMemoryIndex(Snapshot).await?;
            return Err(Fault::New(
                "Memory.IndexCorrupt",
                "Derived index is unavailable or corrupt; originals remain archived",
            )
            .Param("Cause", Error.Code));
        }
        Ok(Some(Build))
    }
    pub async fn CleanupMemoryIndexes(&self, Archive: &VersionRef, Workspace: &str) -> Result<u64> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store
            .RequestMemoryIndexCleanup(&Archive, Workspace)
            .await
    }
    pub(super) async fn CleanupIndex(&self, Shutdown: &CancellationToken) -> Result<()> {
        let Some((Lease, Target)) = self.Store.ClaimMemoryIndexCleanup(Now()).await? else {
            return Ok(());
        };
        let Renew = async {
            let mut Timer = tokio::time::interval(crate::WakeTimers::Period(
                self.Config.Intervals.LeaseRenewalMs,
            ));
            loop {
                Timer.tick().await;
                if let Err(Error) = self.Store.RenewMemoryIndexCleanup(&Lease, Now()).await {
                    break Err(Error);
                }
            }
        };
        let Remove = async {
            match &Target {
                Some(Target) => self.MemoryIndexEngine().await?.Remove(Target).await,
                None => Ok(()),
            }
        };
        let Result = tokio::select! {biased;_=Shutdown.cancelled()=>return Ok(()),Result=Renew=>Result,Result=Remove=>Result};
        self.Store
            .FinishMemoryIndexCleanup(
                &Lease,
                Now(),
                Result.as_ref().err().map(|Error| Error.Code.as_str()),
            )
            .await?;
        Ok(())
    }
}
