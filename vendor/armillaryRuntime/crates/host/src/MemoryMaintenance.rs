use crate::MemoryIndexMaintenance::Now;
use crate::*;
use ArmillaryCore::MemoryGeneration::GenerationBuild;

impl Host {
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
    pub(crate) fn StartMemoryCleanup(self: &Arc<Self>) {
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
                    eprintln!("Memory cleanup dispatcher: {}", Error.Code);
                    return;
                }
            };
            let mut Timer=tokio::time::interval(crate::WakeTimers::Period(Intervals.MemoryLeaseScanMs));Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select!{biased;_=Shutdown.cancelled()=>return,_=Timer.tick()=>{},_=Work.Changed()=>{}}
                let Some(Host)=Weak.upgrade() else{return};
                let (Lease,Target)=match Host.Store.ClaimMemoryIndexCleanup(Now()).await {Ok(Some(Claimed))=>Claimed,Ok(None)=>continue,Err(Error)=>{eprintln!("Memory cleanup dispatcher: {}",Error.Code);continue;}};
                let Renew=async {
                    let mut Timer=tokio::time::interval(crate::WakeTimers::Period(Intervals.LeaseRenewalMs));
                    loop {Timer.tick().await;if let Err(Error)=Host.Store.RenewMemoryIndexCleanup(&Lease,Now()).await {break Err(Error);}}
                };
                let Remove=async {match &Target {Some(Target)=>Host.MemoryIndexEngine().await?.Remove(Target).await,None=>Ok(())}};
                let Result=tokio::select!{biased;_=Shutdown.cancelled()=>return,Result=Renew=>Result,Result=Remove=>Result};
                if let Err(Error)=Host.Store.FinishMemoryIndexCleanup(&Lease,Now(),Result.as_ref().err().map(|Error|Error.Code.as_str())).await {eprintln!("Memory cleanup receipt: {}",Error.Code);}
            }
        });
    }
}
