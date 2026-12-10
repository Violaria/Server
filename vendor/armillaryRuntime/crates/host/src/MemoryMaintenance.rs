use crate::MemoryIndexMaintenance::now;
use crate::*;
use ArmillaryCore::MemoryGeneration::GenerationBuild;

impl Host {
    pub async fn inspectMemoryIndex(
        &self,
        archive: &VersionRef,
        workspace: &str,
    ) -> Result<Option<GenerationBuild>> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        let Some(build) = self
            .store
            .publishedMemoryGeneration(&archive, workspace)
            .await?
        else {
            return Ok(None);
        };
        if let Some(snapshot) = &build.snapshot
            && let Err(error) = self.memoryIndexEngine().await?.verify(snapshot).await
        {
            self.memoryVerified
                .lock()
                .await
                .remove(&snapshot.target.generation);
            self.store.invalidateMemoryIndex(snapshot).await?;
            return Err(Fault::new(
                "memory.indexCorrupt",
                "Derived index is unavailable or corrupt; originals remain archived",
            )
            .param("cause", error.code));
        }
        Ok(Some(build))
    }
    pub async fn cleanupMemoryIndexes(&self, archive: &VersionRef, workspace: &str) -> Result<u64> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store
            .requestMemoryIndexCleanup(&archive, workspace)
            .await
    }
    pub(crate) fn startMemoryCleanup(self: &Arc<Self>) {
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
                    eprintln!("Memory cleanup dispatcher: {}", error.code);
                    return;
                }
            };
            let mut timer=tokio::time::interval(crate::WakeTimers::period(intervals.memoryLeaseScanMs));timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select!{biased;_=shutdown.cancelled()=>return,_=timer.tick()=>{},_=work.changed()=>{}}
                let Some(host)=weak.upgrade() else{return};
                let (lease,target)=match host.store.claimMemoryIndexCleanup(now()).await {Ok(Some(claimed))=>claimed,Ok(None)=>continue,Err(error)=>{eprintln!("Memory cleanup dispatcher: {}",error.code);continue;}};
                let renew=async {
                    let mut timer=tokio::time::interval(crate::WakeTimers::period(intervals.leaseRenewalMs));
                    loop {timer.tick().await;if let Err(error)=host.store.renewMemoryIndexCleanup(&lease,now()).await {break Err(error);}}
                };
                let remove=async {match &target {Some(target)=>host.memoryIndexEngine().await?.remove(target).await,None=>Ok(())}};
                let result=tokio::select!{biased;_=shutdown.cancelled()=>return,result=renew=>result,result=remove=>result};
                if let Err(error)=host.store.finishMemoryIndexCleanup(&lease,now(),result.as_ref().err().map(|error|error.code.as_str())).await {eprintln!("Memory cleanup receipt: {}",error.code);}
            }
        });
    }
}
