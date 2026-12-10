//! A Job owns one physical resource slot until its terminal evidence releases it.
//! Dispatches inside that Job take turns using the slot through the usual driver permit.
use crate::{Fault, ResourceScheduler, Result};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct JobResource {
    pub scheduler: Arc<ResourceScheduler>,
    pub group: String,
    pub capacity: u64,
}

pub(crate) struct JobSlot {
    pub group: String,
    pub capacity: u64,
    pub lane: Arc<Semaphore>,
    _permit: OwnedSemaphorePermit,
}

pub struct JobResourceHold {
    scheduler: Arc<ResourceScheduler>,
    job: String,
    _slot: Arc<JobSlot>,
}

impl Drop for JobResourceHold {
    fn drop(&mut self) {
        self.scheduler
            .jobs
            .lock()
            .expect("Job resource map")
            .remove(&self.job);
    }
}

impl JobResource {
    pub async fn tryHold(&self, job: &str) -> Result<Option<JobResourceHold>> {
        let group = self.scheduler.group(&self.group, self.capacity).await?;
        let mut jobs = self.scheduler.jobs.lock().expect("Job resource map");
        if jobs.contains_key(job) {
            return Err(Fault::new(
                "job.admission",
                "Job already owns its resource permit",
            ));
        }
        let Ok(permit) = group.try_acquire_owned() else {
            return Ok(None);
        };
        let slot = Arc::new(JobSlot {
            group: self.group.clone(),
            capacity: self.capacity,
            lane: Arc::new(Semaphore::new(1)),
            _permit: permit,
        });
        jobs.insert(job.into(), Arc::downgrade(&slot));
        Ok(Some(JobResourceHold {
            scheduler: self.scheduler.clone(),
            job: job.into(),
            _slot: slot,
        }))
    }
}
