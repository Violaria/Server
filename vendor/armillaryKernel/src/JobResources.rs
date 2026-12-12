//! A Job owns one physical resource slot until its terminal evidence releases it.
//! Dispatches inside that Job take turns using the slot through the usual driver permit.
use crate::{Fault, ResourceScheduler, Result};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct JobResource {
    pub Scheduler: Arc<ResourceScheduler>,
    pub Group: String,
    pub Capacity: u64,
}

pub(crate) struct JobSlot {
    pub Group: String,
    pub Capacity: u64,
    pub Lane: Arc<Semaphore>,
    _Permit: OwnedSemaphorePermit,
}

pub struct JobResourceHold {
    Scheduler: Arc<ResourceScheduler>,
    Job: String,
    _Slot: Arc<JobSlot>,
}

impl Drop for JobResourceHold {
    fn drop(&mut self) {
        self.Scheduler
            .Jobs
            .lock()
            .expect("Job resource map")
            .remove(&self.Job);
    }
}

impl JobResource {
    pub async fn TryHold(&self, Job: &str) -> Result<Option<JobResourceHold>> {
        let Group = self.Scheduler.Group(&self.Group, self.Capacity).await?;
        let mut Jobs = self.Scheduler.Jobs.lock().expect("Job resource map");
        if Jobs.contains_key(Job) {
            return Err(Fault::New(
                "Job.Admission",
                "Job already owns its resource permit",
            ));
        }
        let Ok(Permit) = Group.try_acquire_owned() else {
            return Ok(None);
        };
        let Slot = Arc::new(JobSlot {
            Group: self.Group.clone(),
            Capacity: self.Capacity,
            Lane: Arc::new(Semaphore::new(1)),
            _Permit: Permit,
        });
        Jobs.insert(Job.into(), Arc::downgrade(&Slot));
        Ok(Some(JobResourceHold {
            Scheduler: self.Scheduler.clone(),
            Job: Job.into(),
            _Slot: Slot,
        }))
    }
}
