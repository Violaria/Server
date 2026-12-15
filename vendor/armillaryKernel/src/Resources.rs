//! One Host's resource capacity, shared across transport and execution adapters.
use crate::{Fault, Result};
pub(crate) mod Rates;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

/// A permit belongs to one Host scheduler and resource declaration. It cannot be
/// copied or substituted by another Host with an identically named GPU group.
pub struct ResourcePermit {
    Rate: Option<Rates::Lease>,
    Group: String,
    Capacity: u64,
    Semaphore: Arc<Semaphore>,
    _Permit: tokio::sync::OwnedSemaphorePermit,
    _Job: Option<Arc<crate::JobResources::JobSlot>>,
}
type Groups = BTreeMap<String, (u64, Arc<Semaphore>)>;
#[derive(Default)]
pub struct ResourceScheduler {
    Rates: Arc<Rates::Book>,
    Groups: Mutex<Groups>,
    pub(crate) Jobs:
        std::sync::Mutex<BTreeMap<String, std::sync::Weak<crate::JobResources::JobSlot>>>,
    Queues: Mutex<BTreeMap<String, Arc<AtomicU64>>>,
}
pub struct ResourceGroupObservation {
    pub Name: String,
    pub Capacity: u64,
    pub Available: u64,
    pub Queued: u64,
}
struct QueueTicket(Arc<AtomicU64>);
impl Drop for QueueTicket {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
impl ResourceScheduler {
    /// The current observations of groups registered in this scheduler.
    pub async fn Observe(&self) -> Vec<ResourceGroupObservation> {
        let Groups = self.Groups.lock().await;
        let Queues = self.Queues.lock().await;
        Groups
            .iter()
            .map(|(Name, (Capacity, Semaphore))| ResourceGroupObservation {
                Name: Name.clone(),
                Capacity: *Capacity,
                Available: Semaphore.available_permits() as u64,
                Queued: Queues
                    .get(Name)
                    .map_or(0, |Queue| Queue.load(Ordering::Acquire)),
            })
            .collect()
    }

    pub async fn AcquireForJob(
        &self,
        Job: Option<&str>,
        Name: &str,
        Capacity: u64,
        MaxQueued: u64,
        MaxQueueMs: u64,
        Cancel: &CancellationToken,
    ) -> Result<ResourcePermit> {
        let Slot = Job.and_then(|Id| {
            self.Jobs
                .lock()
                .expect("Job resource map")
                .get(Id)
                .and_then(std::sync::Weak::upgrade)
        });
        if MaxQueued > crate::Limits::ResourceQueueCapacity
            || !(1..=crate::Limits::ResourceWaitMs).contains(&MaxQueueMs)
        {
            return Err(Fault::New("Gateway.QueueLimit", "Invalid queue bounds"));
        }
        if Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Semaphore = self.Group(Name, Capacity).await?;
        let Lane = match &Slot {
            Some(Slot) if Slot.Group != Name || Slot.Capacity != Capacity => {
                return Err(Fault::New(
                    "Gateway.Permit",
                    "Job resource differs from the frozen binding",
                ));
            }
            Some(Slot) => Slot.Lane.clone(),
            None => Semaphore.clone(),
        };
        let Permit = match Lane.clone().try_acquire_owned() {
            Ok(Permit) => Permit,
            Err(_) => {
                let _Ticket = self.QueueTicket(Name, MaxQueued).await?;
                tokio::select! {
                    biased;
                    _ = Cancel.cancelled() => return Err(Fault::Cancelled()),
                    Result = tokio::time::timeout(Duration::from_millis(MaxQueueMs), Lane.acquire_owned()) =>
                        Result.map_err(|_| Fault::New("Gateway.QueueTimeout", "Resource admission exceeded the queue deadline"))?
                            .map_err(|_| Fault::New("Driver.Closed", "Resource scheduler is closed"))?,
                }
            }
        };
        Ok(ResourcePermit {
            Rate: None,
            Group: Name.into(),
            Capacity,
            Semaphore,
            _Permit: Permit,
            _Job: Slot,
        })
    }
    /// Capacity counts waiting requests, including concurrent dispatches inside a Job.
    async fn QueueTicket(&self, Name: &str, MaxQueued: u64) -> Result<QueueTicket> {
        let Queued = self
            .Queues
            .lock()
            .await
            .entry(Name.into())
            .or_default()
            .clone();
        Queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |Current| {
                (Current < MaxQueued).then_some(Current + 1)
            })
            .map_err(|_| Fault::New("Gateway.QueueFull", "Shared resource queue is full"))?;
        Ok(QueueTicket(Queued))
    }
    pub async fn AcquireBounded(
        &self,
        Name: &str,
        Capacity: u64,
        MaxQueued: u64,
        MaxQueueMs: u64,
        Cancel: &CancellationToken,
    ) -> Result<ResourcePermit> {
        self.AcquireForJob(None, Name, Capacity, MaxQueued, MaxQueueMs, Cancel)
            .await
    }
    pub async fn Acquire(
        &self,
        Name: &str,
        Capacity: u64,
        Cancel: &CancellationToken,
    ) -> Result<ResourcePermit> {
        let Semaphore = self.Group(Name, Capacity).await?;
        let Permit = tokio::select! {
            biased;
            _ = Cancel.cancelled() => return Err(Fault::Cancelled()),
            Permit = Semaphore.clone().acquire_owned() => Permit.map_err(|_| Fault::New("Driver.Closed", "Resource scheduler is closed"))?,
        };
        Ok(ResourcePermit {
            Rate: None,
            Group: Name.into(),
            Capacity,
            Semaphore,
            _Permit: Permit,
            _Job: None,
        })
    }
    pub async fn ValidatePermit(
        &self,
        Permit: &ResourcePermit,
        Name: &str,
        Capacity: u64,
    ) -> Result<()> {
        let Semaphore = self.Group(Name, Capacity).await?;
        if Permit.Group != Name
            || Permit.Capacity != Capacity
            || !Arc::ptr_eq(&Permit.Semaphore, &Semaphore)
        {
            return Err(Fault::New(
                "Gateway.Permit",
                "Resource permit belongs to another scheduler or group",
            ));
        }
        Ok(())
    }
    pub async fn Group(&self, Name: &str, Capacity: u64) -> Result<Arc<Semaphore>> {
        if Name.is_empty()
            || Name.len() > crate::Limits::ResourceGroupNameBytes
            || !(1..=crate::Limits::ResourceGroupCapacity).contains(&Capacity)
        {
            return Err(Fault::New(
                "Instance.Capacity",
                format!(
                    "Resource group requires an identity and capacity 1..{}",
                    crate::Limits::ResourceGroupCapacity
                ),
            ));
        }
        let mut Groups = self.Groups.lock().await;
        if let Some((Original, Semaphore)) = Groups.get(Name) {
            if *Original != Capacity {
                return Err(Fault::New(
                    "Instance.CapacityConflict",
                    "Instances sharing a resource group must declare the same capacity",
                ));
            }
            return Ok(Semaphore.clone());
        }
        let Semaphore = Arc::new(Semaphore::new(Capacity as usize));
        Groups.insert(Name.into(), (Capacity, Semaphore.clone()));
        Ok(Semaphore)
    }
}
