//! One Host's resource capacity, shared across transport and execution adapters.
use crate::{Fault, Result};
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
    group: String,
    capacity: u64,
    semaphore: Arc<Semaphore>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
type Groups = BTreeMap<String, (u64, Arc<Semaphore>)>;
#[derive(Default)]
pub struct ResourceScheduler {
    groups: Mutex<Groups>,
    queues: Mutex<BTreeMap<String, Arc<AtomicU64>>>,
}
pub struct ResourceGroupObservation {
    pub name: String,
    pub capacity: u64,
    pub available: u64,
    pub queued: u64,
}
struct QueueTicket(Arc<AtomicU64>);
impl Drop for QueueTicket {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
impl ResourceScheduler {
    /// The current observations of groups registered in this scheduler.
    pub async fn observe(&self) -> Vec<ResourceGroupObservation> {
        let groups = self.groups.lock().await;
        let queues = self.queues.lock().await;
        groups
            .iter()
            .map(|(name, (capacity, semaphore))| ResourceGroupObservation {
                name: name.clone(),
                capacity: *capacity,
                available: semaphore.available_permits() as u64,
                queued: queues
                    .get(name)
                    .map_or(0, |queue| queue.load(Ordering::Acquire)),
            })
            .collect()
    }

    /// Capacity counts waiting requests, not the worker already holding a GPU.
    /// The RAII ticket also releases on timeout, cancellation and future drop.
    pub async fn acquireBounded(
        &self,
        name: &str,
        capacity: u64,
        maxQueued: u64,
        maxQueueMs: u64,
        cancel: &CancellationToken,
    ) -> Result<ResourcePermit> {
        if maxQueued > 4096 || !(1..=300_000).contains(&maxQueueMs) {
            return Err(Fault::new("gateway.queueLimit", "Invalid queue bounds"));
        }
        if cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let semaphore = self.group(name, capacity).await?;
        if let Ok(permit) = semaphore.clone().try_acquire_owned() {
            return Ok(ResourcePermit {
                group: name.into(),
                capacity,
                semaphore,
                _permit: permit,
            });
        }
        let queued = self
            .queues
            .lock()
            .await
            .entry(name.into())
            .or_default()
            .clone();
        queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current < maxQueued).then_some(current + 1)
            })
            .map_err(|_| Fault::new("gateway.queueFull", "Shared resource queue is full"))?;
        let _ticket = QueueTicket(queued);
        tokio::time::timeout(
            Duration::from_millis(maxQueueMs),
            self.acquire(name, capacity, cancel),
        )
        .await
        .map_err(|_| {
            Fault::new(
                "gateway.queueTimeout",
                "Resource admission exceeded the queue deadline",
            )
        })?
    }
    pub async fn acquire(
        &self,
        name: &str,
        capacity: u64,
        cancel: &CancellationToken,
    ) -> Result<ResourcePermit> {
        let semaphore = self.group(name, capacity).await?;
        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Fault::cancelled()),
            permit = semaphore.clone().acquire_owned() => permit.map_err(|_| Fault::new("driver.closed", "Resource scheduler is closed"))?,
        };
        Ok(ResourcePermit {
            group: name.into(),
            capacity,
            semaphore,
            _permit: permit,
        })
    }
    pub async fn validatePermit(
        &self,
        permit: &ResourcePermit,
        name: &str,
        capacity: u64,
    ) -> Result<()> {
        let semaphore = self.group(name, capacity).await?;
        if permit.group != name
            || permit.capacity != capacity
            || !Arc::ptr_eq(&permit.semaphore, &semaphore)
        {
            return Err(Fault::new(
                "gateway.permit",
                "Resource permit belongs to another scheduler or group",
            ));
        }
        Ok(())
    }
    pub async fn group(&self, name: &str, capacity: u64) -> Result<Arc<Semaphore>> {
        if name.is_empty()
            || name.len() > crate::limits::RESOURCE_GROUP_NAME_BYTES
            || !(1..=crate::limits::RESOURCE_GROUP_CAPACITY).contains(&capacity)
        {
            return Err(Fault::new(
                "instance.capacity",
                format!(
                    "Resource group requires an identity and capacity 1..{}",
                    crate::limits::RESOURCE_GROUP_CAPACITY
                ),
            ));
        }
        let mut groups = self.groups.lock().await;
        if let Some((original, semaphore)) = groups.get(name) {
            if *original != capacity {
                return Err(Fault::new(
                    "instance.capacityConflict",
                    "Instances sharing a resource group must declare the same capacity",
                ));
            }
            return Ok(semaphore.clone());
        }
        let semaphore = Arc::new(Semaphore::new(capacity as usize));
        groups.insert(name.into(), (capacity, semaphore.clone()));
        Ok(semaphore)
    }
}
