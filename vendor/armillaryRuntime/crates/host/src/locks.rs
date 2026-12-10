//! Per-Session command serialization.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};
use tokio::sync::OwnedMutexGuard;

/// One lock per Session that has a command in flight. Commands of different
/// Sessions never wait for each other.
#[derive(Default)]
pub(crate) struct SessionLocks {
    held: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}
impl SessionLocks {
    pub(crate) async fn lock(&self, session: &str) -> SessionGuard<'_> {
        let interest = Interest {
            locks: self,
            session: session.to_owned(),
            mutex: self.table().entry(session.to_owned()).or_default().clone(),
        };
        SessionGuard {
            _command: interest.mutex.clone().lock_owned().await,
            _interest: interest,
        }
    }
    fn table(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<tokio::sync::Mutex<()>>>> {
        // The table is consistent between statements; a panicking holder leaves it usable.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.table().len()
    }
}
/// A holder or waiter of one Session's lock. The entry leaves the table with
/// its last interest, also when a wait is abandoned.
struct Interest<'a> {
    locks: &'a SessionLocks,
    session: String,
    mutex: Arc<tokio::sync::Mutex<()>>,
}
impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut table = self.locks.table();
        // The table and this interest hold the only two references.
        if Arc::strong_count(&self.mutex) == 2 {
            table.remove(&self.session);
        }
    }
}
/// Fields drop in order: the command is released before its interest is counted.
pub(crate) struct SessionGuard<'a> {
    _command: OwnedMutexGuard<()>,
    _interest: Interest<'a>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn oneSessionIsSerializedAndOthersProceed() {
        let locks = Arc::new(SessionLocks::default());
        let held = locks.lock("a").await;
        // Another Session is not delayed.
        tokio::time::timeout(Duration::from_millis(200), locks.lock("b"))
            .await
            .expect("another Session must not wait");
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move {
                let _guard = locks.lock("a").await;
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waiter.is_finished());
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(locks.len(), 0);
    }

    #[tokio::test]
    async fn anAbandonedWaitLeavesNoEntry() {
        let locks = SessionLocks::default();
        let held = locks.lock("a").await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), locks.lock("a"))
                .await
                .is_err()
        );
        assert_eq!(locks.len(), 1);
        drop(held);
        assert_eq!(locks.len(), 0);
    }
}
