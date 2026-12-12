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
    Held: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}
impl SessionLocks {
    pub(crate) async fn Lock(&self, Session: &str) -> SessionGuard<'_> {
        let Interest = Interest {
            Locks: self,
            Session: Session.to_owned(),
            Mutex: self.Table().entry(Session.to_owned()).or_default().clone(),
        };
        SessionGuard {
            _Command: Interest.Mutex.clone().lock_owned().await,
            _Interest: Interest,
        }
    }
    fn Table(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<tokio::sync::Mutex<()>>>> {
        // The table is consistent between statements; a panicking holder leaves it usable.
        self.Held.lock().unwrap_or_else(PoisonError::into_inner)
    }
    #[cfg(test)]
    fn Len(&self) -> usize {
        self.Table().len()
    }
}
/// A holder or waiter of one Session's lock. The entry leaves the table with
/// its last interest, also when a wait is abandoned.
struct Interest<'a> {
    Locks: &'a SessionLocks,
    Session: String,
    Mutex: Arc<tokio::sync::Mutex<()>>,
}
impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut Table = self.Locks.Table();
        // The table and this interest hold the only two references.
        if Arc::strong_count(&self.Mutex) == 2 {
            Table.remove(&self.Session);
        }
    }
}
/// Fields drop in order: the command is released before its interest is counted.
pub(crate) struct SessionGuard<'a> {
    _Command: OwnedMutexGuard<()>,
    _Interest: Interest<'a>,
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn OneSessionIsSerializedAndOthersProceed() {
        let Locks = Arc::new(SessionLocks::default());
        let Held = Locks.Lock("a").await;
        // Another Session is not delayed.
        tokio::time::timeout(Duration::from_millis(200), Locks.Lock("b"))
            .await
            .expect("another Session must not wait");
        let Waiter = tokio::spawn({
            let Locks = Locks.clone();
            async move {
                let _Guard = Locks.Lock("a").await;
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!Waiter.is_finished());
        drop(Held);
        tokio::time::timeout(Duration::from_secs(1), Waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Locks.Len(), 0);
    }

    #[tokio::test]
    async fn AnAbandonedWaitLeavesNoEntry() {
        let Locks = SessionLocks::default();
        let Held = Locks.Lock("a").await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), Locks.Lock("a"))
                .await
                .is_err()
        );
        assert_eq!(Locks.Len(), 1);
        drop(Held);
        assert_eq!(Locks.Len(), 0);
    }
}
