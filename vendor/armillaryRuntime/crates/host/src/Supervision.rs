//! One supervisor for every owned background execution: Runs, Jobs and Agents.
use crate::{Fault, Result};
use std::future::Future;
use tokio_util::task::TaskTracker;

/// Runs `work` and always hands its exit to `settle`, which owns the terminal
/// state and the release of in-memory ownership. A panic or abort of `work`
/// arrives as a fault instead of ending the task silently, so an owner entry
/// never outlives its execution. Both tasks end with the runtime; startup
/// recovery classifies whatever that leaves.
pub(crate) fn supervise<T, W, S, F>(tasks: &TaskTracker, work: W, settle: S)
where
    T: Send + 'static,
    W: Future<Output = T> + Send + 'static,
    S: FnOnce(Result<T>) -> F + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    tasks.spawn(async move {
        // The panic boundary is the task boundary: no unwinding crosses `settle`.
        let exit = tokio::spawn(work).await.map_err(|error| {
            eprintln!("Supervised execution ended abnormally: {error}");
            if error.is_panic() {
                Fault::new("task.panic", "Execution task panicked")
            } else {
                Fault::new("task.aborted", "Execution task was aborted")
            }
        });
        settle(exit).await;
    });
}

/// A settlement step runs after its execution has ended: no caller remains to
/// receive its fault, so the fault is reported and the remaining steps go on.
pub(crate) fn settled<T>(step: &str, result: Result<T>) {
    if let Err(error) = result {
        eprintln!("{step}: {}", error.code);
    }
}

/// Storage faults say nothing about the record they interrupted: its state is
/// kept and the next scan decides again.
pub(crate) fn storageFault(error: &Fault) -> bool {
    error.code.starts_with("storage.")
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    async fn exitOf<W>(work: W) -> Result<u8>
    where
        W: Future<Output = u8> + Send + 'static,
    {
        let tasks = TaskTracker::new();
        let seen = Arc::new(Mutex::new(None));
        let sink = seen.clone();
        supervise(&tasks, work, move |exit| async move {
            *sink.lock().unwrap() = Some(exit);
        });
        tasks.close();
        tasks.wait().await;
        seen.lock().unwrap().take().expect("settled")
    }

    #[tokio::test]
    async fn aFinishedExecutionSettlesWithItsValue() {
        assert_eq!(exitOf(async { 7 }).await.unwrap(), 7);
    }

    #[tokio::test]
    async fn aPanickingExecutionStillSettlesWithAFault() {
        let exit = exitOf(async {
            if std::hint::black_box(true) {
                panic!("fixture panic");
            }
            0
        })
        .await;
        assert_eq!(exit.unwrap_err().code, "task.panic");
    }

    #[test]
    fn onlyStorageFaultsKeepARecordForTheNextScan() {
        assert!(storageFault(&Fault::new("storage.failure", "busy")));
        assert!(!storageFault(&Fault::new("workflow.timeout", "late")));
        assert!(!storageFault(&Fault::new("trigger.expired", "late")));
    }
}
