//! One supervisor for every owned background execution: Runs, Jobs and Agents.
use crate::{Fault, Result};
use std::future::Future;
use tokio_util::task::TaskTracker;

/// Runs `work` and always hands its exit to `settle`, which owns the terminal
/// state and the release of in-memory ownership. A panic or abort of `work`
/// arrives as a fault instead of ending the task silently, so an owner entry
/// never outlives its execution. Both tasks end with the runtime; startup
/// recovery classifies whatever that leaves.
pub(crate) fn Supervise<T, W, S, F>(Tasks: &TaskTracker, Work: W, Settle: S)
where
    T: Send + 'static,
    W: Future<Output = T> + Send + 'static,
    S: FnOnce(Result<T>) -> F + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    Tasks.spawn(async move {
        // The panic boundary is the task boundary: no unwinding crosses `settle`.
        let Exit = tokio::spawn(Work).await.map_err(|Error| {
            eprintln!("Supervised execution ended abnormally: {Error}");
            if Error.is_panic() {
                Fault::New("Task.Panic", "Execution task panicked")
            } else {
                Fault::New("Task.Aborted", "Execution task was aborted")
            }
        });
        Settle(Exit).await;
    });
}

/// A settlement step runs after its execution has ended: no caller remains to
/// receive its fault, so the fault is reported and the remaining steps go on.
pub(crate) fn Settled<T>(Step: &str, Result: Result<T>) {
    if let Err(Error) = Result {
        eprintln!("{Step}: {}", Error.Code);
    }
}

/// Storage faults say nothing about the record they interrupted: its state is
/// kept and the next scan decides again.
pub(crate) fn StorageFault(Error: &Fault) -> bool {
    Error.Code.starts_with("Storage.")
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    async fn ExitOf<W>(Work: W) -> Result<u8>
    where
        W: Future<Output = u8> + Send + 'static,
    {
        let Tasks = TaskTracker::new();
        let Seen = Arc::new(Mutex::new(None));
        let Sink = Seen.clone();
        Supervise(&Tasks, Work, move |Exit| async move {
            *Sink.lock().unwrap() = Some(Exit);
        });
        Tasks.close();
        Tasks.wait().await;
        Seen.lock().unwrap().take().expect("settled")
    }

    #[tokio::test]
    async fn AFinishedExecutionSettlesWithItsValue() {
        assert_eq!(ExitOf(async { 7 }).await.unwrap(), 7);
    }

    #[tokio::test]
    async fn APanickingExecutionStillSettlesWithAFault() {
        let Exit = ExitOf(async {
            if std::hint::black_box(true) {
                panic!("fixture panic");
            }
            0
        })
        .await;
        assert_eq!(Exit.unwrap_err().Code, "Task.Panic");
    }

    #[test]
    fn OnlyStorageFaultsKeepARecordForTheNextScan() {
        assert!(StorageFault(&Fault::New("Storage.Failure", "busy")));
        assert!(!StorageFault(&Fault::New("Workflow.Timeout", "late")));
        assert!(!StorageFault(&Fault::New("Trigger.Expired", "late")));
    }
}
