//! Change notification. SQLite reports every row a connection changes; the
//! changes of a committed transaction are published when the write lock that
//! covered it is released, which is after the commit is visible to readers.
use super::*;
use sqlx::sqlite::SqliteOperation;
use std::{
    collections::HashMap,
    sync::{Mutex as SyncMutex, MutexGuard as SyncGuard, PoisonError},
};
use tokio::{
    runtime::Handle,
    sync::{OwnedMutexGuard, watch},
    task::JoinHandle,
};

/// Something a caller can wait on. A notification says only that the named
/// state may have changed; the subscriber reads the state again to learn how.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Topic {
    /// One Session's record: an event was appended, or its state changed
    /// (including pausing, paused, active and closing).
    Session(String),
    /// A Run, workflow or Agent approval was requested, decided, consumed or expired.
    Approvals,
    /// A workflow step or workflow wait was created or changed state.
    WorkflowSteps,
    /// An Agent execution was created (queued) or changed.
    AgentExecutions,
    /// A Job was created (queued) or changed.
    Jobs,
    /// A Session input was enqueued or changed state.
    SessionInputs,
    /// A Run was accepted or changed state, or a remote model operation of a
    /// Run was recorded or changed.
    Runs,
    /// A model candidate selection was recorded or changed.
    CandidateSelections,
    /// A memory query was requested or changed state.
    MemoryQueries,
    /// Background memory work was enqueued or changed: a capture, an index
    /// generation or an index retirement, or a source change an index follows.
    MemoryWork,
    /// A gateway configuration head was published or moved to a new
    /// revision, which is where a route or instance is enabled or disabled.
    GatewayConfiguration,
    /// One model call changed state or recorded an event.
    ModelCall(String),
    /// An attention event was appended.
    Attention,
}

/// A topic as SQLite reports it. A Session is identified by the rowid of its
/// record, which is stable because the database is never vacuumed in place
/// while the Session exists. Deletion wakes readers, which recheck the Session ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Change {
    Session(i64),
    ModelCall(i64),
    Approvals,
    WorkflowSteps,
    AgentExecutions,
    Jobs,
    SessionInputs,
    Runs,
    CandidateSelections,
    MemoryQueries,
    MemoryWork,
    GatewayConfiguration,
    Attention,
}
impl Change {
    fn of(table: &str, rowid: i64) -> Option<Self> {
        Some(match table {
            "sessions" => Self::Session(rowid),
            "modelCalls" => Self::ModelCall(rowid),
            "approvals" | "workflowApprovals" | "agentApprovals" => Self::Approvals,
            "workflowSteps" | "workflowWaits" => Self::WorkflowSteps,
            "agentExecutions" => Self::AgentExecutions,
            "jobs" => Self::Jobs,
            "sessionInputs" => Self::SessionInputs,
            "runs" | "gatewayRemoteOperations" => Self::Runs,
            "modelCandidateSelections" => Self::CandidateSelections,
            "memoryQueries" => Self::MemoryQueries,
            "memoryCaptures"
            | "memoryGenerations"
            | "memoryIndexRetirements"
            | "memorySourceChanges" => Self::MemoryWork,
            "gatewayConfigHeads" => Self::GatewayConfiguration,
            "attentionEvents" => Self::Attention,
            _ => return None,
        })
    }
}

fn held<T>(mutex: &SyncMutex<T>) -> SyncGuard<'_, T> {
    // No code panics while holding these locks: a poisoned lock still guards consistent data.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default)]
pub(crate) struct Changes {
    /// Changes of committed transactions that are not yet published.
    committed: SyncMutex<Vec<Change>>,
    /// One entry per topic that has at least one live subscription.
    subscribers: SyncMutex<HashMap<Change, watch::Sender<u64>>>,
}
impl Changes {
    fn publish(&self) {
        let committed = std::mem::take(&mut *held(&self.committed));
        if committed.is_empty() {
            return;
        }
        let subscribers = held(&self.subscribers);
        for change in committed {
            if let Some(sender) = subscribers.get(&change) {
                sender.send_modify(|version| *version = version.wrapping_add(1));
            }
        }
    }
    /// Reports this connection's row changes. They are staged per connection
    /// and become publishable only when their transaction commits.
    pub(crate) async fn observe(
        self: Arc<Self>,
        connection: &mut SqliteConnection,
    ) -> sqlx::Result<()> {
        let staged = Arc::new(SyncMutex::new(Vec::new()));
        let mut handle = connection.lock_handle().await?;
        handle.set_update_hook({
            let staged = staged.clone();
            move |update| {
                if matches!(update.operation, SqliteOperation::Unknown(_)) {
                    return;
                }
                if let Some(change) = Change::of(update.table, update.rowid) {
                    let mut staged = held(&staged);
                    if !staged.contains(&change) {
                        staged.push(change);
                    }
                }
            }
        });
        handle.set_commit_hook({
            let staged = staged.clone();
            move || {
                let changes = std::mem::take(&mut *held(&staged));
                held(&self.committed).extend(changes);
                true
            }
        });
        handle.set_rollback_hook(move || held(&staged).clear());
        Ok(())
    }
}

/// Serializes this Store's writers and publishes what they committed.
#[derive(Default)]
pub(crate) struct WriteLock {
    mutex: Arc<Mutex<()>>,
    pub(crate) changes: Arc<Changes>,
}
impl WriteLock {
    pub(crate) async fn lock(&self) -> WriteGuard {
        WriteGuard {
            _writer: self.mutex.clone().lock_owned().await,
            changes: self.changes.clone(),
        }
    }
    /// Opens a write transaction that takes the database write lock at its
    /// first write.
    pub(crate) async fn begin(&self, pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.lock().await.begin(pool).await
    }
    /// Opens a write transaction that holds the database write lock from its
    /// first statement, which also serializes it against other Store handles
    /// and processes.
    pub(crate) async fn beginImmediate(&self, pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.lock().await.open(pool, Some("BEGIN IMMEDIATE")).await
    }
}
/// Result of a task that a transaction step was handed to.
pub(crate) async fn completed<T>(task: JoinHandle<T>) -> sqlx::Result<T> {
    task.await
        .map_err(|stopped| sqlx::Error::Io(std::io::Error::other(stopped)))
}
/// Every writer ends its transaction while holding this guard, so releasing
/// it is the first moment at which its changes are both durable and visible.
pub(crate) struct WriteGuard {
    _writer: OwnedMutexGuard<()>,
    changes: Arc<Changes>,
}
impl WriteGuard {
    /// Opens a write transaction under this guard, for a writer that reads
    /// the state it decides on before it opens the transaction.
    pub(crate) async fn begin(self, pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.open(pool, None).await
    }
    async fn open(
        self,
        pool: &SqlitePool,
        statement: Option<&'static str>,
    ) -> sqlx::Result<WriteTransaction> {
        let pool = pool.clone();
        let runtime = Handle::current();
        // A task of its own opens the transaction, so the open always reaches
        // the point where the transaction has an owner that ends it.
        let opening = runtime.clone().spawn(async move {
            let transaction = match statement {
                Some(statement) => pool.begin_with(statement).await?,
                None => pool.begin().await?,
            };
            Ok(WriteTransaction {
                open: Some((transaction, self)),
                runtime,
            })
        });
        completed(opening).await?
    }
}
impl Drop for WriteGuard {
    fn drop(&mut self) {
        self.changes.publish();
    }
}

/// A write transaction together with the write guard that covers it. The
/// guard is released only after the transaction has ended on its connection:
/// a commit runs to completion even when its caller is dropped, and a
/// transaction dropped before it ended is rolled back first. The next writer
/// therefore never meets a transaction of this Store that is still open.
pub(crate) struct WriteTransaction {
    /// Present until the transaction is committed or rolled back.
    open: Option<(Transaction<'static, Sqlite>, WriteGuard)>,
    runtime: Handle,
}
impl WriteTransaction {
    /// Commits and hands back the guard, so the writer can read what it
    /// committed before another writer changes it.
    pub(crate) async fn commit(self) -> sqlx::Result<WriteGuard> {
        self.end(true).await
    }
    /// Rolls back and hands back the guard.
    pub(crate) async fn rollback(self) -> sqlx::Result<WriteGuard> {
        self.end(false).await
    }
    async fn end(mut self, commit: bool) -> sqlx::Result<WriteGuard> {
        let (transaction, guard) = self.open.take().expect("transaction is open until ended");
        // A task of its own ends the transaction, so the guard outlives the
        // transaction even when the caller is dropped while waiting.
        let ending = self.runtime.spawn(async move {
            if commit {
                transaction.commit().await?;
            } else {
                transaction.rollback().await?;
            }
            Ok(guard)
        });
        completed(ending).await?
    }
}
impl std::ops::Deref for WriteTransaction {
    type Target = Transaction<'static, Sqlite>;
    fn deref(&self) -> &Self::Target {
        &self
            .open
            .as_ref()
            .expect("transaction is open until ended")
            .0
    }
}
impl std::ops::DerefMut for WriteTransaction {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self
            .open
            .as_mut()
            .expect("transaction is open until ended")
            .0
    }
}
impl Drop for WriteTransaction {
    fn drop(&mut self) {
        if let Some((transaction, guard)) = self.open.take() {
            self.runtime.spawn(async move {
                // The outcome has no reader: a rollback that fails is issued
                // again when the transaction is dropped.
                let _ = transaction.rollback().await;
                drop(guard);
            });
        }
    }
}

/// A live interest in one topic. Dropping the last subscription of a topic
/// removes the topic from the Store.
pub struct Subscription {
    change: Change,
    receiver: watch::Receiver<u64>,
    changes: Arc<Changes>,
}
impl Subscription {
    /// Completes when the topic changed after this subscription was created
    /// or after the previous completion, whichever is later. Several changes
    /// in between complete it once. Read the state after subscribing and
    /// before waiting: a change committed in between is then not missed.
    pub async fn changed(&mut self) {
        // The Store keeps the sender while this subscription lives, so the
        // channel does not close; a closed channel would mean no further change.
        if self.receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        let mut subscribers = held(&self.changes.subscribers);
        // This subscription's receiver is still counted here.
        if subscribers
            .get(&self.change)
            .is_some_and(|sender| sender.receiver_count() == 1)
        {
            subscribers.remove(&self.change);
        }
    }
}

impl Store {
    /// Subscribes to changes committed through this Store handle and its
    /// clones. Changes written through another process or an independently
    /// opened Store are not reported.
    pub async fn subscribe(&self, topic: Topic) -> Result<Subscription> {
        let change = match topic {
            Topic::Session(id) => Change::Session(
                sqlx::query_scalar("SELECT rowid FROM sessions WHERE id=?")
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(database)?
                    .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?,
            ),
            Topic::Approvals => Change::Approvals,
            Topic::WorkflowSteps => Change::WorkflowSteps,
            Topic::AgentExecutions => Change::AgentExecutions,
            Topic::Jobs => Change::Jobs,
            Topic::SessionInputs => Change::SessionInputs,
            Topic::Runs => Change::Runs,
            Topic::CandidateSelections => Change::CandidateSelections,
            Topic::MemoryQueries => Change::MemoryQueries,
            Topic::MemoryWork => Change::MemoryWork,
            Topic::GatewayConfiguration => Change::GatewayConfiguration,
            Topic::Attention => Change::Attention,
            Topic::ModelCall(id) => Change::ModelCall(
                sqlx::query_scalar("SELECT rowid FROM modelCalls WHERE id=?")
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(database)?
                    .ok_or_else(|| Fault::new("call.notFound", "Model call does not exist"))?,
            ),
        };
        let changes = self.write.changes.clone();
        let receiver = held(&changes.subscribers)
            .entry(change)
            .or_insert_with(|| watch::channel(0).0)
            .subscribe();
        Ok(Subscription {
            change,
            receiver,
            changes,
        })
    }
    /// Number of topics that currently have a subscription.
    pub fn subscribedTopics(&self) -> usize {
        held(&self.write.changes.subscribers).len()
    }
}
