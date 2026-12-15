//! Change notification. SQLite reports every row a connection changes; the
//! changes of a committed transaction are published when the write lock that
//! covered it is released, which is after the commit is visible to readers.
use super::*;
use sqlx::sqlite::SqliteOperation;
use std::{
    collections::HashMap,
    sync::{Mutex as SyncMutex, MutexGuard as SyncGuard},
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
    fn Of(Table: &str, Rowid: i64) -> Option<Self> {
        Some(match Table {
            "Sessions" => Self::Session(Rowid),
            "ModelCalls" => Self::ModelCall(Rowid),
            "ExecutionApprovals" => Self::Approvals,
            "WorkflowSteps" | "WorkflowWaits" => Self::WorkflowSteps,
            "AgentExecutions" => Self::AgentExecutions,
            "Jobs" => Self::Jobs,
            "SessionInputs" => Self::SessionInputs,
            "Runs" | "GatewayRemoteOperations" => Self::Runs,
            "ModelCandidateSelections" => Self::CandidateSelections,
            "MemoryQueries" => Self::MemoryQueries,
            "MemoryCaptures"
            | "MemoryGenerations"
            | "MemoryIndexRetirements"
            | "MemorySourceChanges" => Self::MemoryWork,
            "GatewayConfigHeads" => Self::GatewayConfiguration,
            "AttentionEvents" => Self::Attention,
            _ => return None,
        })
    }
}

fn Held<T>(Mutex: &SyncMutex<T>) -> SyncGuard<'_, T> {
    // No code panics while holding these locks: a poisoned lock still guards consistent data.
    ArmillaryServerPorts::RecoverLock(&Mutex)
}

#[derive(Default)]
pub(crate) struct Changes {
    /// Changes of committed transactions that are not yet published.
    Committed: SyncMutex<Vec<Change>>,
    /// One entry per topic that has at least one live subscription.
    Subscribers: SyncMutex<HashMap<Change, watch::Sender<u64>>>,
}
impl Changes {
    fn Publish(&self) {
        let Committed = std::mem::take(&mut *Held(&self.Committed));
        if Committed.is_empty() {
            return;
        }
        let Subscribers = Held(&self.Subscribers);
        for Change in Committed {
            if let Some(Sender) = Subscribers.get(&Change) {
                Sender.send_modify(|Version| *Version = Version.wrapping_add(1));
            }
        }
    }
    /// Reports this connection's row changes. They are staged per connection
    /// and become publishable only when their transaction commits.
    pub(crate) async fn Observe(
        self: Arc<Self>,
        Connection: &mut SqliteConnection,
    ) -> sqlx::Result<()> {
        let Staged = Arc::new(SyncMutex::new(Vec::new()));
        let mut Handle = Connection.lock_handle().await?;
        Handle.set_update_hook({
            let Staged = Staged.clone();
            move |Update| {
                if matches!(Update.operation, SqliteOperation::Unknown(_)) {
                    return;
                }
                if let Some(Change) = Change::Of(Update.table, Update.rowid) {
                    let mut Staged = Held(&Staged);
                    if !Staged.contains(&Change) {
                        Staged.push(Change);
                    }
                }
            }
        });
        Handle.set_commit_hook({
            let Staged = Staged.clone();
            move || {
                let Changes = std::mem::take(&mut *Held(&Staged));
                Held(&self.Committed).extend(Changes);
                true
            }
        });
        Handle.set_rollback_hook(move || Held(&Staged).clear());
        Ok(())
    }
}

/// Serializes this Store's writers and publishes what they committed.
#[derive(Default)]
pub(crate) struct WriteLock {
    Mutex: Arc<Mutex<()>>,
    pub(crate) Changes: Arc<Changes>,
}
impl WriteLock {
    pub(crate) async fn Lock(&self) -> WriteGuard {
        WriteGuard {
            _Writer: self.Mutex.clone().lock_owned().await,
            Changes: self.Changes.clone(),
        }
    }
    /// Opens a write transaction that takes the database write lock at its
    /// first write.
    pub(crate) async fn Begin(&self, Pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.Lock().await.Begin(Pool).await
    }
    /// Opens a write transaction that holds the database write lock from its
    /// first statement, which also serializes it against other Store handles
    /// and processes.
    pub(crate) async fn BeginImmediate(&self, Pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.Lock().await.Open(Pool, Some("BEGIN IMMEDIATE")).await
    }
}
/// Result of a task that a transaction step was handed to.
pub(crate) async fn Completed<T>(Task: JoinHandle<T>) -> sqlx::Result<T> {
    Task.await
        .map_err(|Stopped| sqlx::Error::Io(std::io::Error::other(Stopped)))
}
/// Every writer ends its transaction while holding this guard, so releasing
/// it is the first moment at which its changes are both durable and visible.
pub(crate) struct WriteGuard {
    _Writer: OwnedMutexGuard<()>,
    Changes: Arc<Changes>,
}
impl WriteGuard {
    /// Opens a write transaction under this guard, for a writer that reads
    /// the state it decides on before it opens the transaction.
    pub(crate) async fn Begin(self, Pool: &SqlitePool) -> sqlx::Result<WriteTransaction> {
        self.Open(Pool, None).await
    }
    async fn Open(
        self,
        Pool: &SqlitePool,
        Statement: Option<&'static str>,
    ) -> sqlx::Result<WriteTransaction> {
        let Pool = Pool.clone();
        let Runtime = Handle::current();
        // A task of its own opens the transaction, so the open always reaches
        // the point where the transaction has an owner that ends it.
        let Opening = Runtime.clone().spawn(async move {
            let Transaction = match Statement {
                Some(Statement) => Pool.begin_with(Statement).await?,
                None => Pool.begin().await?,
            };
            Ok(WriteTransaction {
                Open: Some((Transaction, self)),
                Runtime,
            })
        });
        Completed(Opening).await?
    }
}
impl Drop for WriteGuard {
    fn drop(&mut self) {
        self.Changes.Publish();
    }
}

/// A write transaction together with the write guard that covers it. The
/// guard is released only after the transaction has ended on its connection:
/// a commit runs to completion even when its caller is dropped, and a
/// transaction dropped before it ended is rolled back first. The next writer
/// therefore never meets a transaction of this Store that is still open.
pub(crate) struct WriteTransaction {
    /// Present until the transaction is committed or rolled back.
    Open: Option<(Transaction<'static, Sqlite>, WriteGuard)>,
    Runtime: Handle,
}
impl WriteTransaction {
    /// Commits and hands back the guard, so the writer can read what it
    /// committed before another writer changes it.
    pub(crate) async fn Commit(self) -> sqlx::Result<WriteGuard> {
        self.End(true).await
    }
    /// Rolls back and hands back the guard.
    pub(crate) async fn Rollback(self) -> sqlx::Result<WriteGuard> {
        self.End(false).await
    }
    async fn End(mut self, Commit: bool) -> sqlx::Result<WriteGuard> {
        let (Transaction, Guard) = self.Open.take().expect("transaction is open until ended");
        // A task of its own ends the transaction, so the guard outlives the
        // transaction even when the caller is dropped while waiting.
        let Ending = self.Runtime.spawn(async move {
            if Commit {
                Transaction.commit().await?;
            } else {
                Transaction.rollback().await?;
            }
            Ok(Guard)
        });
        Completed(Ending).await?
    }
}
impl std::ops::Deref for WriteTransaction {
    type Target = Transaction<'static, Sqlite>;
    fn deref(&self) -> &Self::Target {
        &self
            .Open
            .as_ref()
            .expect("transaction is open until ended")
            .0
    }
}
impl std::ops::DerefMut for WriteTransaction {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self
            .Open
            .as_mut()
            .expect("transaction is open until ended")
            .0
    }
}
impl Drop for WriteTransaction {
    fn drop(&mut self) {
        if let Some((Transaction, Guard)) = self.Open.take() {
            self.Runtime.spawn(async move {
                // The outcome has no reader: a rollback that fails is issued
                // again when the transaction is dropped.
                if Transaction.rollback().await.is_err() {
                    eprintln!("Notification rollback failed");
                }
                drop(Guard);
            });
        }
    }
}

/// A live interest in one topic. Dropping the last subscription of a topic
/// removes the topic from the Store.
pub struct Subscription {
    Change: Change,
    Receiver: watch::Receiver<u64>,
    Changes: Arc<Changes>,
}
impl Subscription {
    /// Completes when the topic changed after this subscription was created
    /// or after the previous completion, whichever is later. Several changes
    /// in between complete it once. Read the state after subscribing and
    /// before waiting: a change committed in between is then not missed.
    pub async fn Changed(&mut self) {
        // The Store keeps the sender while this subscription lives, so the
        // channel does not close; a closed channel would mean no further change.
        if self.Receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        let mut Subscribers = Held(&self.Changes.Subscribers);
        // This subscription's receiver is still counted here.
        if Subscribers
            .get(&self.Change)
            .is_some_and(|Sender| Sender.receiver_count() == 1)
        {
            Subscribers.remove(&self.Change);
        }
    }
}

impl Store {
    /// Subscribes to changes committed through this Store handle and its
    /// clones. Changes written through another process or an independently
    /// opened Store are not reported.
    pub async fn Subscribe(&self, Topic: Topic) -> Result<Subscription> {
        let Change = match Topic {
            Topic::Session(Id) => Change::Session(
                sqlx::query_scalar("SELECT rowid FROM Sessions WHERE Id=?")
                    .bind(Id)
                    .fetch_optional(&self.Pool)
                    .await
                    .map_err(Database)?
                    .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?,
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
            Topic::ModelCall(Id) => Change::ModelCall(
                sqlx::query_scalar("SELECT rowid FROM ModelCalls WHERE Id=?")
                    .bind(Id)
                    .fetch_optional(&self.Pool)
                    .await
                    .map_err(Database)?
                    .ok_or_else(|| Fault::New("Call.NotFound", "Model call does not exist"))?,
            ),
        };
        let Changes = self.Write.Changes.clone();
        let Receiver = Held(&Changes.Subscribers)
            .entry(Change)
            .or_insert_with(|| watch::channel(0).0)
            .subscribe();
        Ok(Subscription {
            Change,
            Receiver,
            Changes,
        })
    }
    /// Number of topics that currently have a subscription.
    pub fn SubscribedTopics(&self) -> usize {
        Held(&self.Write.Changes.Subscribers).len()
    }
}
