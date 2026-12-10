use armillaryCore::{
    EventSink, Fault, Journal, ParkedToolTurn, Result, ToolAttributeRules, digest, id, textMessage,
};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sqlx::{
    Connection, Row, Sqlite, SqliteConnection, SqlitePool, Transaction,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// Columns read by `session_row`. The recipe identity is projected in SQL so a
/// listing never materializes a frozen snapshot.
macro_rules! sessionColumns {
    () => {
        "id,state,workspaceId,createdAt,seq,lifetime,model,controls,archived,anonymous,name,tags,\
(SELECT json_object('id',w.id,'name',w.name,'branch',w.branch) FROM worktrees w WHERE w.id=sessions.worktreeId) AS worktree,\
(SELECT json_object('folder',json_object('id',f.id,'computerId',f.computerId,'computer',c.name,'platform',c.platform,'path',f.path),'online',json('false')) FROM folders f JOIN computers c ON c.id=f.computerId WHERE f.id=sessions.workspaceId) AS folder,\
(SELECT json_object('mode',m.mode,'setBy',m.setBy,'setAtUnixMs',m.setAt) FROM sessionApprovalModes m WHERE m.sessionId=sessions.id) AS approvalMode,json_extract(snapshot,'$.recipe.id') AS recipeId,json_extract(snapshot,'$.recipe.revision') AS recipeRevision,\
CASE WHEN EXISTS (SELECT 1 FROM attentionItems a WHERE a.sessionId=sessions.id AND a.kind IN ('approval','decision','reconcile')) THEN 'waiting' \
WHEN EXISTS (SELECT 1 FROM runs r WHERE r.sessionId=sessions.id AND r.state IN ('queued','running','awaitingPermission')) \
OR EXISTS (SELECT 1 FROM agentExecutions e WHERE e.sessionId=sessions.id AND e.state IN ('queued','running','waitingApproval','paused')) \
OR EXISTS (SELECT 1 FROM jobs j WHERE j.sessionId=sessions.id AND j.state IN ('queued','running','waiting')) THEN 'working' ELSE 'idle' END AS activity"
    };
}
/// Columns read by `run_row`; a Run's frozen snapshot is read only by name.
macro_rules! runColumns {
    () => {
        "id,sessionId,state,request,settings,error,createdAt,actor,CASE WHEN state='reconcileRequired' THEN (SELECT json_group_array(json(c.request)) FROM unresolvedToolAttempts c WHERE c.ownerKind='run' AND c.ownerId=runs.id) END AS unresolved"
    };
}

mod activities;
mod artifacts;
mod attention;
pub use attention::{AttentionChange, AttentionEntry, AttentionPlace};
mod computers;
mod configDeletion;
mod configs;
mod promptSelections;
mod recipeFamilies;
pub use recipeFamilies::{RecipeRenaming, familyRecipes};
/// The gateway consumer of probes an operator requests.
pub const MANUAL_PROBE_CONSUMER: &str = "host.probe.manual";
/// The least time between two manual probes of one instance.
pub const MANUAL_PROBE_GAP_SECONDS: u64 = 10;
mod journal;
mod limits;
pub use journal::StoreJournal;
pub use modelCalls::{AcceptedModelCall, CallTurn, ModelCallSettlement};
pub use principals::StoredKey;
pub use sessions::SessionTerms;
mod approvalModes;
mod permissionRules;
pub use permissionRules::RuleGrant;
mod hooks;
mod modelCalls;
mod principals;
mod runEffects;
use runEffects::commandActor;
pub use runEffects::withCommandActor;
mod runs;
mod sessionBranches;
mod sessionHistory;
mod sessionLabels;
mod sessionRemoval;
mod sessionSettings;
pub use sessionSettings::initialSettings;
mod sessions;
mod storedJson;
mod transaction;
pub use runs::RunAdmission;
use runs::*;
use transaction::*;
mod activityLog;
mod agents;
pub use agents::TeamMember;
mod automaticCompaction;
mod budgets;
mod compaction;
mod credentials;
mod crons;
mod gateway;
mod research;
mod researchCollection;
mod researchLedger;
mod summaryProgram;
mod taskMemo;
pub use credentials::CredentialVault;
mod executionReceipts;
mod gatewayCatalog;
mod gatewayLedger;
mod inputs;
mod jobBindings;
mod jobs;
mod memory;
mod memoryArchive;
mod memoryBackfill;
mod memoryCapture;
mod memoryEvidence;
mod memoryFederation;
mod memoryGeneration;
mod memoryIndexMaintenance;
mod memoryInventory;
mod memoryQuery;
mod privateMemory;
mod sourceContext;
pub use memoryCapture::CaptureLease;
mod modelSelectors;
mod native;
mod notify;
pub use notify::{Subscription, Topic};
mod triggers;
mod waits;
pub use triggers::{PendingTriggerFire, TriggerAdmission, TriggerPublisher};
mod workflowBudgets;
mod workflowIterations;
mod workflowRetries;
mod workflowSubmission;
mod workflows;
mod worktrees;
pub use worktrees::{NewWorktree, WorktreeRecord};

fn database(error: impl std::fmt::Display) -> Fault {
    Fault::new("storage.failure", error.to_string())
}
/// Opens a transaction that holds the database write lock from its first
/// statement, for a database that has no write guard. A task of its own opens
/// it, so the open always reaches the point where the transaction has an
/// owner: a caller that is dropped while waiting leaves a transaction that is
/// rolled back, and a pooled connection is never handed on with a transaction
/// open.
async fn beginImmediate(pool: &SqlitePool) -> sqlx::Result<Transaction<'static, Sqlite>> {
    let pool = pool.clone();
    notify::completed(tokio::spawn(async move {
        pool.begin_with("BEGIN IMMEDIATE").await
    }))
    .await?
}
/// Cursor a page hands back: its last item, or the cursor it was read from
/// when it holds no item.
fn pageCursor(last: Option<String>, after: impl std::fmt::Display) -> String {
    last.unwrap_or_else(|| after.to_string())
}
/// Upper ordinal bound of a history read: the stated cursor, or the newest
/// ordinal when the read states none.
fn beforeBound(before: Option<u64>) -> i64 {
    before.unwrap_or(i64::MAX as u64).min(i64::MAX as u64) as i64
}
/// Lower identifier bound of a list read: the stated cursor, or the empty
/// string, which sorts before every identifier, when the read states none.
fn afterIdentifier(after: Option<&str>) -> &str {
    after.unwrap_or("")
}
/// Revision of a versioned record's head: a record that was never written
/// has revision 0, the revision its first write expects.
fn headRevision(current: Option<i64>) -> u64 {
    current.unwrap_or(0) as u64
}
fn encode<T: serde::Serialize>(value: &T) -> Result<String> {
    armillaryCore::stableJson::toString(value).map_err(database)
}
fn decode<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(database)
}
fn wire<T: serde::Serialize>(value: &T) -> Result<String> {
    Ok(serde_json::to_value(value)
        .map_err(database)?
        .as_str()
        .ok_or_else(|| database("Expected enum"))?
        .into())
}

/// Admits the idempotency key of a write: present and within its bound.
pub(crate) fn requireIdempotencyKey(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > limits::IDEMPOTENCY_KEY_BYTES {
        return Err(idempotencyRequired());
    }
    Ok(())
}
/// The fault for a write that arrives without a usable idempotency key.
pub(crate) fn idempotencyRequired() -> Fault {
    Fault::new(
        "idempotency.required",
        format!(
            "A bounded {} is required",
            armillaryProtocol::HEADER_IDEMPOTENCY_KEY
        ),
    )
}

/// Schema steps in order. The first is the complete baseline; every later
/// step changes the schema left by the step before it. A script holds
/// definitions only: the transaction and the version belong to `migrate`.
/// A step's stored-JSON rewrite runs after its script in the same transaction.
const MIGRATIONS: &[(i64, &str, storedJson::Rewrite)] = &[
    (
        1,
        include_str!("../migrations/baseline.sql"),
        storedJson::Rewrite::None,
    ),
    (
        2,
        include_str!("../migrations/workflowOrchestration.sql"),
        storedJson::Rewrite::None,
    ),
    (
        3,
        include_str!("../migrations/gatewayInstancePolicies.sql"),
        storedJson::Rewrite::None,
    ),
    (
        4,
        include_str!("../migrations/clientApi.sql"),
        storedJson::Rewrite::ClientApi,
    ),
    (
        5,
        include_str!("../migrations/attention.sql"),
        storedJson::Rewrite::None,
    ),
    (
        6,
        include_str!("../migrations/jobBindings.sql"),
        storedJson::Rewrite::None,
    ),
    (
        7,
        include_str!("../migrations/jobAdmission.sql"),
        storedJson::Rewrite::None,
    ),
    (
        8,
        include_str!("../migrations/sessionWorktrees.sql"),
        storedJson::Rewrite::None,
    ),
    (
        9,
        include_str!("../migrations/remoteExecutions.sql"),
        storedJson::Rewrite::None,
    ),
    (
        10,
        include_str!("../migrations/sessionArchive.sql"),
        storedJson::Rewrite::None,
    ),
    (
        11,
        include_str!("../migrations/recipeFamilies.sql"),
        storedJson::Rewrite::None,
    ),
    (
        12,
        include_str!("../migrations/configDeletions.sql"),
        storedJson::Rewrite::None,
    ),
    (
        13,
        include_str!("../migrations/agentCompactions.sql"),
        storedJson::Rewrite::None,
    ),
    (
        14,
        include_str!("../migrations/sessionSettings.sql"),
        storedJson::Rewrite::None,
    ),
    (
        15,
        include_str!("../migrations/approvalModes.sql"),
        storedJson::Rewrite::None,
    ),
    (
        16,
        include_str!("../migrations/hookNotices.sql"),
        storedJson::Rewrite::None,
    ),
    (
        17,
        include_str!("../migrations/anonymousSessions.sql"),
        storedJson::Rewrite::None,
    ),
    (
        18,
        include_str!("../migrations/permissionRules.sql"),
        storedJson::Rewrite::None,
    ),
    (
        19,
        include_str!("../migrations/memoryIndexReuse.sql"),
        storedJson::Rewrite::None,
    ),
    (
        20,
        include_str!("../migrations/sessionLabels.sql"),
        storedJson::Rewrite::None,
    ),
    (
        21,
        include_str!("../migrations/agentTeams.sql"),
        storedJson::Rewrite::None,
    ),
    (
        22,
        include_str!("../migrations/gatewayLocality.sql"),
        storedJson::Rewrite::GatewayLocality,
    ),
    (
        23,
        include_str!("../migrations/taskMemos.sql"),
        storedJson::Rewrite::None,
    ),
    (
        24,
        include_str!("../migrations/executionApprovals.sql"),
        storedJson::Rewrite::None,
    ),
    (
        25,
        include_str!("../migrations/triggerPublishers.sql"),
        storedJson::Rewrite::None,
    ),
    (
        26,
        include_str!("../migrations/executionActors.sql"),
        storedJson::Rewrite::None,
    ),
    (
        27,
        include_str!("../migrations/delegatedAuthority.sql"),
        storedJson::Rewrite::None,
    ),
    (
        28,
        include_str!("../migrations/approvalContinuations.sql"),
        storedJson::Rewrite::None,
    ),
    (
        29,
        include_str!("../migrations/folderWorkspaces.sql"),
        storedJson::Rewrite::None,
    ),
];
pub const SCHEMA_VERSION: u64 = MIGRATIONS[MIGRATIONS.len() - 1].0 as u64;

/// Brings an empty or known database to `SCHEMA_VERSION`. Each step reads the
/// version inside the write transaction that applies it, so concurrent
/// openers each observe either the step's absence or its committed result,
/// and a database that is already current is opened without a write lock.
async fn migrate(pool: &SqlitePool) -> Result<()> {
    let incompatible = |message: &str, version: i64| {
        Fault::new("storage.incompatible", message).param("version", version)
    };
    let observed: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(pool)
        .await
        .map_err(|error| database(error).param("initialization", "version"))?;
    if observed > SCHEMA_VERSION as i64 {
        return Err(incompatible(
            "Database schema is newer than this binary",
            observed,
        ));
    }
    // Versions only grow, so the unlocked read can skip an applied step but
    // never justify applying one.
    for &(step, script, rewrite) in MIGRATIONS.iter().filter(|(step, ..)| *step > observed) {
        let fail = |error: sqlx::Error| database(error).param("migration", step);
        let mut transaction = beginImmediate(pool).await.map_err(fail)?;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut *transaction)
            .await
            .map_err(fail)?;
        if version >= step {
            transaction.rollback().await.map_err(fail)?;
            continue;
        }
        // Version 0 means no schema at all; anything else in an unversioned
        // database was not created by a known step.
        let objects: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master")
            .fetch_one(&mut *transaction)
            .await
            .map_err(fail)?;
        if version == 0 && objects != 0 {
            return Err(incompatible(
                "Database predates the baseline schema",
                version,
            ));
        }
        sqlx::raw_sql(script)
            .execute(&mut *transaction)
            .await
            .map_err(fail)?;
        rewrite.apply(&mut transaction).await.map_err(fail)?;
        sqlx::raw_sql(&format!("PRAGMA user_version={step}"))
            .execute(&mut *transaction)
            .await
            .map_err(fail)?;
        transaction.commit().await.map_err(fail)?;
    }
    Ok(())
}

/// One record of a periodic scan. Each record is decoded on its own, so a
/// record that cannot be read is reported under its key beside the readable
/// ones instead of failing the scan.
pub struct ScanRow<T> {
    /// Primary identity of the scanned record.
    pub key: String,
    pub record: Result<T>,
}

#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
    write: Arc<notify::WriteLock>,
    /// The computers connected to this Host.
    connected: Arc<std::sync::RwLock<std::collections::BTreeSet<String>>>,
    pub dataDir: PathBuf,
}
impl Store {
    pub async fn open(dataDir: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(dataDir).await.map_err(database)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(dataDir, std::fs::Permissions::from_mode(0o700))
                .await
                .map_err(database)?;
        }
        let path = dataDir.join("armillarium.sqlite3");
        let options = SqliteConnectOptions::from_str("sqlite:")
            .map_err(|error| database(error).param("initialization", "options"))?
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        // WAL persists in the database. Set it once before pool connections can
        // race migrations; changing journal mode needs an exclusive lock and is
        // not covered by SQLite's ordinary busy timeout.
        let mut initial = SqliteConnection::connect_with(&options)
            .await
            .map_err(|error| database(error).param("initialization", "connect"))?;
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut initial)
            .await
            .map_err(|error| database(error).param("initialization", "journalRead"))?;
        if !mode.eq_ignore_ascii_case("wal") {
            let mode: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
                .fetch_one(&mut initial)
                .await
                .map_err(|error| database(error).param("initialization", "journalEnable"))?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(database("Database did not enter WAL mode"));
            }
        }
        initial
            .close()
            .await
            .map_err(|error| database(error).param("initialization", "journalClose"))?;
        let write = Arc::new(notify::WriteLock::default());
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .after_connect({
                let changes = write.changes.clone();
                move |connection, _| Box::pin(changes.clone().observe(connection))
            })
            .connect_with(options)
            .await
            .map_err(|error| database(error).param("initialization", "pool"))?;
        if let Err(fault) = migrate(&pool).await {
            pool.close().await;
            return Err(fault);
        }
        let store = Self {
            pool,
            write,
            connected: Arc::default(),
            dataDir: dataDir.into(),
        };
        tokio::fs::create_dir_all(store.dataDir.join("artifacts"))
            .await
            .map_err(database)?;
        tokio::fs::create_dir_all(store.dataDir.join("staging"))
            .await
            .map_err(database)?;
        Ok(store)
    }
    pub async fn ready(&self) -> bool {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .is_ok()
    }
    pub async fn close(&self) {
        self.pool.close().await;
    }
    pub fn journal(&self, sessionId: &str, runId: &str) -> Arc<StoreJournal> {
        Arc::new(StoreJournal {
            store: self.clone(),
            sessionId: sessionId.into(),
            runId: runId.into(),
        })
    }
}

#[cfg(test)]
mod migrationTests {
    use super::*;

    #[tokio::test]
    async fn releasedTaskMemoDatabaseUpgradesWithItsPendingApproval() {
        let dir = tempfile::tempdir().unwrap();
        let options = SqliteConnectOptions::new()
            .filename(dir.path().join("armillarium.sqlite3"))
            .create_if_missing(true);
        let mut db = SqliteConnection::connect_with(&options).await.unwrap();
        for &(step, sql, _) in MIGRATIONS.iter().take_while(|step| step.0 <= 23) {
            sqlx::raw_sql(sql).execute(&mut db).await.unwrap();
            sqlx::query(&format!("PRAGMA user_version={step}"))
                .execute(&mut db)
                .await
                .unwrap();
        }
        sqlx::raw_sql("INSERT INTO taskMemos VALUES ('ws',7,'memo');
          INSERT INTO triggers(id,revision,version,state) VALUES ('legacy',1,1,'paused');
          INSERT INTO triggerDefinitions(triggerId,revision,body,dependencyDigest,tzdbVersion) VALUES ('legacy',1,'{}','hash','tz');
          INSERT INTO sessions(id,state,workspaceId,snapshot) VALUES ('s','active','ws','{}');
          INSERT INTO runs(id,sessionId,state,request,snapshot,idemKey,requestHash) VALUES ('r','s','awaitingPermission','{}','{}','i','h');
          INSERT INTO approvals(id,sessionId,runId,callId,body,state) VALUES ('a','s','r','c','{}','pending');")
            .execute(&mut db).await.unwrap();
        assert_eq!(MIGRATIONS[23].0, 24);
        // Step 24 must convert the released approval before any subsequent step runs.
        sqlx::raw_sql(MIGRATIONS[23].1)
            .execute(&mut db)
            .await
            .unwrap();
        let owner: String =
            sqlx::query_scalar("SELECT ownerKind FROM executionApprovals WHERE id='a'")
                .fetch_one(&mut db)
                .await
                .unwrap();
        assert_eq!(owner, "run");
        sqlx::query("PRAGMA user_version=24")
            .execute(&mut db)
            .await
            .unwrap();
        db.close().await.unwrap();
        for _ in 0..2 {
            let store = Store::open(dir.path()).await.unwrap();
            let memo: (i64, String) =
                sqlx::query_as("SELECT revision,body FROM taskMemos WHERE workspaceId='ws'")
                    .fetch_one(&store.pool)
                    .await
                    .unwrap();
            assert_eq!(memo, (7, "memo".to_owned()));
            let state: String = sqlx::query_scalar(
                "SELECT state FROM approvals WHERE id='a' AND runId='r' AND callId='c'",
            )
            .fetch_one(&store.pool)
            .await
            .unwrap();
            assert_eq!(state, "pending");
            let publisher: Option<String> = sqlx::query_scalar(
                "SELECT publisher FROM triggerDefinitions WHERE triggerId='legacy' AND revision=1",
            )
            .fetch_one(&store.pool)
            .await
            .unwrap();
            assert!(publisher.is_none());
            store.close().await;
        }
    }
}
