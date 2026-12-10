use ArmillaryCore::{
    EventSink, Fault, Journal, ParkedToolTurn, Result, ToolAttributeRules, digest, id, textMessage,
};
use ArmillaryProtocol::*;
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
        "Id,State,WorkspaceId,CreatedAt,Seq,Lifetime,Model,Controls,Archived,Anonymous,Name,Tags,\
(SELECT json_object('id',w.Id,'name',w.Name,'branch',w.Branch) FROM Worktrees w WHERE w.Id=Sessions.WorktreeId) AS Worktree,\
(SELECT json_object('folder',json_object('id',f.Id,'computerId',f.ComputerId,'computer',c.Name,'platform',c.Platform,'path',f.Path),'online',json('false')) FROM Folders f JOIN Computers c ON c.Id=f.ComputerId WHERE f.Id=Sessions.WorkspaceId) AS Folder,\
(SELECT json_object('mode',m.Mode,'setBy',m.SetBy,'setAtUnixMs',m.SetAt) FROM SessionApprovalModes m WHERE m.SessionId=Sessions.Id) AS ApprovalMode,json_extract(Snapshot,'$.recipe.id') AS RecipeId,json_extract(Snapshot,'$.recipe.revision') AS RecipeRevision,\
CASE WHEN EXISTS (SELECT 1 FROM AttentionItems a WHERE a.SessionId=Sessions.Id AND a.Kind IN ('approval','decision','reconcile')) THEN 'waiting' \
WHEN EXISTS (SELECT 1 FROM Runs r WHERE r.SessionId=Sessions.Id AND r.State IN ('queued','running','awaitingPermission')) \
OR EXISTS (SELECT 1 FROM AgentExecutions e WHERE e.SessionId=Sessions.Id AND e.State IN ('queued','running','waitingApproval','paused')) \
OR EXISTS (SELECT 1 FROM Jobs j WHERE j.SessionId=Sessions.Id AND j.State IN ('queued','running','waiting')) THEN 'working' ELSE 'idle' END AS Activity"
    };
}
/// Columns read by `run_row`; a Run's frozen snapshot is read only by name.
macro_rules! runColumns {
    () => {
        "Id,SessionId,State,Request,Settings,Error,CreatedAt,Actor,CASE WHEN State='reconcileRequired' THEN (SELECT json_group_array(json(c.Request)) FROM UnresolvedToolAttempts c WHERE c.OwnerKind='run' AND c.OwnerId=Runs.Id) END AS Unresolved"
    };
}

mod Activities;
mod Artifacts;
mod Attention;
pub use Attention::{AttentionChange, AttentionEntry, AttentionPlace};
mod Computers;
mod Configs;
mod ConfigurationRemoval;
mod PromptSelections;
mod RecipeFamilies;
pub use RecipeFamilies::{RecipeRenaming, familyRecipes};
/// The gateway consumer of probes an operator requests.
pub const MANUAL_PROBE_CONSUMER: &str = "host.probe.manual";
/// The least time between two manual probes of one instance.
pub const MANUAL_PROBE_GAP_SECONDS: u64 = 10;
mod Limits;
mod RunJournal;
pub use ModelCalls::{AcceptedModelCall, CallTurn, ModelCallSettlement};
pub use Principals::StoredKey;
pub use RunJournal::StoreJournal;
pub use Sessions::SessionTerms;
mod ApprovalModes;
mod PermissionRules;
pub use PermissionRules::RuleGrant;
mod Hooks;
mod ModelCalls;
mod Principals;
mod RunEffects;
use RunEffects::commandActor;
pub use RunEffects::withCommandActor;
mod Runs;
mod SessionBranches;
mod SessionHistory;
mod SessionMetadata;
mod SessionRemoval;
mod StoredSessionSettings;
pub use StoredSessionSettings::initialSettings;
mod Sessions;
mod StoredJson;
mod TransactionSteps;
pub use Runs::RunAdmission;
use Runs::*;
use TransactionSteps::*;
mod ActivityLog;
mod Agents;
pub use Agents::TeamMember;
mod AutomaticCompaction;
mod Budgets;
mod Compaction;
mod Credentials;
mod Crons;
mod Gateway;
mod Research;
mod ResearchCollection;
mod ResearchLedger;
mod StoredTaskMemos;
mod SummaryJournal;
pub use Credentials::CredentialVault;
mod ExecutionReceipts;
mod GatewayAccounting;
mod GatewayCatalog;
mod Inputs;
mod JobBindings;
mod Jobs;
mod Memory;
mod MemoryArchive;
mod MemoryBackfill;
mod MemoryCapture;
mod MemoryEvidence;
mod MemoryFederation;
mod MemoryGeneration;
mod MemoryIndexMaintenance;
mod MemoryInventory;
mod MemoryQuery;
mod PrivateMemory;
mod SourceContext;
pub use MemoryCapture::CaptureLease;
mod ModelSelectors;
mod Native;
mod Notify;
pub use Notify::{Subscription, Topic};
mod Triggers;
mod Waits;
pub use Triggers::{PendingTriggerFire, TriggerAdmission, TriggerPublisher};
mod WorkflowBudgets;
mod WorkflowIterations;
mod WorkflowRetries;
mod WorkflowSubmission;
mod Workflows;
mod Worktrees;
pub use Worktrees::{NewWorktree, WorktreeRecord};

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
    Notify::completed(tokio::spawn(async move {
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
    ArmillaryCore::StableJson::toString(value).map_err(database)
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
    if key.is_empty() || key.len() > Limits::IDEMPOTENCY_KEY_BYTES {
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
            ArmillaryProtocol::HeaderIdempotencyKey
        ),
    )
}

/// Schema steps in order. The first is the complete baseline; every later
/// step changes the schema left by the step before it. A script holds
/// definitions only: the transaction and the version belong to `migrate`.
/// A step's stored-JSON rewrite runs after its script in the same transaction.
const MIGRATIONS: &[(i64, &str, StoredJson::Rewrite)] = &[
    (
        1,
        include_str!("../migrations/baseline.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        2,
        include_str!("../migrations/workflowOrchestration.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        3,
        include_str!("../migrations/gatewayInstancePolicies.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        4,
        include_str!("../migrations/clientApi.sql"),
        StoredJson::Rewrite::ClientApi,
    ),
    (
        5,
        include_str!("../migrations/attention.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        6,
        include_str!("../migrations/jobBindings.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        7,
        include_str!("../migrations/jobAdmission.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        8,
        include_str!("../migrations/sessionWorktrees.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        9,
        include_str!("../migrations/remoteExecutions.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        10,
        include_str!("../migrations/sessionArchive.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        11,
        include_str!("../migrations/recipeFamilies.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        12,
        include_str!("../migrations/configDeletions.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        13,
        include_str!("../migrations/agentCompactions.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        14,
        include_str!("../migrations/sessionSettings.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        15,
        include_str!("../migrations/approvalModes.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        16,
        include_str!("../migrations/hookNotices.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        17,
        include_str!("../migrations/anonymousSessions.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        18,
        include_str!("../migrations/permissionRules.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        19,
        include_str!("../migrations/memoryIndexReuse.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        20,
        include_str!("../migrations/sessionLabels.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        21,
        include_str!("../migrations/agentTeams.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        22,
        include_str!("../migrations/gatewayLocality.sql"),
        StoredJson::Rewrite::GatewayLocality,
    ),
    (
        23,
        include_str!("../migrations/taskMemos.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        24,
        include_str!("../migrations/executionApprovals.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        25,
        include_str!("../migrations/triggerPublishers.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        26,
        include_str!("../migrations/executionActors.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        27,
        include_str!("../migrations/delegatedAuthority.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        28,
        include_str!("../migrations/approvalContinuations.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        29,
        include_str!("../migrations/folderWorkspaces.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        30,
        include_str!("../migrations/executionAccounting.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        31,
        include_str!("../migrations/attentionReplacement.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        32,
        include_str!("../migrations/PascalCaseIdentifiers.sql"),
        StoredJson::Rewrite::None,
    ),
    (
        33,
        include_str!("../migrations/JobExecutionClass.sql"),
        StoredJson::Rewrite::None,
    ),
];
pub const SCHEMA_VERSION: u64 = MIGRATIONS[MIGRATIONS.len() - 1].0 as u64;

/// Install the schema of a new store without renaming hundreds of empty columns.
async fn InitializeEmpty(Pool: &SqlitePool) -> Result<i64> {
    let Version: i64 = 32;
    let mut Transaction = beginImmediate(Pool).await.map_err(database)?;
    let Observed: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *Transaction)
        .await
        .map_err(database)?;
    if Observed != 0 {
        Transaction.rollback().await.map_err(database)?;
        return Ok(Observed);
    }
    let Objects: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_schema")
        .fetch_one(&mut *Transaction)
        .await
        .map_err(database)?;
    if Objects != 0 {
        return Err(Fault::new(
            "storage.incompatible",
            "Database predates the baseline schema",
        )
        .param("version", Observed));
    }
    sqlx::raw_sql(include_str!("../schema/Empty32.sql"))
        .execute(&mut *Transaction)
        .await
        .map_err(database)?;
    sqlx::raw_sql(&format!("PRAGMA user_version={Version}"))
        .execute(&mut *Transaction)
        .await
        .map_err(database)?;
    Transaction.commit().await.map_err(database)?;
    Ok(Version)
}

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
    let observed = if observed == 0 {
        InitializeEmpty(pool).await?
    } else {
        observed
    };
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
    write: Arc<Notify::WriteLock>,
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
        // Serialize WAL setup and migrations across processes. An upgrade can
        // legitimately outlive the busy timeout used by ordinary writers.
        let LockPath = dataDir.join("SchemaMigration.lock");
        let MigrationLock = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
            let Lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(LockPath)?;
            Lock.lock()?;
            Ok(Lock)
        })
        .await
        .map_err(database)?
        .map_err(database)?;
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
        let write = Arc::new(Notify::WriteLock::default());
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
        drop(MigrationLock);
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
mod MigrationTests {
    use super::*;

    #[tokio::test]
    async fn FreshSchemaMatchesAllHistoricalSteps() {
        let Options = SqliteConnectOptions::new()
            .in_memory(true)
            .foreign_keys(true);
        let mut Fresh = SqliteConnection::connect_with(&Options).await.unwrap();
        let mut Upgraded = SqliteConnection::connect_with(&Options).await.unwrap();
        sqlx::raw_sql(include_str!("../schema/Empty32.sql"))
            .execute(&mut Fresh)
            .await
            .unwrap();
        for &(_, Script, _) in MIGRATIONS.iter().take_while(|Step| Step.0 <= 32) {
            sqlx::raw_sql(Script).execute(&mut Upgraded).await.unwrap();
        }
        // Trigger creation order can affect the order in which SQLite runs them.
        for Query in [
            "SELECT name, coalesce(sql,'') FROM sqlite_schema ORDER BY type, name",
            "SELECT name, sql FROM sqlite_schema WHERE type='trigger' ORDER BY rowid",
        ] {
            let Read = || sqlx::query_as::<_, (String, String)>(Query);
            assert_eq!(
                Read().fetch_all(&mut Fresh).await.unwrap(),
                Read().fetch_all(&mut Upgraded).await.unwrap()
            );
        }
        let Tables: Vec<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table'")
                .fetch_all(&mut Upgraded)
                .await
                .unwrap();
        for Table in Tables {
            let Query = format!(r#"SELECT * FROM "{Table}" ORDER BY rowid"#);
            let Rows = sqlx::query(&Query).fetch_all(&mut Fresh).await.unwrap();
            let Originals = sqlx::query(&Query).fetch_all(&mut Upgraded).await.unwrap();
            assert_eq!(Rows.len(), Originals.len(), "{Table}");
            // The one nonempty seed table contains the initial attention cursor.
            if !Rows.is_empty() {
                assert_eq!(Table, "AttentionCounter");
                assert_eq!(Rows[0].get::<i64, _>(0), Originals[0].get::<i64, _>(0));
                assert_eq!(Rows[0].get::<i64, _>(1), Originals[0].get::<i64, _>(1));
            }
        }
    }

    #[tokio::test]
    async fn PascalCaseUpgradePreservesAuthorityAndUncertainAttempts() {
        let Directory = tempfile::tempdir().unwrap();
        let Options = SqliteConnectOptions::new()
            .filename(Directory.path().join("armillarium.sqlite3"))
            .create_if_missing(true);
        let mut Database = SqliteConnection::connect_with(&Options).await.unwrap();
        for &(_, Script, _) in MIGRATIONS.iter().take_while(|Step| Step.0 <= 31) {
            sqlx::raw_sql(Script).execute(&mut Database).await.unwrap();
        }
        sqlx::raw_sql(r#"
            INSERT INTO sessions(id,state,workspaceId,snapshot) VALUES ('MySession','active','MyFolder','{}');
            INSERT INTO runs(id,sessionId,state,request,snapshot,idemKey,requestHash)
                VALUES ('MyRun','MySession','queued','{}','{}','UserKey','V2-Hash');
            INSERT INTO executionApprovals(id,ownerKind,sessionId,runId,callId,body,state)
                VALUES ('A1','run','MySession','MyRun','Tool1','{"previewDigest":"V2-Digest"}','pending');
            INSERT INTO gatewayCalls(id,request,body,consumer,createdMs) VALUES ('C1','V2-Signed','{}','MyRoute',0);
            INSERT INTO gatewayAttempts(id,callId,number,state,instanceId,consumer,createdMs,admission,body)
                VALUES ('T1','C1',1,'uncertain','MyModel','MyRoute',0,'{}','{"provider_field":"MyValue"}');
            PRAGMA user_version=31;
        "#).execute(&mut Database).await.unwrap();
        // A name collision halfway through the upgrade must roll back earlier renames.
        sqlx::query("CREATE TABLE Migration32_runs (fixture INTEGER)")
            .execute(&mut Database)
            .await
            .unwrap();
        Database.close().await.unwrap();
        assert!(Store::open(Directory.path()).await.is_err());
        let mut Database = SqliteConnection::connect_with(&Options).await.unwrap();
        let Version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut Database)
            .await
            .unwrap();
        assert_eq!(Version, 31);
        let OldTable: String =
            sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE name='sessions'")
                .fetch_one(&mut Database)
                .await
                .unwrap();
        assert_eq!(OldTable, "sessions");
        sqlx::query("DROP TABLE Migration32_runs")
            .execute(&mut Database)
            .await
            .unwrap();
        Database.close().await.unwrap();
        for _ in 0..2 {
            let Storage = Store::open(Directory.path()).await.unwrap();
            let OldNames: Vec<String> = sqlx::query_scalar(
                "SELECT name FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' AND name GLOB '[a-z]*'
                 UNION ALL SELECT s.name || '.' || c.name FROM sqlite_schema s, pragma_table_xinfo(s.name) c
                 WHERE s.type IN ('table','view') AND s.name NOT GLOB 'sqlite_*' AND c.name GLOB '[a-z]*'",
            )
            .fetch_all(&Storage.pool)
            .await
            .unwrap();
            assert!(OldNames.is_empty(), "{OldNames:?}");
            let Approval = sqlx::query("SELECT State,Body,RunId FROM Approvals WHERE Id='A1'")
                .fetch_one(&Storage.pool)
                .await
                .unwrap();
            assert_eq!(Approval.get::<String, _>("State"), "pending");
            assert_eq!(
                Approval.get::<String, _>("Body"),
                r#"{"previewDigest":"V2-Digest"}"#
            );
            assert_eq!(Approval.get::<String, _>("RunId"), "MyRun");
            let Attempt =
                sqlx::query("SELECT State,Body,InstanceId FROM GatewayAttempts WHERE Id='T1'")
                    .fetch_one(&Storage.pool)
                    .await
                    .unwrap();
            assert_eq!(Attempt.get::<String, _>("State"), "uncertain");
            assert_eq!(
                Attempt.get::<String, _>("Body"),
                r#"{"provider_field":"MyValue"}"#
            );
            assert_eq!(Attempt.get::<String, _>("InstanceId"), "MyModel");
            let Hash: String = sqlx::query_scalar("SELECT RequestHash FROM Runs WHERE Id='MyRun'")
                .fetch_one(&Storage.pool)
                .await
                .unwrap();
            assert_eq!(Hash, "V2-Hash");
            assert!(
                sqlx::query("PRAGMA foreign_key_check")
                    .fetch_optional(&Storage.pool)
                    .await
                    .unwrap()
                    .is_none()
            );
            let Integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
                .fetch_one(&Storage.pool)
                .await
                .unwrap();
            assert_eq!(Integrity, "ok");
            Storage.close().await;
        }
    }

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
        sqlx::raw_sql("INSERT INTO TaskMemos VALUES ('ws',7,'memo');
          INSERT INTO Triggers(Id,Revision,Version,State) VALUES ('legacy',1,1,'paused');
          INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion) VALUES ('legacy',1,'{}','hash','tz');
          INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot) VALUES ('s','active','ws','{}');
          INSERT INTO Runs(Id,SessionId,State,Request,Snapshot,IdemKey,RequestHash) VALUES ('r','s','awaitingPermission','{}','{}','i','h');
          INSERT INTO Approvals(Id,SessionId,RunId,CallId,Body,State) VALUES ('a','s','r','c','{}','pending');")
            .execute(&mut db).await.unwrap();
        assert_eq!(MIGRATIONS[23].0, 24);
        // Step 24 must convert the released approval before any subsequent step runs.
        sqlx::raw_sql(MIGRATIONS[23].1)
            .execute(&mut db)
            .await
            .unwrap();
        let owner: String =
            sqlx::query_scalar("SELECT OwnerKind FROM ExecutionApprovals WHERE Id='a'")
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
                sqlx::query_as("SELECT Revision,Body FROM TaskMemos WHERE WorkspaceId='ws'")
                    .fetch_one(&store.pool)
                    .await
                    .unwrap();
            assert_eq!(memo, (7, "memo".to_owned()));
            let state: String = sqlx::query_scalar(
                "SELECT State FROM Approvals WHERE Id='a' AND RunId='r' AND CallId='c'",
            )
            .fetch_one(&store.pool)
            .await
            .unwrap();
            assert_eq!(state, "pending");
            let publisher: Option<String> = sqlx::query_scalar(
                "SELECT Publisher FROM TriggerDefinitions WHERE TriggerId='legacy' AND Revision=1",
            )
            .fetch_one(&store.pool)
            .await
            .unwrap();
            assert!(publisher.is_none());
            store.close().await;
        }
    }
}
