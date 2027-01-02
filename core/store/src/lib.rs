use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    ApprovalJournal, CheckpointJournal, CompactionJournal, ContextJournal, Digest, EventSink,
    Fault, Id, InferenceJournal, ParkedToolTurn, Result, SamplingJournal, SummaryProgramJournal,
    TextMessage, ToolAttributeRules, ToolJournal, TranscriptJournal,
};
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
macro_rules! SessionColumns {
    () => {
        "Id,State,WorkspaceId,CreatedAt,Seq,Lifetime,Model,Controls,Archived,Anonymous,Name,Tags,MessageMode,\
(SELECT json_object('Id',w.Id,'Name',w.Name,'Branch',w.Branch) FROM Worktrees w WHERE w.Id=Sessions.WorktreeId) AS Worktree,\
(SELECT json_object('Folder',json_object('Id',f.Id,'DeviceId',f.DeviceId,'Device',c.Name,'Platform',c.Platform,'Path',f.Path),'Online',json('false')) FROM Folders f JOIN Devices c ON c.Id=f.DeviceId WHERE f.Id=Sessions.WorkspaceId) AS Folder,\
(SELECT json_object('Mode',m.Mode,'SetBy',m.SetBy,'SetAtUnixMs',m.SetAt) FROM SessionApprovalModes m WHERE m.SessionId=Sessions.Id) AS ApprovalMode,json_extract(Snapshot,'$.Recipe.Id') AS RecipeId,json_extract(Snapshot,'$.Recipe.Revision') AS RecipeRevision,\
CASE WHEN EXISTS (SELECT 1 FROM AttentionItems a WHERE a.SessionId=Sessions.Id AND a.Kind IN ('Approval','Decision','Reconcile')) THEN 'Waiting' \
WHEN EXISTS (SELECT 1 FROM Runs r WHERE r.SessionId=Sessions.Id AND r.State IN ('Queued','Running','AwaitingPermission')) \
OR EXISTS (SELECT 1 FROM AgentExecutions e WHERE e.SessionId=Sessions.Id AND e.State IN ('Queued','Running','WaitingApproval','Paused')) \
OR EXISTS (SELECT 1 FROM Jobs j WHERE j.SessionId=Sessions.Id AND j.State IN ('Queued','Running','Waiting')) THEN 'Working' ELSE 'Idle' END AS Activity"
    };
}
/// Columns read by `run_row`; a Run's frozen snapshot is read only by name.
macro_rules! RunColumns {
    () => {
        "Id,SessionId,State,Request,Settings,Error,CreatedAt,Actor,CASE WHEN State='ReconcileRequired' THEN (SELECT json_group_array(json(c.Request)) FROM UnresolvedToolAttempts c WHERE c.OwnerKind='Run' AND c.OwnerId=Runs.Id) END AS Unresolved"
    };
}

mod Activities;
mod Artifacts;
mod Attention;
pub use Attention::{AttentionChange, AttentionEntry, AttentionPlace};
mod Configs;
mod ConfigurationRemoval;
mod DevicePairings;
mod Devices;
pub mod Phones;
mod SandboxOperations;
mod SandboxSessions;
pub use SandboxSessions::SandboxBinding;
mod Sandboxes;
pub use DevicePairings::DevicePairingGrant;
mod Transfers;
pub use Devices::{DeviceCredential, DeviceStanding};
pub use Transfers::TransferRecord;
mod PromptSelections;
mod RecipeFamilies;
pub mod References;
pub use RecipeFamilies::{FamilyRecipes, RecipeRenaming};
/// The gateway consumer of probes an operator requests.
pub const ManualProbeConsumer: &str = "Host.Probe.Manual";
/// The least time between two manual probes of one instance.
pub const ManualProbeGapSeconds: u64 = 10;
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
use RunEffects::CommandActor;
pub use RunEffects::WithCommandActor;
mod Runs;
mod ScreenTime;
pub use ScreenTime::ScreenActivity;
mod SessionBranches;
mod SessionHistory;
mod SessionMetadata;
mod SessionRemoval;
mod StoredSessionSettings;
pub use StoredSessionSettings::InitialSettings;
mod SessionMessages;
mod Sessions;
pub use SessionMessages::{IsMessage, SessionPeer};
pub mod SnapshotReferences;
mod TransactionSteps;
mod VoiceTurns;
use Runs::*;
pub use Runs::{FolderAttempt, NewSession, RunAdmission};
use TransactionSteps::*;
pub use VoiceTurns::VoiceExchange;
mod ActivityLog;
mod Agents;
pub use Agents::TeamMember;
mod AutomaticCompaction;
mod Budgets;
mod CachedContents;
mod Compaction;
mod Credentials;
mod Crons;
mod Gateway;
pub use Gateway::ModelChangePlan;
mod Research;
mod ResearchCollection;
mod ResearchLedger;
mod StoredTaskMemos;
mod SummaryJournal;
pub use Credentials::CredentialVault;
mod GatewayAccounting;
mod GatewayCatalog;
mod Inputs;
mod JobBindings;
mod JobNotices;
mod Jobs;
mod MemoryArchive;
mod MemoryBackfill;
mod MemoryCapture;
mod MemoryEntries;
mod MemoryEvidence;
mod MemoryFederation;
mod MemoryGeneration;
mod MemoryIndexMaintenance;
mod MemoryInventory;
mod RunOutcomes;
pub use RunOutcomes::{CallOutcome, RunOutcome};
mod MemoryQuery;
mod MessageText;
pub use MemoryEntries::{EntryOrigin, VerifyOrigin};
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

fn Database(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Storage.Failure", Error.to_string())
}
/// Opens a transaction that holds the database write lock from its first
/// statement, for a database that has no write guard. A task of its own opens
/// it, so the open always reaches the point where the transaction has an
/// owner: a caller that is dropped while waiting leaves a transaction that is
/// rolled back, and a pooled connection is never handed on with a transaction
/// open.
async fn BeginImmediate(Pool: &SqlitePool) -> sqlx::Result<Transaction<'static, Sqlite>> {
    let Pool = Pool.clone();
    Notify::Completed(tokio::spawn(async move {
        Pool.begin_with("BEGIN IMMEDIATE").await
    }))
    .await?
}
/// Cursor a page hands back: its last item, or the cursor it was read from
/// when it holds no item.
fn PageCursor(Last: Option<String>, After: impl std::fmt::Display) -> String {
    Last.unwrap_or_else(|| After.to_string())
}
/// Upper ordinal bound of a history read: the stated cursor, or the newest
/// ordinal when the read states none.
fn BeforeBound(Before: Option<u64>) -> i64 {
    Before.unwrap_or(i64::MAX as u64).min(i64::MAX as u64) as i64
}
/// Lower identifier bound of a list read: the stated cursor, or the empty
/// string, which sorts before every identifier, when the read states none.
fn AfterIdentifier(After: Option<&str>) -> &str {
    After.unwrap_or("")
}
/// Revision of a versioned record's head: a record that was never written
/// has revision 0, the revision its first write expects.
fn HeadRevision(Current: Option<i64>) -> u64 {
    Current.unwrap_or(0) as u64
}
fn Encode<T: serde::Serialize>(Value: &T) -> Result<String> {
    ArmillaryServerPorts::StableJson::ToString(Value).map_err(Database)
}
fn Decode<T: DeserializeOwned>(Value: &str) -> Result<T> {
    serde_json::from_str(Value).map_err(Database)
}
fn Wire<T: serde::Serialize>(Value: &T) -> Result<String> {
    Ok(serde_json::to_value(Value)
        .map_err(Database)?
        .as_str()
        .ok_or_else(|| Database("Expected enum"))?
        .into())
}

/// Admits the idempotency key of a write: present and within its bound.
pub(crate) fn RequireIdempotencyKey(Key: &str) -> Result<()> {
    if Key.is_empty() || Key.len() > Limits::IdempotencyKeyBytes {
        return Err(IdempotencyRequired());
    }
    Ok(())
}
/// The fault for a write that arrives without a usable idempotency key.
pub(crate) fn IdempotencyRequired() -> Fault {
    Fault::New(
        "Idempotency.Required",
        format!(
            "A bounded {} is required",
            ArmillaryProtocol::HeaderIdempotencyKey
        ),
    )
}

/// The version of the schema a new store receives.
const Baseline: i64 = 36;
/// One schema step: a script, or a rewrite of stored documents in Rust.
enum SchemaStep {
    Script(&'static str),
    /// Step 39; with `true`, step 40, which keeps the recorded revision where
    /// a reference of a pre-ID snapshot names another.
    SnapshotReferences(bool),
    /// Step 41: names unique per principal, later duplicates numbered.
    DeviceNames,
    /// Step 49: a script, then collection policies without the record kinds
    /// they collected and the search index of the messages already committed.
    CitedMemory(&'static str),
    MemoryEntries(&'static str),
}
/// Schema steps after the baseline, in order. Each changes the schema left by
/// the step before it. A step holds definitions only: the transaction and
/// the version belong to `Migrate`.
const Migrations: &[(i64, SchemaStep)] = &[
    (
        37,
        SchemaStep::Script(include_str!("../schema/37-ProviderDrivers.sql")),
    ),
    (
        38,
        SchemaStep::Script(include_str!("../schema/38-SnapshotBindingDrivers.sql")),
    ),
    (39, SchemaStep::SnapshotReferences(false)),
    (40, SchemaStep::SnapshotReferences(true)),
    (41, SchemaStep::DeviceNames),
    (
        42,
        SchemaStep::Script(include_str!("../schema/42-Devices.sql")),
    ),
    (
        43,
        SchemaStep::Script(include_str!("../schema/43-DeviceMembership.sql")),
    ),
    (
        44,
        SchemaStep::Script(include_str!("../schema/44-DevicePrograms.sql")),
    ),
    (
        45,
        SchemaStep::Script(include_str!("../schema/45-Transfers.sql")),
    ),
    (
        46,
        SchemaStep::Script(include_str!("../schema/46-TransferEndpoints.sql")),
    ),
    (
        47,
        SchemaStep::Script(include_str!("../schema/47-TransferOffers.sql")),
    ),
    (
        48,
        SchemaStep::Script(include_str!("../schema/48-TransferEndpointNames.sql")),
    ),
    (
        49,
        SchemaStep::CitedMemory(include_str!("../schema/49-CitedMemory.sql")),
    ),
    (
        50,
        SchemaStep::Script(include_str!("../schema/50-DeviceShells.sql")),
    ),
    (
        51,
        SchemaStep::MemoryEntries(include_str!("../schema/51-MemoryEntries.sql")),
    ),
    (
        52,
        SchemaStep::Script(include_str!("../schema/52-SessionMessages.sql")),
    ),
    (
        53,
        SchemaStep::Script(include_str!("../schema/53-DeviceIcons.sql")),
    ),
    (
        54,
        SchemaStep::Script(include_str!("../schema/54-DevicePairings.sql")),
    ),
    (
        55,
        SchemaStep::Script(include_str!("../schema/55-Sandboxes.sql")),
    ),
    (
        56,
        SchemaStep::Script(include_str!("../schema/56-SandboxDecisions.sql")),
    ),
    (
        57,
        SchemaStep::Script(include_str!("../schema/57-SandboxSessions.sql")),
    ),
    (
        58,
        SchemaStep::Script(include_str!("../schema/58-FolderNames.sql")),
    ),
    (
        59,
        SchemaStep::Script(include_str!("../schema/59-FolderMounts.sql")),
    ),
    (
        60,
        SchemaStep::Script(include_str!("../schema/60-Billing.sql")),
    ),
    (
        61,
        SchemaStep::Script(include_str!("../schema/61-Phones.sql")),
    ),
    (
        62,
        SchemaStep::Script(include_str!("../schema/62-AdministratorPhones.sql")),
    ),
    (
        63,
        SchemaStep::Script(include_str!("../schema/63-FolderUnmount.sql")),
    ),
    (
        64,
        SchemaStep::Script(include_str!("../schema/64-MemoryEntryStates.sql")),
    ),
    (
        65,
        SchemaStep::Script(include_str!("../schema/65-ScreenConfigurations.sql")),
    ),
    (
        66,
        SchemaStep::Script(include_str!("../schema/66-DeviceScreens.sql")),
    ),
    (
        67,
        SchemaStep::Script(include_str!("../schema/67-ApprovalReview.sql")),
    ),
    (
        68,
        SchemaStep::Script(include_str!("../schema/68-ScreenInputs.sql")),
    ),
    (
        69,
        SchemaStep::Script(include_str!("../schema/69-ScreenTime.sql")),
    ),
];
/// The oldest schema a backup may hold.
pub(crate) const OldestSchema: u64 = Baseline as u64;
pub const SchemaVersion: u64 = match Migrations.last() {
    Some(Step) => Step.0 as u64,
    None => Baseline as u64,
};

/// Installs the schema of a new store.
async fn InitializeEmpty(Pool: &SqlitePool) -> Result<i64> {
    let Version = Baseline;
    let mut Transaction = BeginImmediate(Pool).await.map_err(Database)?;
    let Observed: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
    if Observed != 0 {
        Transaction.rollback().await.map_err(Database)?;
        return Ok(Observed);
    }
    let Objects: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_schema")
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
    if Objects != 0 {
        return Err(Fault::New(
            "Storage.Incompatible",
            "Database predates the baseline schema",
        )
        .Param("Version", Observed));
    }
    sqlx::raw_sql(include_str!("../schema/Baseline.sql"))
        .execute(&mut *Transaction)
        .await
        .map_err(Database)?;
    sqlx::raw_sql(&format!("PRAGMA user_version={Version}"))
        .execute(&mut *Transaction)
        .await
        .map_err(Database)?;
    Transaction.commit().await.map_err(Database)?;
    Ok(Version)
}

/// Brings an empty or known database to `SchemaVersion`. Each step reads the
/// version inside the write transaction that applies it, so concurrent
/// openers each observe either the step's absence or its committed result,
/// and a database that is already current is opened without a write lock.
async fn Migrate(Pool: &SqlitePool) -> Result<()> {
    let Incompatible = |Message: &str, Version: i64| {
        Fault::New("Storage.Incompatible", Message).Param("Version", Version)
    };
    let Observed: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(Pool)
        .await
        .map_err(|Error| Database(Error).Param("Initialization", "Version"))?;
    let Observed = if Observed == 0 {
        InitializeEmpty(Pool).await?
    } else {
        Observed
    };
    if Observed > SchemaVersion as i64 {
        return Err(Incompatible(
            "Database schema is newer than this binary",
            Observed,
        ));
    }
    if Observed < Baseline {
        return Err(Incompatible(
            "Database predates the baseline schema",
            Observed,
        ));
    }
    // Versions only grow, so the unlocked read can skip an applied step but
    // never justify applying one.
    for (Step, Change) in Migrations.iter().filter(|(Step, ..)| *Step > Observed) {
        let Step = *Step;
        let Fail = |Error: sqlx::Error| Database(Error).Param("Migration", Step);
        let mut Transaction = BeginImmediate(Pool).await.map_err(Fail)?;
        let Version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Fail)?;
        if Version >= Step {
            Transaction.rollback().await.map_err(Fail)?;
            continue;
        }
        // The pre-integration sandbox branch also used version 54.
        // Refuse it before changing either the schema or the version.
        if Step == 55 {
            let Compatible: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='DevicePairings')
                 AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='Sandboxes')",
            )
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Fail)?;
            if !Compatible {
                return Err(Incompatible(
                    "Expected the device pairing migration",
                    Version,
                ));
            }
        }
        if Step == 56 {
            let Tables: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN
                 ('DevicePairings','DevicePairingOrigins','Sandboxes','SandboxGrants','SandboxOperations','SandboxLeases','SandboxAudit')",
            ).fetch_one(&mut *Transaction).await.map_err(Fail)?;
            if Tables != 7 {
                return Err(Incompatible("Expected the sandbox ledger", Version));
            }
        }
        if Step == 57 {
            let Valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='SandboxDecisions') AND NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='SandboxSessions')")
                .fetch_one(&mut *Transaction).await.map_err(Fail)?;
            if !Valid {
                return Err(Incompatible("Expected sandbox decisions", Version));
            }
        }
        match Change {
            SchemaStep::Script(Script) => {
                sqlx::raw_sql(Script)
                    .execute(&mut *Transaction)
                    .await
                    .map_err(Fail)?;
            }
            SchemaStep::SnapshotReferences(KeepRecorded) => {
                SnapshotReferences::Migrate(&mut Transaction, Step, *KeepRecorded)
                    .await
                    .map_err(Fail)?;
            }
            SchemaStep::DeviceNames => {
                Devices::UniqueNames(&mut Transaction).await.map_err(Fail)?;
            }
            SchemaStep::MemoryEntries(Script) => {
                sqlx::raw_sql(Script)
                    .execute(&mut *Transaction)
                    .await
                    .map_err(Fail)?;
                MemoryEntries::RemoveDocumentMemory(&mut Transaction)
                    .await
                    .map_err(Fail)?;
            }
            SchemaStep::CitedMemory(Script) => {
                sqlx::raw_sql(Script)
                    .execute(&mut *Transaction)
                    .await
                    .map_err(Fail)?;
                MemoryCapture::RewritePolicies(&mut Transaction)
                    .await
                    .map_err(Fail)?;
                MessageText::Backfill(&mut Transaction)
                    .await
                    .map_err(Fail)?;
            }
        }
        if Step == 61 {
            Phones::Import(&mut Transaction).await?;
        }
        sqlx::raw_sql(&format!("PRAGMA user_version={Step}"))
            .execute(&mut *Transaction)
            .await
            .map_err(Fail)?;
        Transaction.commit().await.map_err(Fail)?;
    }
    // An independent migration can have the same user_version. Never treat
    // an unrelated database as a current, empty sandbox ledger.
    let Tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN
         ('DevicePairings','DevicePairingOrigins','Sandboxes','SandboxGrants','SandboxOperations','SandboxLeases','SandboxAudit','SandboxDecisions','SandboxSessions')",
    )
    .fetch_one(Pool)
    .await
    .map_err(Database)?;
    let Directory: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('Phones','PhoneBindings','PhoneChanges')",
    ).fetch_one(Pool).await.map_err(Database)?;
    if Directory != 3 {
        return Err(Incompatible("The phone directory is incomplete", Observed));
    }
    if Tables != 9 {
        return Err(Incompatible("The sandbox ledger is incomplete", Observed));
    }
    Ok(())
}

/// One record of a periodic scan. Each record is decoded on its own, so a
/// record that cannot be read is reported under its key beside the readable
/// ones instead of failing the scan.
pub struct ScanRow<T> {
    /// Primary identity of the scanned record.
    pub Key: String,
    pub Record: Result<T>,
}

#[derive(Clone)]
pub struct Store {
    Pool: SqlitePool,
    Write: Arc<Notify::WriteLock>,
    /// The devices connected to this Host.
    MobileLinks: Arc<std::sync::RwLock<BTreeMap<String, Phones::Link>>>,
    Connected: Arc<std::sync::RwLock<std::collections::BTreeSet<String>>>,
    pub DataDir: PathBuf,
}
impl Store {
    pub async fn Open(DataDir: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(DataDir).await.map_err(Database)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(DataDir, std::fs::Permissions::from_mode(0o700))
                .await
                .map_err(Database)?;
        }
        // Serialize WAL setup and migrations across processes. An upgrade can
        // legitimately outlive the busy timeout used by ordinary writers.
        let LockPath = DataDir.join("SchemaMigration.lock");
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
        .map_err(Database)?
        .map_err(Database)?;
        let Path = DataDir.join("armillarium.sqlite3");
        let Options = SqliteConnectOptions::from_str("sqlite:")
            .map_err(|Error| Database(Error).Param("Initialization", "Options"))?
            .filename(Path)
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        // WAL persists in the database. Set it once before pool connections can
        // race migrations; changing journal mode needs an exclusive lock and is
        // not covered by SQLite's ordinary busy timeout.
        let mut Initial = SqliteConnection::connect_with(&Options)
            .await
            .map_err(|Error| Database(Error).Param("Initialization", "Connect"))?;
        let Mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut Initial)
            .await
            .map_err(|Error| Database(Error).Param("Initialization", "JournalRead"))?;
        if !Mode.eq_ignore_ascii_case("wal") {
            let Mode: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
                .fetch_one(&mut Initial)
                .await
                .map_err(|Error| Database(Error).Param("Initialization", "JournalEnable"))?;
            if !Mode.eq_ignore_ascii_case("wal") {
                return Err(Database("Database did not enter WAL mode"));
            }
        }
        Initial
            .close()
            .await
            .map_err(|Error| Database(Error).Param("Initialization", "JournalClose"))?;
        let Write = Arc::new(Notify::WriteLock::default());
        let Pool = SqlitePoolOptions::new()
            .max_connections(5)
            .after_connect({
                let Changes = Write.Changes.clone();
                move |Connection, _| Box::pin(Changes.clone().Observe(Connection))
            })
            .connect_with(Options)
            .await
            .map_err(|Error| Database(Error).Param("Initialization", "Pool"))?;
        if let Err(Fault) = Migrate(&Pool).await {
            Pool.close().await;
            return Err(Fault);
        }
        drop(MigrationLock);
        let Store = Self {
            Pool,
            Write,
            MobileLinks: Arc::default(),
            Connected: Arc::default(),
            DataDir: DataDir.into(),
        };
        tokio::fs::create_dir_all(Store.DataDir.join("artifacts"))
            .await
            .map_err(Database)?;
        tokio::fs::create_dir_all(Store.DataDir.join("staging"))
            .await
            .map_err(Database)?;
        Ok(Store)
    }
    pub async fn Ready(&self) -> bool {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.Pool)
            .await
            .is_ok()
    }
    pub async fn Close(&self) {
        self.Pool.close().await;
    }
    pub fn Journal(&self, SessionId: &str, RunId: &str) -> Arc<StoreJournal> {
        Arc::new(StoreJournal {
            Store: self.clone(),
            SessionId: SessionId.into(),
            RunId: RunId.into(),
        })
    }
}
