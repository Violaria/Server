use ArmillaryStore::Store;
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};

const Rollback: &str = concat!(
    include_str!("../schema/rollback/69-ScreenTime.sql"),
    "\n",
    include_str!("../schema/rollback/68-ScreenInputs.sql"),
    "\n",
    include_str!("../schema/rollback/67-ApprovalReview.sql"),
    "\n",
    include_str!("../schema/rollback/66-DeviceScreens.sql"),
    "\n",
    include_str!("../schema/rollback/65-ScreenConfigurations.sql"),
    "\n",
    include_str!("../schema/rollback/64-MemoryEntryStates.sql"),
    "\n",
    include_str!("../schema/rollback/63-FolderUnmount.sql"),
    "\n",
    include_str!("../schema/rollback/62-AdministratorPhones.sql"),
    "\n",
    include_str!("../schema/rollback/61-Phones.sql"),
    "\n",
    include_str!("../schema/rollback/60-Billing.sql"),
    "\n",
    include_str!("../schema/rollback/59-FolderMounts.sql"),
    "\n",
    include_str!("../schema/rollback/58-FolderNames.sql"),
    "\n",
    include_str!("../schema/rollback/57-SandboxSessions.sql"),
    "\n",
    include_str!("../schema/rollback/56-SandboxDecisions.sql"),
    "\n",
    include_str!("../schema/rollback/55-Sandboxes.sql")
);
const Register: &str = "INSERT INTO Sandboxes VALUES('vm',1,'guest','manager','instance','{}','Exclusive','Ready','device','folder')";
const Session: &str =
    "INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot) VALUES('session','Idle','work','{}')";

async fn Database(Dir: &std::path::Path) -> SqlitePool {
    Store::Open(Dir).await.unwrap();
    SqlitePool::connect_with(SqliteConnectOptions::new().filename(Dir.join("armillarium.sqlite3")))
        .await
        .unwrap()
}

#[tokio::test]
async fn ExistingDevicesAndSessionsSurviveRollbackAndUpgradeWithoutAdoption() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Join =
        serde_json::from_value(serde_json::json!({"Name":"Sandbox","Platform":"Linux"})).unwrap();
    let Id = Store.JoinDevice("owner", &Join, None, 90).await.unwrap();
    sqlx::query(Session).execute(&Db).await.unwrap();
    drop(Store);
    sqlx::raw_sql(Rollback).execute(&Db).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&Db)
            .await
            .unwrap(),
        54
    );
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(Store.Devices("owner").await.unwrap()[0].Id, Id);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT WorkspaceId FROM Sessions WHERE Id='session'")
            .fetch_one(&Db)
            .await
            .unwrap(),
        "work"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT (SELECT count(*) FROM Sandboxes)+(SELECT count(*) FROM SandboxLeases)"
        )
        .fetch_one(&Db)
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn PendingOperationIsUniqueAndAChangedGenerationInvalidatesApproval() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    sqlx::query(Register).execute(&Db).await.unwrap();
    let Intent = "INSERT INTO SandboxOperations(Id,SandboxId,ExpectedGeneration,PrincipalId,Action,ParametersDigest,State) VALUES(?,'vm',?,'admin','Reset',lower(hex(zeroblob(32))),'Pending')";
    sqlx::query(Intent)
        .bind("first")
        .bind(1)
        .execute(&Db)
        .await
        .unwrap();
    assert!(
        sqlx::query(Intent)
            .bind("second")
            .bind(1)
            .execute(&Db)
            .await
            .is_err()
    );
    sqlx::query("UPDATE SandboxOperations SET State='Approved',ApprovalId='confirmed'")
        .execute(&Db)
        .await
        .unwrap();
    sqlx::query("UPDATE Sandboxes SET Generation=2")
        .execute(&Db)
        .await
        .unwrap();
    assert!(
        sqlx::query("UPDATE SandboxOperations SET State='Dispatched'")
            .execute(&Db)
            .await
            .is_err()
    );
    assert!(
        sqlx::query(Intent)
            .bind("third")
            .bind(1)
            .execute(&Db)
            .await
            .is_err()
    );
    assert!(sqlx::raw_sql(Rollback).execute(&Db).await.is_err());
    let Audit: Vec<String> = sqlx::query_scalar("SELECT State FROM SandboxAudit ORDER BY Seq")
        .fetch_all(&Db)
        .await
        .unwrap();
    assert_eq!(Audit, ["Pending", "Approved", "Expired"]);
}

#[tokio::test]
async fn ExclusiveOccupancyBlocksCompetingClaimsAndGenerationChanges() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    sqlx::query(Register).execute(&Db).await.unwrap();
    sqlx::query(Session).execute(&Db).await.unwrap();
    sqlx::query(
        "INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot) VALUES('other','Idle','work','{}')",
    )
    .execute(&Db)
    .await
    .unwrap();
    let Claim = "INSERT INTO SandboxLeases VALUES(?,'vm',?,'guest',?,'device','folder',unixepoch()+600,NULL)";
    assert!(
        sqlx::query(Claim)
            .bind("stale")
            .bind(2)
            .bind("session")
            .execute(&Db)
            .await
            .is_err()
    );
    sqlx::query(Claim)
        .bind("lease")
        .bind(1)
        .bind("session")
        .execute(&Db)
        .await
        .unwrap();
    assert!(
        sqlx::query(Claim)
            .bind("next")
            .bind(1)
            .bind("other")
            .execute(&Db)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE Sandboxes SET Generation=2")
            .execute(&Db)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn UnrelatedMigrationWithSameNumberIsNotAnEmptyLedger() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    sqlx::raw_sql(Rollback).execute(&Db).await.unwrap();
    sqlx::query("PRAGMA user_version=55")
        .execute(&Db)
        .await
        .unwrap();
    let Fault = Store::Open(Dir.path()).await.err().unwrap();
    assert_eq!(Fault.Code, "Storage.Incompatible");
}

#[tokio::test]
async fn AGuestNameNeverSubstitutesForOwnerDeviceOrFolderIdentity() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Join =
        serde_json::from_value(serde_json::json!({"Name":"Sandbox","Platform":"Linux"})).unwrap();
    let Guest = Store.JoinDevice("guest", &Join, None, 90).await.unwrap();
    let Physical = Store.JoinDevice("owner", &Join, None, 90).await.unwrap();
    Store
        .OpenFolder(
            "guest-folder",
            &Guest,
            "/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    Store
        .OpenFolder(
            "owner-folder",
            &Physical,
            "/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    let mut Pin: ArmillaryProtocol::SandboxRegistration =
        serde_json::from_value(serde_json::json!({
            "Id":"vm","Name":"Sandbox","PrincipalId":"owner","DeviceId":Guest,
            "FolderId":"guest-folder","Grants":[{"PrincipalId":"admin","Abilities":["Observe"]}]
        }))
        .unwrap();
    assert!(
        Store
            .ObserveSandboxes(&[&Pin])
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Pin.PrincipalId = "guest".into();
    Pin.FolderId = "owner-folder".into();
    assert!(
        Store
            .ObserveSandboxes(&[&Pin])
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Pin.DeviceId = Physical;
    assert!(
        Store
            .ObserveSandboxes(&[&Pin])
            .await
            .unwrap()
            .Items
            .is_empty()
    );
}

#[tokio::test]
async fn DisabledGuestDoesNotRemainOnlineWhileTheStreamCloses() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Join =
        serde_json::from_value(serde_json::json!({"Name":"Sandbox","Platform":"Linux"})).unwrap();
    let Guest = Store.JoinDevice("guest", &Join, None, 90).await.unwrap();
    Store
        .OpenFolder(
            "guest-folder",
            &Guest,
            "/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    Store.SetOnline(&Guest, true);
    let Pin = serde_json::from_value(serde_json::json!({
        "Id":"vm","Name":"Sandbox","PrincipalId":"guest","DeviceId":Guest,
        "FolderId":"guest-folder","Grants":[{"PrincipalId":"admin","Abilities":["Observe"]}]
    }))
    .unwrap();
    sqlx::query(
        "INSERT INTO Principals(Id,Name,Status,Access) VALUES('guest','Guest','Disabled','{}')",
    )
    .execute(&Db)
    .await
    .unwrap();
    let Result = Store.ObserveSandboxes(&[&Pin]).await.unwrap();
    assert_eq!(
        Result.Items[0].Connection,
        ArmillaryProtocol::SandboxConnection::Inactive
    );
}

#[tokio::test]
async fn APreviousSandboxOnlyDatabaseIsRefusedBeforeMigration() {
    let Dir = tempfile::tempdir().unwrap();
    let Db = Database(Dir.path()).await;
    sqlx::raw_sql("DROP TABLE DevicePairings; PRAGMA user_version=54;")
        .execute(&Db)
        .await
        .unwrap();
    sqlx::query(Register).execute(&Db).await.unwrap();
    let Fault = Store::Open(Dir.path()).await.err().unwrap();
    assert_eq!(Fault.Code, "Storage.Incompatible");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(&Db)
            .await
            .unwrap(),
        54
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT Id FROM Sandboxes")
            .fetch_one(&Db)
            .await
            .unwrap(),
        "vm"
    );
}
