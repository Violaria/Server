//! Schema 7 adds the waiting reason of queued Jobs without changing existing Jobs.
use ArmillaryStore::Store;

#[tokio::test]
async fn schemaSixDatabaseGainsAnEmptyWaitingReason() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).await.unwrap();
    store.close().await;
    let url = format!(
        "sqlite:{}",
        root.path().join("armillarium.sqlite3").display()
    );
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql(concat!(
        include_str!("Support/laterSchema.sql"),
        "ALTER TABLE Sessions DROP COLUMN Archived; DROP TABLE RemoteExecutions; DROP INDEX WorktreeHolder; ALTER TABLE Sessions DROP COLUMN WorktreeId; DROP TABLE Worktrees; DROP TRIGGER JobAdmissionClearedOnStateChange; ALTER TABLE Jobs DROP COLUMN Admission; PRAGMA user_version=6;"
    ))
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let store = Store::open(root.path()).await.unwrap();
    store.close().await;
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, ArmillaryStore::SCHEMA_VERSION as i64);
    let columns: Vec<String> = sqlx::query_scalar("SELECT Name FROM pragma_table_info('Jobs')")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(columns.iter().any(|name| name == "Admission"));
    let triggers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' AND Name='JobAdmissionClearedOnStateChange'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(triggers, 1);
    pool.close().await;
}
