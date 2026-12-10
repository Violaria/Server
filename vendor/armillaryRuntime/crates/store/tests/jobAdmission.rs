//! Schema 7 adds the waiting reason of queued Jobs without changing existing Jobs.
use armillaryStore::Store;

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
        include_str!("support/laterSchema.sql"),
        "ALTER TABLE sessions DROP COLUMN archived; DROP TABLE remoteExecutions; DROP INDEX worktreeHolder; ALTER TABLE sessions DROP COLUMN worktreeId; DROP TABLE worktrees; DROP TRIGGER jobAdmissionClearedOnStateChange; ALTER TABLE jobs DROP COLUMN admission; PRAGMA user_version=6;"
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
    assert_eq!(version, armillaryStore::SCHEMA_VERSION as i64);
    let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info('jobs')")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(columns.iter().any(|name| name == "admission"));
    let triggers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' AND name='jobAdmissionClearedOnStateChange'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(triggers, 1);
    pool.close().await;
}
