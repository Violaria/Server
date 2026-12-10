//! Migration changes no existing Job and creates bounded per-Job records.
use armillaryStore::Store;

#[tokio::test]
async fn schemaFiveDatabaseUpgradesWithoutInventingBindings() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).await.unwrap();
    store.close().await;
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        root.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::raw_sql(concat!(include_str!("support/laterSchema.sql"), "ALTER TABLE sessions DROP COLUMN archived; DROP TABLE remoteExecutions; DROP INDEX worktreeHolder; ALTER TABLE sessions DROP COLUMN worktreeId; DROP TABLE worktrees; DROP TRIGGER jobAdmissionClearedOnStateChange; ALTER TABLE jobs DROP COLUMN admission; DROP TABLE jobInteractions; DROP TABLE jobBindings; PRAGMA user_version=5;"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let store = Store::open(root.path()).await.unwrap();
    assert!(store.boundJobs().await.unwrap().is_empty());
    store.close().await;
}
