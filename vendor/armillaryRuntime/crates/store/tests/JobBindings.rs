//! Migration changes no existing Job and creates bounded per-Job records.
use ArmillaryStore::Store;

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
    sqlx::raw_sql(concat!(include_str!("Support/laterSchema.sql"), "ALTER TABLE Sessions DROP COLUMN Archived; DROP TABLE RemoteExecutions; DROP INDEX WorktreeHolder; ALTER TABLE Sessions DROP COLUMN WorktreeId; DROP TABLE Worktrees; DROP TRIGGER JobAdmissionClearedOnStateChange; ALTER TABLE Jobs DROP COLUMN Admission; DROP TABLE JobInteractions; DROP TABLE JobBindings; PRAGMA user_version=5;"))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let store = Store::open(root.path()).await.unwrap();
    assert!(store.boundJobs().await.unwrap().is_empty());
    store.close().await;
}
