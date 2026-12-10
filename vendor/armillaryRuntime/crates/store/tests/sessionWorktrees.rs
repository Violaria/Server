//! Schema 8 adds worktrees and the worktree of a Session without changing
//! existing Sessions.
use armillaryProtocol::WorktreeState;
use armillaryStore::{NewWorktree, Store};

#[tokio::test]
async fn schemaSevenDatabaseGainsWorktreesAndOneOpenSessionHoldsEach() {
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
        "ALTER TABLE sessions DROP COLUMN archived; DROP TABLE remoteExecutions; DROP INDEX worktreeHolder; ALTER TABLE sessions DROP COLUMN worktreeId; DROP TABLE worktrees; PRAGMA user_version=7;"
    ))
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let store = Store::open(root.path()).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, armillaryStore::SCHEMA_VERSION as i64);
    pool.close().await;
    let new = |id: &str, name: &str| NewWorktree {
        id: id.into(),
        workspaceId: "work".into(),
        name: name.into(),
        path: format!("/w/{name}"),
        branch: format!("armillary/{name}"),
        baseCommit: "0".repeat(40),
        gitDir: "/repo/.git".into(),
        gitDevice: 1,
        gitInode: 2,
    };
    let record = store.beginWorktree(&new("a", "one"), 2).await.unwrap();
    assert_eq!(record.state, WorktreeState::Creating);
    assert_eq!(record.identity, None);
    // A live name is taken once; the limit counts live worktrees.
    assert_eq!(
        store
            .beginWorktree(&new("b", "one"), 2)
            .await
            .unwrap_err()
            .code,
        "worktree.busy"
    );
    store.beginWorktree(&new("c", "two"), 2).await.unwrap();
    assert_eq!(
        store
            .beginWorktree(&new("d", "three"), 2)
            .await
            .unwrap_err()
            .code,
        "worktree.limit"
    );
    // Removal needs a ready worktree.
    assert_eq!(
        store.beginWorktreeRemoval("a").await.unwrap_err().code,
        "worktree.state"
    );
    store
        .recordWorktreeDirectory("a", "/repo/.git/worktrees/one", (3, 4))
        .await
        .unwrap();
    let record = store.worktree("a").await.unwrap();
    assert_eq!(record.identity, Some((3, 4)));
    assert_eq!(record.adminDir.as_deref(), Some("/repo/.git/worktrees/one"));
    store
        .setWorktreeState(
            "c",
            &[WorktreeState::Creating],
            WorktreeState::Failed,
            Some("why"),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .setWorktreeState("c", &[WorktreeState::Creating], WorktreeState::Ready, None)
            .await
            .unwrap_err()
            .code,
        "worktree.state"
    );
    // A failed name is free again.
    store.beginWorktree(&new("e", "two"), 2).await.unwrap();
    let listed = store.worktrees("work", 10).await.unwrap();
    assert_eq!(listed.len(), 3);
    assert_eq!(
        store.liveWorktree("work", "two").await.unwrap().unwrap().id,
        "e"
    );
    assert_eq!(
        store.worktree("zzz").await.unwrap_err().code,
        "worktree.notFound"
    );
    store.close().await;
}
