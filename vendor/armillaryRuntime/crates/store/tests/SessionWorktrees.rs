//! Worktrees and the Sessions that hold them.
use ArmillaryProtocol::WorktreeState;
use ArmillaryStore::{NewWorktree, Store};

#[tokio::test]
async fn OneOpenSessionHoldsEachWorktree() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(Root.path()).await.unwrap();
    let New = |Id: &str, Name: &str| NewWorktree {
        Id: Id.into(),
        WorkspaceId: "work".into(),
        Name: Name.into(),
        Path: format!("/w/{Name}"),
        Branch: format!("armillary/{Name}"),
        BaseCommit: "0".repeat(40),
        GitDir: "/repo/.git".into(),
        GitDevice: 1,
        GitInode: 2,
    };
    let Record = Store.BeginWorktree(&New("a", "one"), 2).await.unwrap();
    assert_eq!(Record.State, WorktreeState::Creating);
    assert_eq!(Record.Identity, None);
    // A live name is taken once; the limit counts live worktrees.
    assert_eq!(
        Store
            .BeginWorktree(&New("b", "one"), 2)
            .await
            .unwrap_err()
            .Code,
        "Worktree.Busy"
    );
    Store.BeginWorktree(&New("c", "two"), 2).await.unwrap();
    assert_eq!(
        Store
            .BeginWorktree(&New("d", "three"), 2)
            .await
            .unwrap_err()
            .Code,
        "Worktree.Limit"
    );
    // Removal needs a ready worktree.
    assert_eq!(
        Store.BeginWorktreeRemoval("a").await.unwrap_err().Code,
        "Worktree.State"
    );
    Store
        .RecordWorktreeDirectory("a", "/repo/.git/worktrees/one", (3, 4))
        .await
        .unwrap();
    let Record = Store.Worktree("a").await.unwrap();
    assert_eq!(Record.Identity, Some((3, 4)));
    assert_eq!(Record.AdminDir.as_deref(), Some("/repo/.git/worktrees/one"));
    Store
        .SetWorktreeState(
            "c",
            &[WorktreeState::Creating],
            WorktreeState::Failed,
            Some("why"),
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .SetWorktreeState("c", &[WorktreeState::Creating], WorktreeState::Ready, None)
            .await
            .unwrap_err()
            .Code,
        "Worktree.State"
    );
    // A failed name is free again.
    Store.BeginWorktree(&New("e", "two"), 2).await.unwrap();
    let Listed = Store.Worktrees("work", 10).await.unwrap();
    assert_eq!(Listed.len(), 3);
    assert_eq!(
        Store.LiveWorktree("work", "two").await.unwrap().unwrap().Id,
        "e"
    );
    assert_eq!(
        Store.Worktree("zzz").await.unwrap_err().Code,
        "Worktree.NotFound"
    );
    Store.Close().await;
}
