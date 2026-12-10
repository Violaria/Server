use super::*;

#[test]
fn searchLeavesOutIgnoredPaths() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    for (path, text) in [
        (".gitignore", "target/\n*.log\n"),
        ("src/.gitignore", "/private.txt\n!kept.log\n"),
        ("src/main.txt", "needle"),
        ("src/private.txt", "needle"),
        ("src/kept.log", "needle"),
        ("src/inner/private.txt", "needle"),
        ("other.log", "needle"),
        ("target/out.txt", "needle"),
        (".git/config", "needle"),
    ] {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let project = Project::open(root).unwrap();
    let found = project.search("Grep", "needle").unwrap();
    let mut paths: Vec<_> = found["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["path"].as_str().unwrap().replace('\\', "/"))
        .collect();
    paths.sort();
    assert_eq!(
        paths,
        ["src/inner/private.txt", "src/kept.log", "src/main.txt"]
    );
    assert_eq!(found["truncated"], false);
}

#[tokio::test]
async fn interruptedCommandStopsTheProcessesItStarted() {
    let temp = tempfile::tempdir().unwrap();
    let mut project = Project::open(temp.path()).unwrap();
    let run = project.apply(
        temp.path(),
        Action::Command("(sleep 2; touch survived) & touch started; wait".into()),
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), run)
            .await
            .is_err()
    );
    assert!(temp.path().join("started").exists());
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(!temp.path().join("survived").exists());
}

#[test]
fn tasksArePersistedPerProject() {
    let state = tempfile::tempdir().unwrap();
    let tasks = |root: &str| Tasks::Tasks::of(state.path(), Path::new(root));
    let one = tasks("/one");
    let first = one.create("Write", "").unwrap().id;
    let second = one.create("Check", "").unwrap().id;
    one.update(second, &json!({"blockedBy":[first],"status":"inProgress"}))
        .unwrap();
    assert_eq!(tasks("/one").get(second).unwrap().blockedBy, [first]);
    assert!(tasks("/two").list().unwrap().is_empty());
    assert!(one.update(second, &json!({"blockedBy":[99]})).is_err());
    one.update(first, &json!({"status":"deleted"})).unwrap();
    assert!(one.get(second).unwrap().blockedBy.is_empty());
    let write = |status: &str| {
        one.call(
            "TodoWrite",
            &json!({"todos":[{"content":"a","status":status}]}),
        )
        .unwrap()
    };
    assert_eq!(write("pending")["tasks"][0]["id"], 3);
    write("completed");
    assert!(one.list().unwrap().is_empty());
}
