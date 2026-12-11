use super::*;

#[test]
fn SearchLeavesOutIgnoredPaths() {
    let Temp = tempfile::tempdir().unwrap();
    let Root = Temp.path();
    for (Path, Text) in [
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
        let Path = Root.join(Path);
        std::fs::create_dir_all(Path.parent().unwrap()).unwrap();
        std::fs::write(Path, Text).unwrap();
    }
    let Project = Project::Open(Root).unwrap();
    let Found = Project.Search("Grep", "needle").unwrap();
    let mut Paths: Vec<_> = Found["Matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Hit| Hit["Path"].as_str().unwrap().replace('\\', "/"))
        .collect();
    Paths.sort();
    assert_eq!(
        Paths,
        ["src/inner/private.txt", "src/kept.log", "src/main.txt"]
    );
    assert_eq!(Found["Truncated"], false);
}

#[tokio::test]
async fn InterruptedCommandStopsTheProcessesItStarted() {
    let Temp = tempfile::tempdir().unwrap();
    let mut Project = Project::Open(Temp.path()).unwrap();
    let Run = Project.Apply(
        Temp.path(),
        Action::Command("(sleep 2; touch survived) & touch started; wait".into()),
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), Run)
            .await
            .is_err()
    );
    assert!(Temp.path().join("started").exists());
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(!Temp.path().join("survived").exists());
}

#[test]
fn TasksArePersistedPerProject() {
    let State = tempfile::tempdir().unwrap();
    let Tasks = |Root: &str| Tasks::Tasks::Of(State.path(), Path::new(Root));
    let One = Tasks("/one");
    let First = One.Create("Write", "").unwrap().Id;
    let Second = One.Create("Check", "").unwrap().Id;
    One.Update(Second, &json!({"BlockedBy":[First],"Status":"InProgress"}))
        .unwrap();
    assert_eq!(Tasks("/one").Get(Second).unwrap().BlockedBy, [First]);
    assert!(Tasks("/two").List().unwrap().is_empty());
    assert!(One.Update(Second, &json!({"BlockedBy":[99]})).is_err());
    One.Update(First, &json!({"Status":"Deleted"})).unwrap();
    assert!(One.Get(Second).unwrap().BlockedBy.is_empty());
    let Write = |Status: &str| {
        One.Call(
            "TodoWrite",
            &json!({"Todos":[{"Content":"a","Status":Status}]}),
        )
        .unwrap()
    };
    assert_eq!(Write("Pending")["Tasks"][0]["Id"], 3);
    Write("Completed");
    assert!(One.List().unwrap().is_empty());
}
