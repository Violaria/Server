use super::*;
use std::fs;
use tokio::time::{Duration, timeout};

#[test]
fn peersAreScopedAndReleased() {
    let state = tempfile::tempdir().unwrap();
    let join = |scope| peers::Peers::join(state.path(), scope, state.path()).unwrap();
    let first = join("host-one");
    let second = join("host-one");
    let _other = join("host-two");
    assert_eq!(first.list().unwrap()["peers"].as_array().unwrap().len(), 1);
    drop(second);
    assert_eq!(first.list().unwrap()["peers"], json!([]));
}

#[tokio::test]
async fn watchReportsFileCreationAndStops() {
    let root = tempfile::tempdir().unwrap();
    let mut project = Project::open(root.path()).unwrap();
    let watch = project
        .apply(
            root.path(),
            Action::Watch(watch::Source::File("sample".into()), 30),
        )
        .await
        .unwrap();
    fs::write(root.path().join("sample"), b"hello").unwrap();
    let event = timeout(Duration::from_secs(5), project.watches.event())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event["watch"], watch["watch"]);
    assert_eq!(event["changed"]["size"], 5);
    project
        .watches
        .stop(watch["watch"].as_str().unwrap())
        .unwrap();
    assert_eq!(project.watches.list(), json!([]));
    assert!(watch::Source::pullRequest("../repo", 2).is_err());
}

#[tokio::test]
async fn deliveryUsesApprovedBytesAndPreventsReplay() {
    let state = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut project = Project::open(root.path()).unwrap();
    let source = root.path().join("a.bin");
    fs::write(&source, [255, 0]).unwrap();
    let call = ToolCall {
        id: "delivery".into(),
        name: "SendUserFile".into(),
        arguments: json!({"path":"a.bin"}),
    };
    let action = project.prepare(&call).unwrap();
    fs::write(&source, [1]).unwrap();
    let delivered = project
        .resolve(
            state.path(),
            "host",
            "call1",
            &call,
            action,
            Decision::Operator,
        )
        .await
        .unwrap();
    assert_eq!(
        fs::read(delivered["file"].as_str().unwrap()).unwrap(),
        [255, 0]
    );
    let action = project.prepare(&call).unwrap();
    assert!(
        project
            .resolve(
                state.path(),
                "host",
                "call1",
                &call,
                action,
                Decision::Operator
            )
            .await
            .is_err()
    );
    let action = project.prepare(&call).unwrap();
    assert!(
        project
            .resolve(
                state.path(),
                "host",
                "call2",
                &call,
                action,
                Decision::Denied
            )
            .await
            .is_err()
    );
    assert_eq!(
        fs::read_dir(state.path().join("receivedFiles"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn trimmedHistoryReplaysOnlyRequestedWholeTurns() {
    let message = |role, text| {
        serde_json::from_value(json!({"role":role,"blocks":[{"kind":"text","text":text}]})).unwrap()
    };
    let mut history = dialogue::Dialogue::default();
    for text in ["first", "second"] {
        history.start(message("user", text));
        history.record(message("assistant", "reply"));
        history.advance(text.into(), None);
        history.finish().unwrap();
    }
    assert_eq!(history.keep(1).unwrap()["omittedTurns"], 1);
    let replay = history.start(message("user", "third"));
    assert!(history.after().is_none());
    assert_eq!(replay.len(), 3);
    assert_eq!(replay[0].blocks[0].text.as_deref(), Some("second"));
}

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

#[cfg(unix)]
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
fn abandonedTurnReplaysCompletedTurns() {
    let message = |text: &str| -> armillaryProtocol::ModelCallMessage {
        serde_json::from_value(json!({"role":"user","blocks":[{"kind":"text","text":text}]}))
            .unwrap()
    };
    let mut dialogue = dialogue::Dialogue::default();
    dialogue.start(message("one"));
    dialogue.advance("call-1".into(), None);
    dialogue.finish().unwrap();
    assert_eq!(dialogue.start(message("two")).len(), 1);
    dialogue.advance("call-2".into(), None);
    dialogue.abandon();
    assert!(dialogue.after().is_none());
    assert_eq!(
        dialogue.start(message("three")),
        vec![message("one"), message("three")]
    );
}

#[test]
fn tasksArePersistedPerProject() {
    let state = tempfile::tempdir().unwrap();
    let tasks = |root: &str| tasks::Tasks::of(state.path(), Path::new(root));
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

#[tokio::test]
async fn rewindRestoresFilesTheConversationChanged() {
    let temp = tempfile::tempdir().unwrap();
    let old = temp.path().join("old.txt");
    let new = temp.path().join("new.txt");
    fs::write(&old, "one").unwrap();
    let mut project = Project::open(temp.path()).unwrap();
    project.readFile("old.txt").unwrap();
    for (path, content) in [
        ("old.txt", "two"),
        ("new.txt", "made"),
        ("old.txt", "three"),
    ] {
        project.beginTurn();
        let change = project
            .prepareChange("Write", &json!({"path":path,"content":content}))
            .unwrap();
        project.writeChange(change).unwrap();
    }
    fs::write(&old, "other").unwrap();
    assert!(project.rewind(1).is_err());
    assert!(new.exists());
    fs::write(&old, "three").unwrap();
    project.rewind(2).unwrap();
    assert_eq!(fs::read_to_string(&old).unwrap(), "two");
    assert!(!new.exists());
    project.rewind(1).unwrap();
    assert_eq!(fs::read_to_string(&old).unwrap(), "one");
}

#[test]
fn addedDirectoriesAreReachedByName() {
    let temp = tempfile::tempdir().unwrap();
    for name in ["app", "lib"] {
        fs::create_dir(temp.path().join(name)).unwrap();
    }
    fs::write(temp.path().join("lib/a.txt"), "needle").unwrap();
    let mut project = Project::open(&temp.path().join("app")).unwrap();
    assert!(project.readFile("@lib/a.txt").is_err());
    let added = project.addDirectory(Path::new("../lib")).unwrap();
    assert_eq!(added["name"], "@lib");
    assert!(project.addDirectory(Path::new("../lib")).is_err());
    assert_eq!(project.readFile("@lib/a.txt").unwrap()["content"], "needle");
    let found = project.search("Grep", "needle").unwrap();
    assert_eq!(found["matches"].as_array().unwrap().len(), 1);
    let change = project
        .prepareChange("Write", &json!({"path":"@lib/b/c.txt","content":"new"}))
        .unwrap();
    project.writeChange(change).unwrap();
    assert!(temp.path().join("lib/b/c.txt").exists());
    assert!(project.readFile("@lib/../app/x").is_err());
}

#[test]
fn planModeRefusesChanges() {
    let temp = tempfile::tempdir().unwrap();
    let mut project = Project::open(temp.path()).unwrap();
    let call = armillaryProtocol::ToolCall {
        id: "one".into(),
        name: "Write".into(),
        arguments: json!({"path":"a.txt","content":"new"}),
    };
    project.planning = true;
    assert!(project.prepare(&call).is_err());
    project.planning = false;
    assert!(project.prepare(&call).is_ok());
}
