//! The task memo belongs to a workspace: Sessions of one workspace share it,
//! and a quote copies the person's message as written.
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

async fn session(store: &Store, id: &str, workspace: &str, input: &str) -> String {
    let snapshot: SessionSnapshot = serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["TaskMemo"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
        "prompts":{},"toolDefinitions":[],"configurationDigest":"fixture"
    }))
    .unwrap();
    store
        .createSession(
            id,
            workspace,
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request: RunRequest = serde_json::from_value(json!({ "input": input })).unwrap();
    let (run, _) = store.acceptRun(id, "seed", &request).await.unwrap();
    run.id
}
fn input(value: serde_json::Value) -> TaskMemoInput {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn sessionsOfOneWorkspaceShareTheMemoAndQuotesAreVerbatim() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).await.unwrap();
    let asked = "先做个小功能，任务备忘录，因为上下文一长，模型经常忘了分配了什么任务";
    let run = session(&store, "s", "w", asked).await;
    session(&store, "t", "w", "继续").await;
    session(&store, "u", "x", "另一个工作区").await;

    let memo = store
        .updateTaskMemo(
            "s",
            &run,
            "call",
            &input(json!({
                "operation":"update",
                "summary":"任务备忘录",
                "tasks":[{"id":"1","title":"写提案","state":"inProgress"}],
                "quote":["模型经常忘了"]
            })),
        )
        .await
        .unwrap();
    assert_eq!(memo.revision, 1);
    assert_eq!(memo.quotes[0].text, asked);
    assert!(!memo.quotes[0].truncated);

    // Another Session of the workspace reads the same memo; another workspace has none.
    assert_eq!(store.taskMemo("t").await.unwrap(), Some(memo.clone()));
    assert_eq!(store.taskMemo("u").await.unwrap(), None);
    let snapshot = store.snapshot("t").await.unwrap();
    assert_eq!(snapshot["taskMemo"]["revision"], 1);

    // A quote that names nothing the person wrote is refused.
    let refused = store
        .updateTaskMemo(
            "s",
            &run,
            "call2",
            &input(json!({"operation":"update","quote":["这句话没人说过"]})),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "taskMemo.quote");
    assert_eq!(store.taskMemo("s").await.unwrap().unwrap().revision, 1);
}
