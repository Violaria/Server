//! The task memo belongs to a workspace: Sessions of one workspace share it,
//! and a quote copies the person's message as written.
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

async fn Session(Store: &Store, Id: &str, Workspace: &str, Input: &str) -> String {
    let Snapshot: SessionSnapshot = serde_json::from_value(json!({
        "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["TaskMemo"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"m","ContextTokens":32768,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},
        "Prompts":{},"ToolDefinitions":[],"ConfigurationDigest":"Fixture"
    }))
    .unwrap();
    Store
        .CreateSession(
            Id,
            Workspace,
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request: RunRequest = serde_json::from_value(json!({ "Input": Input })).unwrap();
    let (Run, _) = Store.AcceptRun(Id, "seed", &Request).await.unwrap();
    Run.Id
}
fn Input(Value: serde_json::Value) -> TaskMemoInput {
    serde_json::from_value(Value).unwrap()
}

#[tokio::test]
async fn SessionsOfOneWorkspaceShareTheMemoAndQuotesAreVerbatim() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(Root.path()).await.unwrap();
    let Asked = "先做个小功能，任务备忘录，因为上下文一长，模型经常忘了分配了什么任务";
    let Run = Session(&Store, "s", "w", Asked).await;
    Session(&Store, "t", "w", "继续").await;
    Session(&Store, "u", "x", "另一个工作区").await;

    let (Memo, _) = Store
        .UpdateTaskMemo(
            "s",
            &Run,
            "Call",
            &Input(json!({
                "Operation":"Update",
                "Summary":"任务备忘录",
                "Tasks":[{"Id":"1","Title":"写提案","State":"InProgress"}],
                "Quote":["模型经常忘了"]
            })),
        )
        .await
        .unwrap();
    assert_eq!(Memo.Revision, 1);
    assert_eq!(Memo.Quotes[0].Text, Asked);
    assert!(!Memo.Quotes[0].Truncated);

    // Another Session of the workspace reads the same memo; another workspace has none.
    assert_eq!(Store.TaskMemo("t").await.unwrap(), Some(Memo.clone()));
    assert_eq!(Store.TaskMemo("u").await.unwrap(), None);
    let Snapshot = Store.Snapshot("t").await.unwrap();
    assert_eq!(Snapshot["TaskMemo"]["Revision"], 1);

    // A quote that names nothing the person wrote is left out; the rest applies.
    let (Kept, Dropped) = Store
        .UpdateTaskMemo(
            "s",
            &Run,
            "call2",
            &Input(json!({"Operation":"Update","Summary":"改写","Quote":["这句话没人说过"]})),
        )
        .await
        .unwrap();
    assert_eq!(Dropped, vec!["这句话没人说过".to_string()]);
    assert_eq!(Kept.Revision, 2);
    assert_eq!(Kept.Summary.as_deref(), Some("改写"));
    assert_eq!(Store.TaskMemo("s").await.unwrap().unwrap().Revision, 2);
}
