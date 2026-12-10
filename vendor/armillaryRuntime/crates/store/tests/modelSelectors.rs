use armillaryCore::modelResults::selectors;
use armillaryProtocol::*;
use armillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;
#[tokio::test]
async fn selectorModelInstanceAndRenderedPromptSurviveNewRevisionsAndReopen() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let instance = json!({"id":"local","revision":1,"driver":"fixture","endpoint":"http://127.0.0.1:1","resourceGroup":"gpu","maxConcurrency":1,"parameters":{}});
    let model = json!({"id":"selector","revision":1,"instance":{"id":"local","revision":1},"providerModel":"judge","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}});
    let mut source = model.clone();
    source["id"] = json!("brain");
    source["recipe"] = json!({"version":"1","profile":"candidates","candidateSelection":{"kind":"model","binding":{"id":"selector","revision":1},"prompt":{"id":"judge","revision":1,"language":"en"}}});
    let prompt = json!({"id":"judge","revision":1,"variants":{"en":"Evaluate candidates in {{workspaceId}}.","zh-CN":"依据证据选择。"},"variables":["workspaceId"]});
    for (kind, value) in [
        ("instances", instance),
        ("bindings", model.clone()),
        ("prompts", prompt.clone()),
        ("bindings", source),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelBinding":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":30}}),
        ),
    ] {
        store.publishConfig(kind, 0, value).await.unwrap();
    }
    let values = BTreeMap::from([("workspaceId".into(), "local-workspace".into())]);
    let mut snapshot = store
        .resolve(
            &VersionRef {
                id: "agent".into(),
                revision: 1,
            },
            &values,
        )
        .await
        .unwrap();
    assert!(
        selectors::validate(&snapshot).is_err(),
        "unfrozen selectors are rejected"
    );
    store
        .pinModelSelectors(&mut snapshot, &values)
        .await
        .unwrap();
    let saved = snapshot.modelSelectors.clone();
    assert_eq!(
        saved.as_ref().unwrap()["brain@1"].prompt.content,
        "Evaluate candidates in local-workspace."
    );
    store
        .createSession(
            "session",
            "local-workspace",
            &snapshot,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let mut newer = model;
    newer["revision"] = json!(2);
    newer["parameters"] = json!({"temperature":0.9});
    store.publishConfig("bindings", 1, newer).await.unwrap();
    let mut newer = prompt;
    newer["revision"] = json!(2);
    newer["variants"]["en"] = json!("different criteria");
    store.publishConfig("prompts", 1, newer).await.unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    let restored = store.sessionSnapshot("session").await.unwrap();
    assert_eq!(restored.modelSelectors, saved);
    selectors::validate(&restored).unwrap();
    store
        .pinModelSelectors(&mut snapshot, &values)
        .await
        .unwrap();
    assert_eq!(
        snapshot.modelSelectors, saved,
        "exact revisions never become newest revisions"
    );
    let selector = snapshot
        .modelSelectors
        .as_mut()
        .unwrap()
        .get_mut("brain@1")
        .unwrap();
    selector
        .model
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .candidateSelection = Some(serde_json::from_value(json!({"kind":"manual"})).unwrap());
    assert!(selectors::validate(&snapshot).is_err());
    store.close().await;
}
