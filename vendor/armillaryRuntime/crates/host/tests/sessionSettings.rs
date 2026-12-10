//! Session settings: the controls a Session's model offers, revisioned
//! replacement, and their application to the next Run's native request.
#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Caller, Host, HostConfig};
use armillaryProtocol::RunState;
use axum::{Json, Router, extract::State, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

async fn generate(
    State(requests): State<Arc<Mutex<Vec<Value>>>>,
    Json(request): Json<Value>,
) -> String {
    requests.lock().await.push(request);
    let delta = json!({"model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"Done."},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":2}});
    format!("data: {delta}\n\ndata: [DONE]\n\n")
}

async fn complete(host: &Arc<Host>, session: &str, key: &str) -> armillaryProtocol::RunView {
    let run = host
        .startRun(
            &Caller::LocalOwner,
            session,
            key,
            serde_json::from_value(json!({"input":"Answer."})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let view = host.run(&Caller::LocalOwner, &run.id).await.unwrap();
            if view.state == RunState::Completed {
                return view;
            }
            assert!(
                matches!(view.state, RunState::Queued | RunState::Running),
                "{view:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

fn update(value: Value) -> armillaryProtocol::SessionSettingsUpdate {
    serde_json::from_value(value).unwrap()
}

fn system(request: &Value) -> String {
    request["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn settingsOfferStandardControlsAndApplyFromTheNextRun() {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(
        json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()}}),
    )
    .unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/v1/chat/completions", post(generate))
        .with_state(requests.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"v","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"b","revision":1,"instance":{"id":"v","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":256,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
    host.publishConfig(
        &armillaryHost::Caller::LocalOwner,
        "prompts",
        0,
        json!({"id":"system","revision":1,"variants":{"en":"Answer briefly.","zh-CN":"先列出触发条件。"},"variables":[]}),
    )
    .await
    .unwrap();
    crate::modelRoutes::single(&host.store, "b", 1).await;
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"b","revision":1},"prompts":{"system":{"mode":"reference","reference":{"id":"system","revision":1,"language":"en"}}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":30}})).await.unwrap();
    let session = host
        .createSession(
            &Caller::LocalOwner,
            serde_json::from_value(
                json!({"recipe":{"id":"r","revision":1},"workspaceId":"w","controls":{"topP":0.8}}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .id;

    let view = host
        .sessionSettings(&Caller::LocalOwner, &session)
        .await
        .unwrap();
    assert_eq!(view.settings.revision, 0);
    // The creation controls are the settings until the Session changes them.
    assert_eq!(json!(view.settings.controls), json!({"topP":0.8}));
    assert_eq!(
        json!(view.controls["temperature"]),
        json!({"kind":"number","minimum":0.0,"maximum":2.0,"default":null,"native":"temperature"})
    );
    assert_eq!(view.controls["stop"].kind, "list");
    assert_eq!(view.controls["stop"].maxItems, Some(4));
    assert_eq!(view.controls["maxOutputTokens"].maximum, Some(256.0));
    assert_eq!(view.controls["reasoningEffort"].kind, "enum");
    assert!(!view.controls.contains_key("thinkingLevel"));

    let published = host
        .publishSessionSettings(
            &Caller::LocalOwner,
            &session,
            update(json!({"expectedRevision":0,"controls":{"temperature":0.3,"stop":["END"],"maxOutputTokens":100},
                "instructions":"回答用英文。","instructionsMode":"append","idleCompaction":false})),
        )
        .await
        .unwrap();
    assert_eq!(published.settings.revision, 1);
    for (value, code) in [
        (
            json!({"expectedRevision":0,"controls":{},"instructionsMode":"append"}),
            "settings.conflict",
        ),
        (
            json!({"expectedRevision":1,"controls":{"bogus":1},"instructionsMode":"append"}),
            "controls.unknown",
        ),
        (
            json!({"expectedRevision":1,"controls":{"temperature":5},"instructionsMode":"append"}),
            "controls.invalid",
        ),
        (
            json!({"expectedRevision":1,"controls":{"stop":["a","b","c","d","e"]},"instructionsMode":"append"}),
            "controls.invalid",
        ),
    ] {
        let error = host
            .publishSessionSettings(&Caller::LocalOwner, &session, update(value))
            .await
            .unwrap_err();
        assert_eq!(error.code, code);
    }
    let events = host
        .events(&Caller::LocalOwner, &session, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "session.settings")
            .count(),
        1
    );

    let first = complete(&host, &session, "first").await;
    assert_eq!(first.settings.as_ref().unwrap().revision, 1);
    {
        let requests = requests.lock().await;
        let body = requests.last().unwrap();
        assert_eq!(body["temperature"], json!(0.3));
        assert!(body.get("top_p").is_none());
        assert_eq!(body["stop"], json!(["END"]));
        assert_eq!(body["max_tokens"], json!(100));
        assert_eq!(
            system(body),
            "Answer briefly.\n\n## 会话补充说明\n\n回答用英文。"
        );
    }

    host.publishSessionSettings(
        &Caller::LocalOwner,
        &session,
        update(json!({"expectedRevision":1,"controls":{},"instructions":"Only English.","instructionsMode":"replace"})),
    )
    .await
    .unwrap();
    let second = complete(&host, &session, "second").await;
    assert_eq!(second.settings.as_ref().unwrap().revision, 2);
    assert_eq!(
        host.run(&Caller::LocalOwner, &first.id)
            .await
            .unwrap()
            .settings
            .unwrap()
            .revision,
        1
    );
    {
        let requests = requests.lock().await;
        let body = requests.last().unwrap();
        assert!(body.get("temperature").is_none());
        assert!(body.get("stop").is_none());
        assert_eq!(body["max_tokens"], json!(256));
        assert_eq!(system(body), "Only English.");
    }
    host.stop().await;
    server.abort();
}
