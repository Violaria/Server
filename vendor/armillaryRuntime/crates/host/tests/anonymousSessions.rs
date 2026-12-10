//! Anonymous Sessions: hidden from lists and attention, offered no tool that
//! outlives them, refused crons and branches, and deleted with their artifact
//! files when they close; their gateway calls keep accounting under an
//! anonymous owner. A Host that starts deletes those an earlier run left.
#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Caller, Host, HostConfig};
use armillaryProtocol::*;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A 16×16 PNG.
const PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x10, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x91, 0x68,
    0x36, 0x00, 0x00, 0x00, 0x16, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x90, 0xb3, 0x39, 0x41,
    0x12, 0x62, 0x18, 0xd5, 0x30, 0xaa, 0x61, 0xf8, 0x6a, 0x00, 0x00, 0x83, 0x05, 0x22, 0x10, 0xf6,
    0x3c, 0x33, 0x29, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

/// The tool names of each model request, in order.
type Offered = Arc<Mutex<Vec<Vec<String>>>>;

/// Input `read` asks for Read; after a tool result the model answers.
async fn chat(offered: Offered, Json(body): Json<Value>) -> impl IntoResponse {
    offered.lock().unwrap().push(
        body["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| tool["function"]["name"].as_str().map(str::to_owned))
            .collect(),
    );
    let last = body["messages"].as_array().unwrap().last().unwrap().clone();
    let (delta, finish) = match last["content"].as_str() {
        Some("read") => (
            json!({"tool_calls":[{"index":0,"id":"Read-a","type":"function","function":{"name":"Read","arguments":"{\"path\":\"input.txt\"}"}}]}),
            "tool_calls",
        ),
        _ => (json!({"content":"secret answer"}), "stop"),
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]}),
            json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4}})
        ),
    )
}

async fn open(dir: &std::path::Path, endpoint: &str) -> Arc<Host> {
    let config: HostConfig = serde_json::from_value(json!({
        "dataDir":dir.join("data"),"workspaces":{"work":dir},"readDescription":"Read text",
        "sessionCron":{"descriptions":{"CronCreate":"create","CronList":"list","CronDelete":"delete"}}
    }))
    .unwrap();
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    for (kind, body) in [
        (
            "instances",
            json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":4,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read","CronCreate","CronList","CronDelete"],"requireApproval":["CronCreate","CronDelete"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        // A reopened Host already has them.
        if kind == "recipes" {
            crate::modelRoutes::single(&host.store, "brain", 1).await;
        }
        let _ = host
            .publishConfig(&armillaryHost::Caller::LocalOwner, kind, 0, body)
            .await;
    }
    host
}

async fn create(host: &Host, anonymous: bool) -> SessionView {
    host.createSession(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"recipe":{"id":"agent","revision":1},"workspaceId":"work","anonymous":anonymous}))
            .unwrap(),
    )
    .await
    .unwrap()
}

async fn complete(host: &Arc<Host>, session: &str, input: &str) {
    let run = host
        .startRun(
            &Caller::LocalOwner,
            session,
            input,
            serde_json::from_value(json!({"input":input})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let view = host.run(&Caller::LocalOwner, &run.id).await.unwrap();
            if view.state == RunState::Completed {
                return;
            }
            assert_ne!(view.state, RunState::Failed);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

async fn database(dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn anonymousSessionsLeaveNothingButAccounting() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("input.txt"), "source").unwrap();
    let offered = Offered::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let recorded = offered.clone();
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/chat/completions",
                post(move |body| chat(recorded.clone(), body)),
            ),
        )
        .await
        .unwrap();
    });
    let host = open(dir.path(), &endpoint).await;
    let owner = Caller::LocalOwner;
    let named = create(&host, false).await;
    let anonymous = create(&host, true).await;
    assert_eq!(anonymous.anonymous, Some(true));
    assert_eq!(named.anonymous, None);

    // Lists leave it out; its ID still reaches it.
    let listed: Vec<_> = host
        .sessions(&owner)
        .await
        .unwrap()
        .into_iter()
        .map(|view| view.id)
        .collect();
    assert_eq!(listed, [named.id.clone()]);
    assert!(
        host.filedSessions(&owner, true)
            .await
            .unwrap()
            .iter()
            .all(|view| view.id != anonymous.id)
    );
    host.snapshot(&owner, &anonymous.id).await.unwrap();

    // The model is offered no tool that outlives the Session.
    complete(&host, &anonymous.id, "read").await;
    complete(&host, &named.id, "hello").await;
    let requests = offered.lock().unwrap().clone();
    assert_eq!(requests[0], ["Read"]);
    assert!(requests.last().unwrap().contains(&"CronCreate".to_owned()));
    let cron = host
        .createCron(
            &owner,
            &anonymous.id,
            "k",
            serde_json::from_value(json!({"cron":"0 9 * * *","timezone":"UTC","prompt":"p"}))
                .unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(cron.code, "session.anonymous");
    let branch = host
        .createSessionBranch(
            &owner,
            &anonymous.id,
            "b",
            serde_json::from_value(json!({"throughMessageId":"m"})).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(branch.code, "session.anonymous");

    // The attention view has nothing of it.
    let attention = host.attention(&owner, None).await.unwrap();
    assert!(
        serde_json::to_string(&attention)
            .unwrap()
            .find(&anonymous.id)
            .is_none()
    );

    // An attachment's file goes with the Session; closing deletes the rest.
    let artifact = host
        .importSessionAttachment(&owner, &anonymous.id, PNG.to_vec())
        .await
        .unwrap();
    let file = dir.path().join("data/artifacts").join(&artifact.sha256);
    assert!(file.exists());
    let closed = host
        .lifecycle(&owner, &anonymous.id, "close")
        .await
        .unwrap();
    assert_eq!(closed.state, SessionState::Closed);
    assert_eq!(
        host.snapshot(&owner, &anonymous.id).await.unwrap_err().code,
        "session.notFound"
    );
    assert!(!file.exists());

    // Its gateway calls keep their usage under an anonymous owner, without the result.
    let pool = database(dir.path()).await;
    let owners: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT json_extract(c.body,'$.spec.intent.owner.kind'), json_extract(c.body,'$.spec.intent.purpose'),\
         (SELECT max(json_extract(r.body,'$.payload.result')) FROM gatewayResponses r WHERE r.attemptId=a.id) \
         FROM gatewayCalls c JOIN gatewayAttempts a ON a.callId=c.id \
         WHERE json_extract(a.body,'$.usage') IS NOT NULL ORDER BY c.rowid",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    // Each generation also records its context measurement. Both retain usage,
    // and erasure must discard the payload of every anonymous attempt.
    for purpose in ["generate", "measure"] {
        let kinds: Vec<_> = owners
            .iter()
            .filter(|(_, recorded, _)| recorded == purpose)
            .map(|(kind, _, _)| kind.as_str())
            .collect();
        assert_eq!(kinds, ["anonymous", "anonymous", "run"], "{purpose}");
    }
    assert!(
        owners
            .iter()
            .all(|(kind, _, result)| kind != "anonymous" || result.is_none())
    );
    let left: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM messages WHERE sessionId=?1)+(SELECT count(*) FROM events WHERE sessionId=?1)+(SELECT count(*) FROM runs WHERE sessionId=?1)+(SELECT count(*) FROM artifacts WHERE sessionId=?1)",
    )
    .bind(&anonymous.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(left, 0);
    // No other row names it either: accounting keeps only the anonymous owner.
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table'")
            .fetch_all(&pool)
            .await
            .unwrap();
    for table in tables {
        let columns: Vec<String> =
            sqlx::query_scalar(&format!("SELECT name FROM pragma_table_info('{table}')"))
                .fetch_all(&pool)
                .await
                .unwrap();
        let text = columns
            .iter()
            .map(|column| format!("coalesce(CAST(\"{column}\" AS TEXT),'')"))
            .collect::<Vec<_>>()
            .join("||");
        let naming: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM \"{table}\" WHERE instr({text},?)>0"
        ))
        .bind(&anonymous.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(naming, 0, "{table} still names the anonymous Session");
    }
    pool.close().await;

    // A Host that starts deletes the anonymous Sessions it finds.
    let open_one = create(&host, true).await;
    host.stop().await;
    drop(host);
    let host = open(dir.path(), &endpoint).await;
    assert_eq!(
        host.snapshot(&owner, &open_one.id).await.unwrap_err().code,
        "session.notFound"
    );
    host.snapshot(&owner, &named.id).await.unwrap();
    host.stop().await;
}
