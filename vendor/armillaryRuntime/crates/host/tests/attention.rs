//! The attention view through the Host: a Run's approval and completion
//! appear and clear, grants filter them, seen cursors belong to principals,
//! and a reopened Host serves the same projection.
#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Caller, Host, HostConfig};
use armillaryProtocol::*;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

/// One Read call for the input `tools`, then a final answer.
async fn chat(Json(body): Json<Value>) -> impl IntoResponse {
    let last = body["messages"].as_array().unwrap().last().unwrap().clone();
    let tools = last["content"] == "tools";
    let delta = if tools {
        json!({"tool_calls":[{"index":0,"id":"read-a","type":"function","function":{"name":"Read","arguments":"{\"path\":\"input.txt\"}"}}]})
    } else {
        json!({"content":"done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if tools{"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
async fn open(dir: &std::path::Path, endpoint: &str) -> Arc<Host> {
    let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.join("data"),"workspaces":{"work":dir,"other":dir},"readDescription":"Read text"})).unwrap();
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    if host.configs("recipes").await.unwrap().is_empty() {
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
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":["Read"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::modelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&armillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
    }
    host
}
async fn principal(host: &Host, id: &str, workspaces: Value) -> Caller {
    let access: PrincipalAccess = serde_json::from_value(
        json!({"scopes":["sessions:read","sessions:write","approvals:write"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":workspaces}}),
    )
    .unwrap();
    host.createPrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"id":id,"name":id,"access":access})).unwrap(),
    )
    .await
    .unwrap();
    let issued = host
        .createKey(
            &Caller::LocalOwner,
            id,
            serde_json::from_value(json!({"name":"device","access":access})).unwrap(),
        )
        .await
        .unwrap();
    host.authenticate(&issued.secret).await.unwrap().0
}
/// Waits until the caller's attention list satisfies `ready`.
async fn until(
    host: &Host,
    caller: &Caller,
    ready: impl Fn(&AttentionList) -> bool,
) -> AttentionList {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let list = host.attention(caller, None).await.unwrap();
            if ready(&list) {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn kinds(list: &AttentionList) -> Vec<AttentionKind> {
    list.items.iter().map(|item| item.kind.clone()).collect()
}

#[tokio::test]
async fn aRunsApprovalAndCompletionReachGrantedPrincipalsUntilEachHasSeenThem() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("input.txt"), "source").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route("/v1/chat/completions", post(chat)),
        )
        .await
        .unwrap();
    });
    let host = open(dir.path(), &endpoint).await;
    let member = principal(&host, "member", json!({"kind":"ids","ids":["work"]})).await;
    let outsider = principal(&host, "outsider", json!({"kind":"ids","ids":["other"]})).await;
    let owner = Caller::LocalOwner;
    let session = host
        .createSession(
            &owner,
            serde_json::from_value(
                json!({"recipe":{"id":"agent","revision":1},"workspaceId":"work"}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .id;
    let mut changed = host.subscribeAttention().await.unwrap();
    let run = host
        .startRun(
            &owner,
            &session,
            "first",
            serde_json::from_value(json!({"input":"tools"})).unwrap(),
        )
        .await
        .unwrap();
    let waiting = until(&host, &member, |list| {
        kinds(list) == [AttentionKind::Approval]
    })
    .await;
    tokio::time::timeout(Duration::from_secs(5), changed.changed())
        .await
        .unwrap();
    let approval = waiting.items[0].subject.approvalId.clone().unwrap();
    assert_eq!(
        waiting.items[0].subject.runId.as_deref(),
        Some(run.id.as_str())
    );
    assert_eq!(waiting.items[0].workspaceId.as_deref(), Some("work"));
    assert_eq!(
        host.sessions(&member).await.unwrap()[0].activity,
        SessionActivity::Waiting
    );
    // Grants outside the Session's workspace reach nothing.
    assert!(
        host.attention(&outsider, None)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let outsiderBatch = host.attentionEvents(&outsider, 0).await.unwrap();
    assert!(outsiderBatch.events.is_empty());
    assert_eq!(
        outsiderBatch.through,
        waiting.cursor.parse::<u64>().unwrap()
    );

    host.decideApproval(&owner, &approval, "approve")
        .await
        .unwrap();
    let done = until(&host, &member, |list| {
        kinds(list) == [AttentionKind::Completed]
    })
    .await;
    let completed = done.items[0].clone();
    assert_eq!(completed.id, format!("run:{}", run.id));
    until(&host, &owner, |list| {
        kinds(list) == [AttentionKind::Completed]
    })
    .await;
    assert_eq!(
        host.sessions(&owner).await.unwrap()[0].activity,
        SessionActivity::Idle
    );
    // The member's stream holds the approval's appearance and removal and the completion.
    let batch = host.attentionEvents(&member, 0).await.unwrap();
    let names: Vec<_> = batch
        .events
        .iter()
        .map(|event| event.kind.as_str())
        .collect();
    assert!(names.contains(&"attention.removed") && names.ends_with(&["attention.upserted"]));

    // Seeing the completion as the member leaves it for the owner.
    let seen = host
        .markSessionSeen(
            &member,
            &session,
            &MarkSeenRequest {
                cursor: completed.sessionSequence.clone().unwrap(),
            },
        )
        .await
        .unwrap();
    assert_eq!(Some(seen.cursor), completed.sessionSequence);
    assert!(
        host.attention(&member, None)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(host.attention(&owner, None).await.unwrap().items.len(), 1);
    assert_eq!(
        host.markSessionSeen(&outsider, &session, &MarkSeenRequest { cursor: "1".into() })
            .await
            .unwrap_err()
            .code,
        "session.notFound"
    );

    // A reopened Host serves the same projection, and a rebuild changes nothing.
    let before = host.attention(&owner, None).await.unwrap();
    host.stop().await;
    drop(changed);
    drop(host);
    let host = open(dir.path(), &endpoint).await;
    let reopened = host.attention(&owner, None).await.unwrap();
    assert_eq!(reopened, before);
    host.store.rebuildAttention().await.unwrap();
    assert_eq!(host.attention(&owner, None).await.unwrap(), before);
    host.stop().await;
    server.abort();
}
