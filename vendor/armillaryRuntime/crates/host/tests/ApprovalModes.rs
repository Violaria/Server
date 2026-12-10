//! Approval modes: under `approveAll` the Host approves a Session's requests
//! when they are raised and records the mode as decider; switching approves
//! the waiting request; the Recipe's permissions still refuse other tools;
//! other Sessions keep asking; the mode needs `approvals:auto`.
#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryHost::{Caller, Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

/// Input `read` asks for Read, input `write` for Write (outside the Recipe);
/// after a tool result the model answers.
async fn chat(Json(body): Json<Value>) -> impl IntoResponse {
    let last = body["messages"].as_array().unwrap().last().unwrap().clone();
    let call = |name: &str, arguments: Value| json!({"tool_calls":[{"index":0,"id":format!("{name}-a"),"type":"function","function":{"name":name,"arguments":arguments.to_string()}}]});
    let (delta, finish) = match last["content"].as_str() {
        Some("read") => (call("Read", json!({"path":"input.txt"})), "tool_calls"),
        Some("write") => (
            call("Write", json!({"path":"out.txt","content":"x"})),
            "tool_calls",
        ),
        _ => (json!({"content":"done"}), "stop"),
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}

async fn open(dir: &std::path::Path, endpoint: &str) -> Arc<Host> {
    let config: HostConfig = serde_json::from_value(
        json!({"dataDir":dir.join("data"),"workspaces":{"work":dir},"readDescription":"Read text"}),
    )
    .unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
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
            json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":["Read"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(&host.store, "brain", 1).await;
        }
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
            .await
            .unwrap();
    }
    host
}

async fn member(host: &Host) -> Caller {
    let access: PrincipalAccess = serde_json::from_value(
        json!({"scopes":["sessions:read","sessions:write","approvals:write"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}}),
    )
    .unwrap();
    host.createPrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"id":"member","name":"member","access":access})).unwrap(),
    )
    .await
    .unwrap();
    let issued = host
        .createKey(
            &Caller::LocalOwner,
            "member",
            serde_json::from_value(json!({"name":"device","access":access})).unwrap(),
        )
        .await
        .unwrap();
    host.authenticate(&issued.secret).await.unwrap().0
}

async fn session(
    host: &Host,
    caller: &Caller,
    mode: Option<&str>,
) -> Result<SessionView, ArmillaryHost::Fault> {
    let mut request = json!({"recipe":{"id":"agent","revision":1},"workspaceId":"work"});
    if let Some(mode) = mode {
        request["approvalMode"] = json!(mode);
    }
    host.createSession(caller, serde_json::from_value(request).unwrap())
        .await
}

/// Waits for the Run to reach `state`.
async fn until(host: &Host, run: &str, state: RunState) -> RunView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let view = host.run(&Caller::LocalOwner, run).await.unwrap();
            if view.state == state {
                return view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

async fn events(host: &Host, session: &str, kind: &str) -> Vec<Value> {
    host.events(&Caller::LocalOwner, session, 0, 1000)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.r#type == kind)
        .map(|event| event.payload)
        .collect()
}

#[tokio::test]
async fn approveAllDecidesRequestsWithinTheSessionsPermissions() {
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
    let owner = Caller::LocalOwner;

    // A key with approvals:write but not approvals:auto cannot set the mode.
    let member = member(&host).await;
    assert_eq!(
        session(&host, &member, Some("approveAll"))
            .await
            .unwrap_err()
            .code,
        "auth.scopeMissing"
    );
    let theirs = session(&host, &member, None).await.unwrap();
    assert_eq!(
        theirs.approvalMode.as_ref().unwrap().mode,
        ApprovalMode::Ask
    );
    let refused = host
        .setApprovalMode(
            &member,
            &theirs.id,
            serde_json::from_value(json!({"mode":"approveAll"})).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "auth.scopeMissing");
    assert_eq!(
        host.approvalMode(&member, &theirs.id).await.unwrap().mode,
        ApprovalMode::Ask
    );

    // A Session created in approveAll runs Read without waiting.
    let unattended = session(&host, &owner, Some("approveAll")).await.unwrap();
    let mode = unattended.approvalMode.clone().unwrap();
    assert_eq!(mode.mode, ApprovalMode::ApproveAll);
    assert_eq!(mode.setBy.as_deref(), Some("localOwner"));
    let run = host
        .startRun(
            &owner,
            &unattended.id,
            "read",
            serde_json::from_value(json!({"input":"read"})).unwrap(),
        )
        .await
        .unwrap();
    until(&host, &run.id, RunState::Completed).await;
    let requested = events(&host, &unattended.id, "approval.requested").await;
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0]["status"], "approved");
    assert_eq!(requested[0]["decider"]["kind"], "approvalMode");
    assert_eq!(requested[0]["decider"]["setBy"], "localOwner");
    let snapshot = host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &unattended.id)
        .await
        .unwrap();
    assert_eq!(snapshot["approvals"][0]["decider"]["kind"], "approvalMode");
    assert!(
        events(&host, &unattended.id, "run.state")
            .await
            .iter()
            .all(|state| state["state"] != "awaitingPermission")
    );

    // Write is outside the Recipe and stays refused.
    let run = host
        .startRun(
            &owner,
            &unattended.id,
            "write",
            serde_json::from_value(json!({"input":"write"})).unwrap(),
        )
        .await
        .unwrap();
    until(&host, &run.id, RunState::Completed).await;
    let results = events(&host, &unattended.id, "tool.result").await;
    let write = results
        .iter()
        .find(|result| result["name"] == "Write")
        .unwrap();
    assert_eq!(write["isError"], true);
    assert!(!dir.path().join("out.txt").exists());

    // Another Session keeps asking; switching it approves the waiting request.
    let asking = session(&host, &owner, None).await.unwrap();
    let run = host
        .startRun(
            &owner,
            &asking.id,
            "read",
            serde_json::from_value(json!({"input":"read"})).unwrap(),
        )
        .await
        .unwrap();
    until(&host, &run.id, RunState::AwaitingPermission).await;
    let switched = host
        .setApprovalMode(
            &owner,
            &asking.id,
            serde_json::from_value(json!({"mode":"approveAll"})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(switched.mode, ApprovalMode::ApproveAll);
    until(&host, &run.id, RunState::Completed).await;
    let decided = events(&host, &asking.id, "approval.decided").await;
    assert_eq!(decided.len(), 1);
    assert_eq!(decided[0]["decider"]["setBy"], "localOwner");
    assert_eq!(
        events(&host, &asking.id, "session.approvalMode")
            .await
            .len(),
        1
    );

    // Back to ask: the next request waits again.
    host.setApprovalMode(
        &owner,
        &asking.id,
        serde_json::from_value(json!({"mode":"ask"})).unwrap(),
    )
    .await
    .unwrap();
    let run = host
        .startRun(
            &owner,
            &asking.id,
            "again",
            serde_json::from_value(json!({"input":"read"})).unwrap(),
        )
        .await
        .unwrap();
    until(&host, &run.id, RunState::AwaitingPermission).await;
    host.stop().await;
    server.abort();
}

async fn read(host: &Arc<Host>, session: &str, key: &str) -> RunView {
    host.startRun(
        &Caller::LocalOwner,
        session,
        key,
        serde_json::from_value(json!({"input":"read"})).unwrap(),
    )
    .await
    .unwrap()
}
async fn decide(
    host: &Host,
    caller: &Caller,
    session: &str,
    remember: &str,
) -> Result<ApprovalView, ArmillaryHost::Fault> {
    let requests = events(host, session, "approval.requested").await;
    let id = requests.last().unwrap()["id"].as_str().unwrap().to_owned();
    let request = ApprovalDecision {
        decision: "approve".into(),
        previewDigest: None,
        remember: Some(remember.into()),
        answers: None,
    };
    host.decide(caller, &id, &request).await
}

#[tokio::test]
async fn rulesDecideTheRequestsTheyCover() {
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
    let owner = Caller::LocalOwner;
    let member = member(&host).await;

    // A request carries the rule that would cover it; keeping it needs approvals:auto.
    let first = session(&host, &member, None).await.unwrap();
    let run = read(&host, &first.id, "a").await;
    until(&host, &run.id, RunState::AwaitingPermission).await;
    let requested = events(&host, &first.id, "approval.requested").await;
    assert_eq!(requested[0]["suggestedRules"], json!([{"tool":"Read"}]));
    let refused = decide(&host, &member, &first.id, "session").await;
    assert_eq!(refused.unwrap_err().code, "auth.scopeMissing");
    assert!(host.permissionRules(&owner).await.unwrap().items.is_empty());
    let decided = decide(&host, &owner, &first.id, "session").await.unwrap();
    assert!(decided.suggestedRules.is_none());
    until(&host, &run.id, RunState::Completed).await;

    // The Session's later requests are approved by the rule; another Session asks.
    let run = read(&host, &first.id, "b").await;
    until(&host, &run.id, RunState::Completed).await;
    let requested = events(&host, &first.id, "approval.requested").await;
    assert_eq!(requested[1]["status"], "approved");
    assert_eq!(requested[1]["decider"]["kind"], "permissionRule");
    assert_eq!(requested[1]["decider"]["rule"], json!({"tool":"Read"}));
    let second = session(&host, &owner, None).await.unwrap();
    let run = read(&host, &second.id, "a").await;
    until(&host, &run.id, RunState::AwaitingPermission).await;

    // A rule for the Workspace approves its Sessions, until it is removed.
    decide(&host, &owner, &second.id, "workspace")
        .await
        .unwrap();
    until(&host, &run.id, RunState::Completed).await;
    let third = session(&host, &owner, None).await.unwrap();
    let run = read(&host, &third.id, "a").await;
    until(&host, &run.id, RunState::Completed).await;
    let rules = host.permissionRules(&owner).await.unwrap().items;
    assert_eq!(rules.len(), 2);
    assert_eq!(rules[0].sessionId.as_deref(), Some(first.id.as_str()));
    assert!(rules[1].sessionId.is_none());
    for rule in rules {
        host.removePermissionRule(&owner, &rule.id).await.unwrap();
    }
    let run = read(&host, &third.id, "b").await;
    until(&host, &run.id, RunState::AwaitingPermission).await;

    // A rule names a Workspace of the Host and at most one limit.
    let add = |rule: Value, workspace: &str| {
        serde_json::from_value::<PermissionRuleCreate>(json!({"rule":rule,"workspaceId":workspace}))
            .unwrap()
    };
    for (request, code) in [
        (add(json!({"tool":"Read"}), "other"), "workspace.notFound"),
        (
            add(json!({"tool":"Read","readOnly":true}), "work"),
            "permissionRule.invalid",
        ),
    ] {
        let refused = host.addPermissionRule(&owner, &request).await;
        assert_eq!(refused.unwrap_err().code, code);
    }
    host.stop().await;
    server.abort();
}
