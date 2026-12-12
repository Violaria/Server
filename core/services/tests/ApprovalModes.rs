//! Approval modes: under `approveAll` the Host approves a Session's requests
//! when they are raised and records the mode as decider; switching approves
//! the waiting request; the Recipe's permissions still refuse other tools;
//! other Sessions keep asking; the mode needs `approvals:auto`.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

/// Input `read` asks for Read, input `write` for Write (outside the Recipe);
/// after a tool result the model answers.
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let Last = Body["messages"].as_array().unwrap().last().unwrap().clone();
    let Call = |Name: &str, Arguments: Value| json!({"tool_calls":[{"index":0,"id":format!("{Name}-a"),"type":"function","function":{"name":Name,"arguments":Arguments.to_string()}}]});
    let (Delta, Finish) = match Last["content"].as_str() {
        Some("Read") => (Call("Read", json!({"Path":"input.txt"})), "tool_calls"),
        Some("write") => (
            Call("Write", json!({"Path":"out.txt","Content":"x"})),
            "tool_calls",
        ),
        _ => (json!({"content":"Done"}), "stop"),
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}

async fn Open(Dir: &std::path::Path, Endpoint: &str) -> Arc<Host> {
    let Config: HostConfig = serde_json::from_value(
        json!({"DataDir":Dir.join("data"),"Workspaces":{"work":Dir},"ReadDescription":"Read text"}),
    )
    .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":["Read"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    Host
}

async fn Member(Host: &Host) -> Caller {
    let Access: PrincipalAccess = serde_json::from_value(
        json!({"Scopes":["Sessions:Read","Sessions:Write","Approvals:Write"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}),
    )
    .unwrap();
    Host.CreatePrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"Id":"member","Name":"member","Access":Access})).unwrap(),
    )
    .await
    .unwrap();
    let Issued = Host
        .CreateKey(
            &Caller::LocalOwner,
            "member",
            serde_json::from_value(json!({"Name":"Device","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    Host.Authenticate(&Issued.Secret).await.unwrap().0
}

async fn Session(
    Host: &Host,
    Caller: &Caller,
    Mode: Option<&str>,
) -> Result<SessionView, ArmillaryServerCore::Fault> {
    let mut Request = json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"work"});
    if let Some(Mode) = Mode {
        Request["ApprovalMode"] = json!(Mode);
    }
    Host.CreateSession(Caller, serde_json::from_value(Request).unwrap())
        .await
}

/// Waits for the Run to reach `state`.
async fn Until(Host: &Host, Run: &str, State: RunState) -> RunView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let View = Host.Run(&Caller::LocalOwner, Run).await.unwrap();
            if View.State == State {
                return View;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

async fn Events(Host: &Host, Session: &str, Kind: &str) -> Vec<Value> {
    Host.Events(&Caller::LocalOwner, Session, 0, 1000)
        .await
        .unwrap()
        .into_iter()
        .filter(|Event| Event.Type == Kind)
        .map(|Event| Event.Payload)
        .collect()
}

#[tokio::test]
async fn ApproveAllDecidesRequestsWithinTheSessionsPermissions() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("input.txt"), "source").unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route("/v1/chat/completions", post(Chat)),
        )
        .await
        .unwrap();
    });
    let Host = Open(Dir.path(), &Endpoint).await;
    let Owner = Caller::LocalOwner;

    // A key with approvals:write but not approvals:auto cannot set the mode.
    let Member = Member(&Host).await;
    assert_eq!(
        Session(&Host, &Member, Some("ApproveAll"))
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    let Theirs = Session(&Host, &Member, None).await.unwrap();
    assert_eq!(
        Theirs.ApprovalMode.as_ref().unwrap().Mode,
        ApprovalMode::Ask
    );
    let Refused = Host
        .SetApprovalMode(
            &Member,
            &Theirs.Id,
            serde_json::from_value(json!({"Mode":"ApproveAll"})).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Auth.ScopeMissing");
    assert_eq!(
        Host.ApprovalMode(&Member, &Theirs.Id).await.unwrap().Mode,
        ApprovalMode::Ask
    );

    // A Session created in approveAll runs Read without waiting.
    let Unattended = Session(&Host, &Owner, Some("ApproveAll")).await.unwrap();
    let Mode = Unattended.ApprovalMode.clone().unwrap();
    assert_eq!(Mode.Mode, ApprovalMode::ApproveAll);
    assert_eq!(Mode.SetBy.as_deref(), Some("LocalOwner"));
    let Run = Host
        .StartRun(
            &Owner,
            &Unattended.Id,
            "Read",
            serde_json::from_value(json!({"Input":"Read"})).unwrap(),
        )
        .await
        .unwrap();
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Requested = Events(&Host, &Unattended.Id, "Approval.Requested").await;
    assert_eq!(Requested.len(), 1);
    assert_eq!(Requested[0]["Status"], "Approved");
    assert_eq!(Requested[0]["Decider"]["Kind"], "ApprovalMode");
    assert_eq!(Requested[0]["Decider"]["SetBy"], "LocalOwner");
    let Snapshot = Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Unattended.Id)
        .await
        .unwrap();
    assert_eq!(Snapshot["Approvals"][0]["Decider"]["Kind"], "ApprovalMode");
    assert!(
        Events(&Host, &Unattended.Id, "Run.State")
            .await
            .iter()
            .all(|State| State["State"] != "AwaitingPermission")
    );

    // Write is outside the Recipe and stays refused.
    let Run = Host
        .StartRun(
            &Owner,
            &Unattended.Id,
            "write",
            serde_json::from_value(json!({"Input":"write"})).unwrap(),
        )
        .await
        .unwrap();
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Results = Events(&Host, &Unattended.Id, "Tool.Result").await;
    let Write = Results
        .iter()
        .find(|Result| Result["Name"] == "Write")
        .unwrap();
    assert_eq!(Write["IsError"], true);
    assert!(!Dir.path().join("out.txt").exists());

    // Another Session keeps asking; switching it approves the waiting request.
    let Asking = Session(&Host, &Owner, None).await.unwrap();
    let Run = Host
        .StartRun(
            &Owner,
            &Asking.Id,
            "Read",
            serde_json::from_value(json!({"Input":"Read"})).unwrap(),
        )
        .await
        .unwrap();
    Until(&Host, &Run.Id, RunState::AwaitingPermission).await;
    let Switched = Host
        .SetApprovalMode(
            &Owner,
            &Asking.Id,
            serde_json::from_value(json!({"Mode":"ApproveAll"})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(Switched.Mode, ApprovalMode::ApproveAll);
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Decided = Events(&Host, &Asking.Id, "Approval.Decided").await;
    assert_eq!(Decided.len(), 1);
    assert_eq!(Decided[0]["Decider"]["SetBy"], "LocalOwner");
    assert_eq!(
        Events(&Host, &Asking.Id, "Session.ApprovalMode")
            .await
            .len(),
        1
    );

    // Back to ask: the next request waits again.
    Host.SetApprovalMode(
        &Owner,
        &Asking.Id,
        serde_json::from_value(json!({"Mode":"Ask"})).unwrap(),
    )
    .await
    .unwrap();
    let Run = Host
        .StartRun(
            &Owner,
            &Asking.Id,
            "again",
            serde_json::from_value(json!({"Input":"Read"})).unwrap(),
        )
        .await
        .unwrap();
    Until(&Host, &Run.Id, RunState::AwaitingPermission).await;
    Host.Stop().await;
    Server.abort();
}

async fn Read(Host: &Arc<Host>, Session: &str, Key: &str) -> RunView {
    Host.StartRun(
        &Caller::LocalOwner,
        Session,
        Key,
        serde_json::from_value(json!({"Input":"Read"})).unwrap(),
    )
    .await
    .unwrap()
}
async fn Decide(
    Host: &Host,
    Caller: &Caller,
    Session: &str,
    Remember: &str,
) -> Result<ApprovalView, ArmillaryServerCore::Fault> {
    let Requests = Events(Host, Session, "Approval.Requested").await;
    let Id = Requests.last().unwrap()["Id"].as_str().unwrap().to_owned();
    let Request = ApprovalDecision {
        Decision: "Approve".into(),
        PreviewDigest: None,
        Remember: Some(Remember.into()),
        Answers: None,
    };
    Host.Decide(Caller, &Id, &Request).await
}

#[tokio::test]
async fn RulesDecideTheRequestsTheyCover() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("input.txt"), "source").unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route("/v1/chat/completions", post(Chat)),
        )
        .await
        .unwrap();
    });
    let Host = Open(Dir.path(), &Endpoint).await;
    let Owner = Caller::LocalOwner;
    let Member = Member(&Host).await;

    // A request carries the rule that would cover it; keeping it needs approvals:auto.
    let First = Session(&Host, &Member, None).await.unwrap();
    let Run = Read(&Host, &First.Id, "a").await;
    Until(&Host, &Run.Id, RunState::AwaitingPermission).await;
    let Requested = Events(&Host, &First.Id, "Approval.Requested").await;
    assert_eq!(Requested[0]["SuggestedRules"], json!([{"Tool":"Read"}]));
    let Refused = Decide(&Host, &Member, &First.Id, "Session").await;
    assert_eq!(Refused.unwrap_err().Code, "Auth.ScopeMissing");
    assert!(Host.PermissionRules(&Owner).await.unwrap().Items.is_empty());
    let Decided = Decide(&Host, &Owner, &First.Id, "Session").await.unwrap();
    assert!(Decided.SuggestedRules.is_none());
    Until(&Host, &Run.Id, RunState::Completed).await;

    // The Session's later requests are approved by the rule; another Session asks.
    let Run = Read(&Host, &First.Id, "b").await;
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Requested = Events(&Host, &First.Id, "Approval.Requested").await;
    assert_eq!(Requested[1]["Status"], "Approved");
    assert_eq!(Requested[1]["Decider"]["Kind"], "PermissionRule");
    assert_eq!(Requested[1]["Decider"]["Rule"], json!({"Tool":"Read"}));
    let Second = Session(&Host, &Owner, None).await.unwrap();
    let Run = Read(&Host, &Second.Id, "a").await;
    Until(&Host, &Run.Id, RunState::AwaitingPermission).await;

    // A rule for the Workspace approves its Sessions, until it is removed.
    Decide(&Host, &Owner, &Second.Id, "Workspace")
        .await
        .unwrap();
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Third = Session(&Host, &Owner, None).await.unwrap();
    let Run = Read(&Host, &Third.Id, "a").await;
    Until(&Host, &Run.Id, RunState::Completed).await;
    let Rules = Host.PermissionRules(&Owner).await.unwrap().Items;
    assert_eq!(Rules.len(), 2);
    assert_eq!(Rules[0].SessionId.as_deref(), Some(First.Id.as_str()));
    assert!(Rules[1].SessionId.is_none());
    for Rule in Rules {
        Host.RemovePermissionRule(&Owner, &Rule.Id).await.unwrap();
    }
    let Run = Read(&Host, &Third.Id, "b").await;
    Until(&Host, &Run.Id, RunState::AwaitingPermission).await;

    // A rule names a Workspace of the Host and at most one limit.
    let Add = |Rule: Value, Workspace: &str| {
        serde_json::from_value::<PermissionRuleCreate>(json!({"Rule":Rule,"WorkspaceId":Workspace}))
            .unwrap()
    };
    for (Request, Code) in [
        (Add(json!({"Tool":"Read"}), "other"), "Workspace.NotFound"),
        (
            Add(json!({"Tool":"Read","ReadOnly":true}), "work"),
            "PermissionRule.Invalid",
        ),
    ] {
        let Refused = Host.AddPermissionRule(&Owner, &Request).await;
        assert_eq!(Refused.unwrap_err().Code, Code);
    }
    Host.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn ServicesShareTheSessionAndEnforceTheSameAuthority() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), "http://127.0.0.1:1").await;
    let Member = Member(&Host).await;
    let View = Session(&Host, &Member, None).await.unwrap();
    assert_eq!(
        Host.Configuration
            .Config("Recipes", "Agent", 1)
            .await
            .unwrap()["Id"],
        "Agent"
    );
    let Visible = Host.Sessions.List(&Member).await.unwrap();
    assert_eq!(Visible.len(), 1);
    assert_eq!(Visible[0].Id, View.Id);

    let Update = || serde_json::from_value(json!({"Mode":"ApproveAll"})).unwrap();
    assert_eq!(
        Host.Approvals
            .SetApprovalMode(&Member, &View.Id, Update())
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    assert_eq!(
        Host.ApprovalMode(&Member, &View.Id).await.unwrap().Mode,
        ApprovalMode::Ask
    );
    Host.Approvals
        .SetApprovalMode(&Caller::LocalOwner, &View.Id, Update())
        .await
        .unwrap();
    assert_eq!(
        Host.ApprovalMode(&Member, &View.Id).await.unwrap().Mode,
        ApprovalMode::ApproveAll
    );

    let Caller::Principal {
        KeyId: Some(Key), ..
    } = Member
    else {
        panic!("Expected member key")
    };
    Host.Identity
        .RevokeKey(&Caller::LocalOwner, "member", &Key)
        .await
        .unwrap();
    assert_eq!(
        Host.KeyCaller(&Key).await.unwrap_err().Code,
        "Auth.KeyRevoked"
    );
    Host.Stop().await;
}
