//! The attention view through the Host: a Run's approval and completion
//! appear and clear, grants filter them, seen cursors belong to principals,
//! and a reopened Host serves the same projection.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

/// One Read call for the input `tools`, then a final answer.
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let Last = Body["messages"].as_array().unwrap().last().unwrap().clone();
    let Tools = Last["content"] == "Tools";
    let Delta = if Tools {
        json!({"tool_calls":[{"index":0,"id":"read-a","type":"function","function":{"name":"Read","arguments":"{\"Path\":\"input.txt\"}"}}]})
    } else {
        json!({"content":"Done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Tools{"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
async fn Open(Dir: &std::path::Path, Endpoint: &str) -> Arc<Host> {
    let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.join("data"),"Workspaces":{"work":Dir,"other":Dir},"ReadDescription":"Read text"})).unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    if Host.Configs("Recipes").await.unwrap().is_empty() {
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
    }
    Host
}
async fn Principal(Host: &Host, Id: &str, Workspaces: Value) -> Caller {
    let Access: PrincipalAccess = serde_json::from_value(
        json!({"Scopes":["Sessions:Read","Sessions:Write","Approvals:Write"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":Workspaces}}),
    )
    .unwrap();
    Host.CreatePrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"Id":Id,"Name":Id,"Access":Access})).unwrap(),
    )
    .await
    .unwrap();
    let Issued = Host
        .CreateKey(
            &Caller::LocalOwner,
            Id,
            serde_json::from_value(json!({"Name":"Device","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    Host.Authenticate(&Issued.Secret).await.unwrap().0
}
/// Waits until the caller's attention list satisfies `ready`.
async fn Until(
    Host: &Host,
    Caller: &Caller,
    Ready: impl Fn(&AttentionList) -> bool,
) -> AttentionList {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let List = Host.Attention(Caller, None).await.unwrap();
            if Ready(&List) {
                return List;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn Kinds(List: &AttentionList) -> Vec<AttentionKind> {
    List.Items.iter().map(|Item| Item.Kind.clone()).collect()
}

#[tokio::test]
async fn ARunsApprovalAndCompletionReachGrantedPrincipalsUntilEachHasSeenThem() {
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
    let Member = Principal(&Host, "member", json!({"Kind":"Ids","Ids":["work"]})).await;
    let Outsider = Principal(&Host, "outsider", json!({"Kind":"Ids","Ids":["other"]})).await;
    let Owner = Caller::LocalOwner;
    let Session = Host
        .CreateSession(
            &Owner,
            serde_json::from_value(
                json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"work"}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    let mut Changed = Host.SubscribeAttention().await.unwrap();
    let Run = Host
        .StartRun(
            &Owner,
            &Session,
            "First",
            serde_json::from_value(json!({"Input":"Tools"})).unwrap(),
        )
        .await
        .unwrap();
    let Waiting = Until(&Host, &Member, |List| {
        Kinds(List) == [AttentionKind::Approval]
    })
    .await;
    tokio::time::timeout(Duration::from_secs(5), Changed.Changed())
        .await
        .unwrap();
    let Approval = Waiting.Items[0].Subject.ApprovalId.clone().unwrap();
    assert_eq!(
        Waiting.Items[0].Subject.RunId.as_deref(),
        Some(Run.Id.as_str())
    );
    assert_eq!(Waiting.Items[0].WorkspaceId.as_deref(), Some("work"));
    assert_eq!(
        Host.Sessions(&Member).await.unwrap()[0].Activity,
        SessionActivity::Waiting
    );
    // Grants outside the Session's workspace reach nothing.
    assert!(
        Host.Attention(&Outsider, None)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    let OutsiderBatch = Host.AttentionEvents(&Outsider, 0).await.unwrap();
    assert!(OutsiderBatch.Events.is_empty());
    assert_eq!(
        OutsiderBatch.Through,
        Waiting.Cursor.parse::<u64>().unwrap()
    );

    Host.DecideApproval(&Owner, &Approval, "Approve")
        .await
        .unwrap();
    let Done = Until(&Host, &Member, |List| {
        Kinds(List) == [AttentionKind::Completed]
    })
    .await;
    let Completed = Done.Items[0].clone();
    assert_eq!(Completed.Id, format!("Run:{}", Run.Id));
    Until(&Host, &Owner, |List| {
        Kinds(List) == [AttentionKind::Completed]
    })
    .await;
    assert_eq!(
        Host.Sessions(&Owner).await.unwrap()[0].Activity,
        SessionActivity::Idle
    );
    // The member's stream holds the approval's appearance and removal and the completion.
    let Batch = Host.AttentionEvents(&Member, 0).await.unwrap();
    let Names: Vec<_> = Batch
        .Events
        .iter()
        .map(|Event| Event.Kind.as_str())
        .collect();
    assert!(Names.contains(&"Attention.Removed") && Names.ends_with(&["Attention.Upserted"]));

    // Seeing the completion as the member leaves it for the owner.
    let Seen = Host
        .MarkSessionSeen(
            &Member,
            &Session,
            &MarkSeenRequest {
                Cursor: Completed.SessionSequence.clone().unwrap(),
            },
        )
        .await
        .unwrap();
    assert_eq!(Some(Seen.Cursor), Completed.SessionSequence);
    assert!(
        Host.Attention(&Member, None)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    assert_eq!(Host.Attention(&Owner, None).await.unwrap().Items.len(), 1);
    assert_eq!(
        Host.MarkSessionSeen(&Outsider, &Session, &MarkSeenRequest { Cursor: "1".into() })
            .await
            .unwrap_err()
            .Code,
        "Session.NotFound"
    );

    // A reopened Host serves the same projection, and a rebuild changes nothing.
    let Before = Host.Attention(&Owner, None).await.unwrap();
    Host.Stop().await;
    drop(Changed);
    drop(Host);
    let Host = Open(Dir.path(), &Endpoint).await;
    let Reopened = Host.Attention(&Owner, None).await.unwrap();
    assert_eq!(Reopened, Before);
    Host.Store.RebuildAttention().await.unwrap();
    assert_eq!(Host.Attention(&Owner, None).await.unwrap(), Before);
    Host.Stop().await;
    Server.abort();
}
