//! Anonymous Sessions: hidden from lists and attention, offered no tool that
//! outlives them, refused crons and branches, and deleted with their artifact
//! files when they close; their gateway calls keep accounting under an
//! anonymous owner. A Host that starts deletes those an earlier run left.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A 16×16 PNG.
const Png: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x10, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x91, 0x68,
    0x36, 0x00, 0x00, 0x00, 0x16, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x90, 0xb3, 0x39, 0x41,
    0x12, 0x62, 0x18, 0xd5, 0x30, 0xaa, 0x61, 0xf8, 0x6a, 0x00, 0x00, 0x83, 0x05, 0x22, 0x10, 0xf6,
    0x3c, 0x33, 0x29, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

/// The tool names of each model request, in order.
type Offered = Arc<Mutex<Vec<Vec<String>>>>;

/// Input `read` asks for Read; after a tool result the model answers.
async fn Chat(Offered: Offered, Json(Body): Json<Value>) -> impl IntoResponse {
    Offered.lock().unwrap().push(
        Body["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Tool| Tool["function"]["name"].as_str().map(str::to_owned))
            .collect(),
    );
    let Last = Body["messages"].as_array().unwrap().last().unwrap().clone();
    let (Delta, Finish) = match Last["content"].as_str() {
        Some("Read") => (
            json!({"tool_calls":[{"index":0,"id":"Read-a","type":"function","function":{"name":"Read","arguments":"{\"Path\":\"input.txt\"}"}}]}),
            "tool_calls",
        ),
        _ => (json!({"content":"secret answer"}), "stop"),
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]}),
            json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4}})
        ),
    )
}

async fn Open(Dir: &std::path::Path, Endpoint: &str) -> Arc<Host> {
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir":Dir.join("data"),"Workspaces":{"work":Dir},"ReadDescription":"Read text",
        "SessionCron":{"Descriptions":{"CronCreate":"Create","CronList":"List","CronDelete":"delete"}}
    }))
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
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read","CronCreate","CronList","CronDelete"],"RequireApproval":["CronCreate","CronDelete"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        // A reopened Host already has them.
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        let _ = Host
            .PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await;
    }
    Host
}

async fn Create(Host: &Host, Anonymous: bool) -> SessionView {
    Host.CreateSession(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"work","Anonymous":Anonymous}))
            .unwrap(),
    )
    .await
    .unwrap()
}

async fn Complete(Host: &Arc<Host>, Session: &str, Input: &str) {
    let Run = Host
        .StartRun(
            &Caller::LocalOwner,
            Session,
            Input,
            serde_json::from_value(json!({"Input":Input})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let View = Host.Run(&Caller::LocalOwner, &Run.Id).await.unwrap();
            if View.State == RunState::Completed {
                return;
            }
            assert_ne!(View.State, RunState::Failed);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

async fn Database(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn AnonymousSessionsLeaveNothingButAccounting() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("input.txt"), "source").unwrap();
    let Offered = Offered::default();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Recorded = Offered.clone();
    tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route(
                "/v1/chat/completions",
                post(move |Body| Chat(Recorded.clone(), Body)),
            ),
        )
        .await
        .unwrap();
    });
    let Host = Open(Dir.path(), &Endpoint).await;
    let Owner = Caller::LocalOwner;
    let Named = Create(&Host, false).await;
    let Anonymous = Create(&Host, true).await;
    assert_eq!(Anonymous.Anonymous, Some(true));
    assert_eq!(Named.Anonymous, None);

    // Lists leave it out; its ID still reaches it.
    let Listed: Vec<_> = Host
        .Sessions(&Owner)
        .await
        .unwrap()
        .into_iter()
        .map(|View| View.Id)
        .collect();
    assert_eq!(Listed, std::slice::from_ref(&Named.Id));
    assert!(
        Host.FiledSessions(&Owner, true)
            .await
            .unwrap()
            .iter()
            .all(|View| View.Id != Anonymous.Id)
    );
    Host.Snapshot(&Owner, &Anonymous.Id).await.unwrap();

    // The model is offered no tool that outlives the Session.
    Complete(&Host, &Anonymous.Id, "Read").await;
    Complete(&Host, &Named.Id, "hello").await;
    let Requests = Offered.lock().unwrap().clone();
    assert_eq!(Requests[0], ["Read", "GetCurrentTime"]);
    assert!(Requests.last().unwrap().contains(&"CronCreate".to_owned()));
    let Cron = Host
        .CreateCron(
            &Owner,
            &Anonymous.Id,
            "k",
            serde_json::from_value(json!({"Cron":"0 9 * * *","Timezone":"UTC","Prompt":"p"}))
                .unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(Cron.Code, "Session.Anonymous");
    let Branch = Host
        .CreateSessionBranch(
            &Owner,
            &Anonymous.Id,
            "b",
            serde_json::from_value(json!({"ThroughMessageId":"m"})).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(Branch.Code, "Session.Anonymous");

    // The attention view has nothing of it.
    let Attention = Host.Attention(&Owner, None).await.unwrap();
    assert!(
        serde_json::to_string(&Attention)
            .unwrap()
            .find(&Anonymous.Id)
            .is_none()
    );

    // An attachment's file goes with the Session; closing deletes the rest.
    let Artifact = Host
        .ImportSessionAttachment(&Owner, &Anonymous.Id, Png.to_vec())
        .await
        .unwrap();
    let File = Dir.path().join("data/artifacts").join(&Artifact.Sha256);
    assert!(File.exists());
    let Closed = Host
        .Lifecycle(&Owner, &Anonymous.Id, "close")
        .await
        .unwrap();
    assert_eq!(Closed.State, SessionState::Closed);
    assert_eq!(
        Host.Snapshot(&Owner, &Anonymous.Id).await.unwrap_err().Code,
        "Session.NotFound"
    );
    assert!(!File.exists());

    // Its gateway calls keep their usage under an anonymous owner, without the result.
    let Pool = Database(Dir.path()).await;
    let Owners: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT json_extract(c.Body,'$.Spec.Intent.Owner.Kind'), json_extract(c.Body,'$.Spec.Intent.Purpose'),\
         (SELECT max(json_extract(r.Body,'$.Payload.Result')) FROM GatewayResponses r WHERE r.AttemptId=a.Id) \
         FROM GatewayCalls c JOIN GatewayAttempts a ON a.CallId=c.Id \
         WHERE json_extract(a.Body,'$.Usage') IS NOT NULL ORDER BY c.rowid",
    )
    .fetch_all(&Pool)
    .await
    .unwrap();
    // Each generation also records its context measurement. Both retain usage,
    // and erasure must discard the payload of every anonymous attempt.
    for Purpose in ["Generate", "Measure"] {
        let Kinds: Vec<_> = Owners
            .iter()
            .filter(|(_, Recorded, _)| Recorded == Purpose)
            .map(|(Kind, _, _)| Kind.as_str())
            .collect();
        assert_eq!(Kinds, ["Anonymous", "Anonymous", "Run"], "{Purpose}");
    }
    assert!(
        Owners
            .iter()
            .all(|(Kind, _, Result)| Kind != "Anonymous" || Result.is_none())
    );
    let Left: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM Messages WHERE SessionId=?1)+(SELECT count(*) FROM Events WHERE SessionId=?1)+(SELECT count(*) FROM Runs WHERE SessionId=?1)+(SELECT count(*) FROM Artifacts WHERE SessionId=?1)",
    )
    .bind(&Anonymous.Id)
    .fetch_one(&Pool)
    .await
    .unwrap();
    assert_eq!(Left, 0);
    // No other row names it either: accounting keeps only the anonymous owner.
    let Tables: Vec<String> =
        sqlx::query_scalar("SELECT Name FROM sqlite_master WHERE type='table'")
            .fetch_all(&Pool)
            .await
            .unwrap();
    for Table in Tables {
        let Columns: Vec<String> =
            sqlx::query_scalar(&format!("SELECT Name FROM pragma_table_info('{Table}')"))
                .fetch_all(&Pool)
                .await
                .unwrap();
        let Text = Columns
            .iter()
            .map(|Column| format!("coalesce(CAST(\"{Column}\" AS TEXT),'')"))
            .collect::<Vec<_>>()
            .join("||");
        let Naming: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM \"{Table}\" WHERE instr({Text},?)>0"
        ))
        .bind(&Anonymous.Id)
        .fetch_one(&Pool)
        .await
        .unwrap();
        assert_eq!(Naming, 0, "{Table} still names the anonymous Session");
    }
    Pool.close().await;

    // A Host that starts deletes the anonymous Sessions it finds.
    let OpenOne = Create(&Host, true).await;
    Host.Stop().await;
    drop(Host);
    let Host = Open(Dir.path(), &Endpoint).await;
    assert_eq!(
        Host.Snapshot(&Owner, &OpenOne.Id).await.unwrap_err().Code,
        "Session.NotFound"
    );
    Host.Snapshot(&Owner, &Named.Id).await.unwrap();
    Host.Stop().await;
}

struct FirstWake {
    Store: ArmillaryStore::Store,
    Result: tokio::sync::mpsc::Sender<usize>,
}

#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for FirstWake {
    async fn Wake(
        &self,
        Stop: tokio_util::sync::CancellationToken,
    ) -> ArmillaryServerCore::Result<()> {
        let Remaining = self.Store.AnonymousSessions().await?.len();
        self.Result.try_send(Remaining).unwrap();
        Stop.cancelled().await;
        Ok(())
    }
}

#[tokio::test]
async fn FirstRegisteredWakeObservesTheRecoveredDirectoryAndStopsWithItsHost() {
    use ArmillaryServerCore::HostExtensions;
    let Dir = tempfile::tempdir().unwrap();
    let Previous = Open(Dir.path(), "http://127.0.0.1:1").await;
    let Config = Previous.Config.clone();
    let Store = Previous.Store.clone();
    let PreviousId = Previous.HostId.clone();
    Create(&Previous, true).await;
    Previous.Stop().await;
    drop(Previous);
    assert_eq!(Store.AnonymousSessions().await.unwrap().len(), 1);

    let Extensions = || HostExtensions::New(ArmillaryServerOrchestration::Executors());
    let mut Services = Extensions();
    let (Result, mut Observations) = tokio::sync::mpsc::channel(1);
    Services
        .Background
        .Register(
            "After recovery",
            Duration::from_secs(60),
            Arc::new(FirstWake { Store, Result }),
        )
        .unwrap();
    let Running = Host::Open(Config.clone(), Services).await.unwrap();
    let First = tokio::time::timeout(Duration::from_secs(5), Observations.recv())
        .await
        .unwrap();
    assert_eq!(First, Some(0));
    let WeakHost = Arc::downgrade(&Running);
    let WeakMemory = Arc::downgrade(&Running.Memory);
    Running.Stop().await;
    assert!(Observations.is_closed());
    drop(Running);
    assert!(WeakHost.upgrade().is_none());
    assert!(WeakMemory.upgrade().is_none());
    let Next = Host::Open(Config, Extensions()).await.unwrap();
    assert_eq!(Next.HostId, PreviousId);
    Next.Stop().await;
}
