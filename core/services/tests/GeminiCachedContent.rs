//! A Gemini instance that keeps cached content: a Session's first Run creates
//! it, the next Run names it, its storage is metered with the request that
//! created it, and closing the Session deletes it at the provider and in the
//! Store, anonymous or not.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{
    Router,
    body::Bytes,
    extract::{OriginalUri, State},
    http::{Method, header},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

/// Cached contents the provider created.
static CreatedCount: AtomicUsize = AtomicUsize::new(0);
/// Every call the provider received: method, path and body.
type Calls = Arc<Mutex<Vec<Value>>>;

async fn Provider(
    State(Calls): State<Calls>,
    Method: Method,
    OriginalUri(Uri): OriginalUri,
    Body: Bytes,
) -> ([(header::HeaderName, &'static str); 1], String) {
    let Body: Value = serde_json::from_slice(&Body).unwrap_or(Value::Null);
    let Path = Uri.path().to_owned();
    Calls
        .lock()
        .unwrap()
        .push(json!({"Method":Method.as_str(),"Path":Path,"Body":Body}));
    let Json = [(header::CONTENT_TYPE, "application/json")];
    let Expire = (chrono::Utc::now() + chrono::Duration::seconds(3600)).to_rfc3339();
    let Answer = if Path == "/v1beta/cachedContents" {
        let Created = CreatedCount.fetch_add(1, Ordering::SeqCst) + 1;
        json!({"name":format!("cachedContents/c{Created}"),"expireTime":Expire,"usageMetadata":{"totalTokenCount":1800}})
    } else if Path.starts_with("/v1beta/cachedContents/") {
        json!({})
    } else {
        json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"answer"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1900,"candidatesTokenCount":4,"cachedContentTokenCount":1800}})
    };
    (Json, Answer.to_string())
}

async fn Open(Dir: &std::path::Path, Endpoint: &str) -> Arc<Host> {
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir":Dir.join("data"),"Workspaces":{"work":Dir},"ReadDescription":"Read text"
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
            json!({"Id":"gemini","Revision":1,"Driver":"Gemini","Endpoint":format!("{Endpoint}/v1beta"),"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate","Stream":false,"CachedContent":true}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"gemini"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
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
            assert_ne!(View.State, RunState::Failed, "{:?}", View.Error);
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

async fn Recorded(Pool: &sqlx::SqlitePool, Session: &str) -> Vec<(String, Option<String>)> {
    sqlx::query_as("SELECT Binding,Name FROM CachedContents WHERE SessionId=?")
        .bind(Session)
        .fetch_all(Pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn ASessionsCachedContentIsUsedMeteredAndDeletedWithIt() {
    let Dir = tempfile::tempdir().unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Calls = Calls::default();
    let App = Router::new().fallback(Provider).with_state(Calls.clone());
    tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    let Host = Open(Dir.path(), &Endpoint).await;
    let Pool = Database(Dir.path()).await;
    let Owner = Caller::LocalOwner;

    let Session = Create(&Host, false).await;
    Complete(&Host, &Session.Id, "First").await;
    Complete(&Host, &Session.Id, "Second").await;
    let Seen: Vec<Value> = std::mem::take(&mut *Calls.lock().unwrap());
    let Generations: Vec<_> = Seen
        .iter()
        .filter(|Call| Call["Path"].as_str().unwrap().ends_with(":generateContent"))
        .collect();
    let Creations = Seen
        .iter()
        .filter(|Call| Call["Path"] == "/v1beta/cachedContents")
        .count();
    assert_eq!(Creations, 1);
    assert_eq!(Generations.len(), 2);
    for Generation in &Generations {
        assert_eq!(Generation["Body"]["cachedContent"], "cachedContents/c1");
        assert!(Generation["Body"].get("tools").is_none());
        assert!(Generation["Body"].get("systemInstruction").is_none());
    }
    assert_eq!(
        Recorded(&Pool, &Session.Id).await,
        [("brain@1".to_owned(), Some("cachedContents/c1".to_owned()))]
    );

    // The request that created it carries its storage.
    let Storage: Vec<String> = sqlx::query_scalar(
        "SELECT json_extract(q.value,'$.Quantity') FROM GatewayAttempts a, json_each(json_extract(a.Body,'$.Usage.Quantities')) q
         WHERE json_extract(q.value,'$.Metric')='CacheStorage' AND json_extract(q.value,'$.Unit')='TokenHour'",
    )
    .fetch_all(&Pool)
    .await
    .unwrap();
    assert_eq!(Storage, ["1800"]);

    let Closed = Host.Lifecycle(&Owner, &Session.Id, "close").await.unwrap();
    assert_eq!(Closed.State, SessionState::Closed);
    let Deleted: Vec<Value> = std::mem::take(&mut *Calls.lock().unwrap());
    assert_eq!(
        Deleted,
        [json!({"Method":"DELETE","Path":"/v1beta/cachedContents/c1","Body":null})]
    );
    assert!(Recorded(&Pool, &Session.Id).await.is_empty());
    Host.DeleteSession(&Owner, &Session.Id).await.unwrap();

    // An anonymous Session's cached content goes with it, and no row names it.
    let Anonymous = Create(&Host, true).await;
    Complete(&Host, &Anonymous.Id, "First").await;
    assert_eq!(Recorded(&Pool, &Anonymous.Id).await.len(), 1);
    Calls.lock().unwrap().clear();
    Host.Lifecycle(&Owner, &Anonymous.Id, "close")
        .await
        .unwrap();
    assert_eq!(
        Calls.lock().unwrap().clone(),
        [json!({"Method":"DELETE","Path":"/v1beta/cachedContents/c2","Body":null})]
    );
    let Naming: i64 =
        sqlx::query_scalar("SELECT count(*) FROM CachedContents WHERE instr(SessionId,?)>0")
            .bind(&Anonymous.Id)
            .fetch_one(&Pool)
            .await
            .unwrap();
    assert_eq!(Naming, 0);
    Pool.close().await;
    Host.Stop().await;
}
