#[path = "SourceContext/Federation.rs"]
mod Federation;
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
#[path = "SourceContext/Roles.rs"]
mod Roles;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::MemoryChunks::Chunking;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, Notify};

#[derive(Default)]
struct Backend {
    Requests: Mutex<Vec<Value>>,
    Hold: AtomicBool,
    Started: Notify,
    Release: Notify,
}
async fn Chat(State(Backend): State<Arc<Backend>>, Json(Body): Json<Value>) -> impl IntoResponse {
    Backend.Requests.lock().await.push(Body.clone());
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap();
    let Evidence: Value = Messages
        .iter()
        .filter_map(|Message| Message["content"].as_str())
        .filter_map(|Line| serde_json::from_str::<Value>(Line).ok())
        .find(|Text| Text.get("SourceMemory").is_some())
        .unwrap_or(Value::Null);
    let (Delta, Reason) = if Last["role"] == "user"
        && Last["content"].as_str().unwrap_or("").ends_with("two-turn")
    {
        if Backend.Hold.load(Ordering::SeqCst) {
            Backend.Started.notify_one();
            Backend.Release.notified().await;
        }
        (
            json!({"tool_calls":[{"index":0,"id":"read-source-test","type":"function","function":{"name":"Read","arguments":"{\"Path\":\"probe.txt\"}"}}]}),
            "tool_calls",
        )
    } else {
        let Has = Evidence["SourceMemory"]["Items"]
            .as_array()
            .is_some_and(|Items| {
                Items.iter().any(|Index| {
                    Index["Evidence"]["Content"]
                        .as_str()
                        .unwrap_or("")
                        .contains("7315")
                })
            });
        // `provider_state` is a field only the exact native continuation retains;
        // its ordinal names the request that produced the answer.
        let Ordinal = Backend.Requests.lock().await.len();
        (
            json!({"content":if Has{"port 7315"}else{"absent"},"provider_state":{"answer":Ordinal}}),
            "stop",
        )
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Reason}]})
        ),
    )
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    Server: tokio::task::JoinHandle<()>,
    Archive: VersionRef,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Server.abort();
    }
}
impl Fixture {
    /// `window` narrows the model context so that history overflows it.
    async fn New(Window: bool) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("probe.txt"), "file observation").unwrap();
        let Backend = Arc::new(Backend::default());
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let App = Router::new()
            .route("/v1/chat/completions", post(Chat))
            .with_state(Backend.clone());
        let Server = tokio::spawn(async move {
            axum::serve(Listener, App).await.unwrap();
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path(),"other":Dir.path()},"ReadDescription":"Read selected workspace text.","Intervals":{"MemoryIndexUpkeepMs":3600000},"Jobs":{"WorkflowDescription":"Run a configured workflow.","MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Submit a workflow.","GetJob":"Inspect a workflow.","CancelJob":"Cancel a workflow."}}})).unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"cpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":if Window{8000}else{32768},"MaxOutputTokens":256,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":"archive","Identity":{"Authority":Host.HostId,"SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":100})).await.unwrap();
        let Archive = VersionRef {
            Id: "archive".into(),
            Revision: 1,
        };
        Host.ImportMemorySource(&Archive,"w",serde_json::from_value(json!({"OperationId":"Import","SourceId":"relay","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"original"},"MediaType":"text/plain","Content":"The relay listens at port 7315. 原文事实。"})).unwrap()).await.unwrap();
        let Build = Host
            .RebuildMemoryIndex(&Archive, "w", "Index", Some(Chunking::default()), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let Builds = Host.MemoryIndexBuilds(&Archive, "w").await.unwrap();
                let Current = Builds
                    .iter()
                    .find(|Candidate| Candidate.Target.Generation == Build.Target.Generation)
                    .unwrap();
                assert_ne!(Current.State, "Failed", "{:?}", Current.ErrorCode);
                if Current.State == "Ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"},"SourceMemory":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":30},"SourceMemory":{"Bindings":{"Project":{"Archive":{"Id":Archive.Id},"Policy":{"Revision":1,"MaxRecordBytes":4096},"Recall":{"Plan":{"LexicalCandidates":10,"DenseCandidates":0,"ResultLimit":5,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":true,"NeighborChunks":0,"MaxEvidenceBytes":4096},"OnUnavailable":"Error"}}},"Context":{"MaxBytes":8192,"HistoryMode":if Window{"Window"}else{"Full"},"KeepRecentRounds":1,"PreserveInitialUser":true,"PinnedMessageIds":[]}}})).await.unwrap();
        Self {
            _Dir: Dir,
            Host,
            Backend,
            Server,
            Archive,
        }
    }
    async fn Session(&self) -> String {
        self.Host
            .CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: "Agent".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }
    async fn Start(&self, Session: &str, Text: &str) {
        self.Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                &ArmillaryServerPorts::Id(),
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Input: Text.into(),
                    AttemptOf: None,
                    Driven: None,
                    Workflow: None,
                    Compaction: None,
                    Skill: None,
                    Controls: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
    }
    async fn Done(&self, Session: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let Snapshot = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                    .await
                    .unwrap();
                let Run = Snapshot["Runs"].as_array().unwrap().last().unwrap();
                assert_ne!(Run["State"], "Failed", "{Run}");
                if Run["State"] == "Completed" {
                    break Snapshot;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
}
fn Evidence(Body: &Value) -> Value {
    Body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|Message| Message["content"].as_str())
        .filter_map(|Text| serde_json::from_str::<Value>(Text).ok())
        .find(|Text| Text.get("SourceMemory").is_some())
        .unwrap()["SourceMemory"]
        .clone()
}

#[tokio::test]
async fn NewSessionUsesOriginalEvidenceWithoutSummariesOrModelMemoryWrite() {
    let Fixture = Fixture::New(false).await;
    for _ in 0..2 {
        let Session = Fixture.Session().await;
        Fixture
            .Start(&Session, "What is the relay port 7315?")
            .await;
        let Snapshot = Fixture.Done(&Session).await;
        assert_eq!(Snapshot["Messages"].as_array().unwrap().len(), 2);
        let Run = Snapshot["Runs"].as_array().unwrap().last().unwrap()["Id"]
            .as_str()
            .unwrap();
        let Pinned = Fixture.Host.Store.RunSnapshot(Run).await.unwrap();
        assert!(Pinned.Recipe.Compaction.is_none());
        assert!(Pinned.SourceMemoryContext.is_some());
        assert!(
            Snapshot["Messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|Item| !Item["Id"].as_str().unwrap().starts_with("sourceMemory:"))
        );
    }
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    for Body in Requests.iter() {
        let Frame = Evidence(Body);
        assert!(
            Frame["Items"][0]["Evidence"]["Content"]
                .as_str()
                .unwrap()
                .contains("7315")
        );
        assert_eq!(Frame["Items"][0]["Evidence"]["Speaker"], "User");
        assert_eq!(
            Frame["Context"]["Recalls"][0]["SourceWatermark"],
            Frame["Context"]["Recalls"][0]["IndexWatermark"]
        );
        assert!(
            Body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|Message| Message["role"] != "system")
        );
    }
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn OverflowWindowsCompleteRoundsAndKeepsInitialTaskWithoutMutatingHistory() {
    let Fixture = Fixture::New(true).await;
    let Session = Fixture.Session().await;
    let mut First = String::new();
    for Index in 0..7 {
        let Text = format!("Port 7315 request {Index} {}", "x".repeat(1500));
        if Index == 0 {
            First = Text.clone();
        }
        Fixture.Start(&Session, &Text).await;
        Fixture.Done(&Session).await;
    }
    let Snapshot = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap();
    assert_eq!(Snapshot["Messages"].as_array().unwrap().len(), 14);
    let Requests = Fixture.Backend.Requests.lock().await;
    let Last = Requests.last().unwrap();
    let Messages = Last["messages"].as_array().unwrap();
    assert!(Messages.len() < 15);
    assert!(Messages.iter().any(|Message| Message["content"] == First));
    assert!(
        Messages.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("request 6")
    );
    assert!(!Evidence(Last)["Items"].as_array().unwrap().is_empty());
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn EveryModelRequestIsMeasuredOnceAcrossToolTurns() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session().await;
    Fixture.Start(&Session, "What is port 7315? two-turn").await;
    Fixture.Done(&Session).await;
    Fixture.Start(&Session, "Port 7315 again").await;
    Fixture.Done(&Session).await;
    let Sent = Fixture.Backend.Requests.lock().await.len() as i64;
    let Path = Fixture._Dir.path().join("data/armillarium.sqlite3");
    let Pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", Path.display()))
        .await
        .unwrap();
    for Purpose in ["Measure", "Generate"] {
        let Count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM GatewayAttempts WHERE State='Settled' AND Consumer LIKE ?",
        )
        .bind(format!("%.{Purpose}"))
        .fetch_one(&Pool)
        .await
        .unwrap();
        assert_eq!(Count, Sent, "{Purpose}");
    }
    assert!(Sent >= 2);
    Fixture.Host.Stop().await;
}
/// Ordinals of the native continuations a request replays, in wire order.
fn NativeAnswers(Body: &Value) -> Vec<u64> {
    Body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|Item| Item["provider_state"]["answer"].as_u64())
        .collect()
}
#[tokio::test]
async fn OverflowSendsNativeContinuationsOfWindowRoundsOnly() {
    let Fixture = Fixture::New(true).await;
    let Session = Fixture.Session().await;
    for Index in 0..7 {
        Fixture
            .Start(
                &Session,
                // About 1500 estimated tokens at three bytes each.
                &format!("Port 7315 request {Index} {}", "x".repeat(4500)),
            )
            .await;
        Fixture.Done(&Session).await;
    }
    let Snapshot = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap();
    let Stored: Vec<_> = Snapshot["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|Message| Message["Role"] == "Assistant")
        .collect();
    assert_eq!(Stored.len(), 7);
    assert!(
        Stored
            .iter()
            .all(|Message| Message["Native"]["Replay"] == "Exact")
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 7);
    // History that fits replays every native continuation.
    assert_eq!(NativeAnswers(&Requests[2]), [1, 2]);
    // After overflow the one retained round replays its own continuation and
    // the six dropped rounds contribute none.
    let Last = Requests.last().unwrap();
    assert_eq!(NativeAnswers(Last), [6]);
    let Assistants: Vec<_> = Last["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|Message| Message["role"] == "assistant")
        .collect();
    assert_eq!(Assistants.len(), 1);
    assert_eq!(Assistants[0]["content"], "port 7315");
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn WithdrawnSourceIsRemovedBeforeTheNextModelTurn() {
    let Fixture = Fixture::New(false).await;
    Fixture.Backend.Hold.store(true, Ordering::SeqCst);
    let Session = Fixture.Session().await;
    Fixture.Start(&Session, "Port 7315 two-turn").await;
    tokio::time::timeout(Duration::from_secs(10), Fixture.Backend.Started.notified())
        .await
        .unwrap();
    Fixture
        .Host
        .DeleteMemorySource(
            &Fixture.Archive,
            "w",
            MemorySourceDelete {
                OperationId: "withdraw".into(),
                SourceId: "relay".into(),
                ExpectedRevision: 1,
            },
        )
        .await
        .unwrap();
    Fixture.Backend.Release.notify_one();
    let Snapshot = Fixture.Done(&Session).await;
    assert_eq!(
        Snapshot["Messages"].as_array().unwrap().last().unwrap()["Blocks"][0]["Text"],
        "absent"
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    assert!(
        !Evidence(&Requests[0])["Items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let After = Evidence(&Requests[1]);
    assert!(After["Items"].as_array().unwrap().is_empty());
    assert!(After["Withheld"].as_u64().unwrap() > 0);
    assert!(
        After["Context"]["Recalls"][0]["Selections"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(Requests);
    Fixture.Host.Stop().await;
}

async fn Failed(Host: &Host, Session: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Snapshot = Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                .await
                .unwrap();
            let Run = Snapshot["Runs"].as_array().unwrap().last().unwrap();
            assert_ne!(Run["State"], "Completed", "{Run}");
            if Run["State"] == "Failed" {
                break Run.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn UnavailableArchiveObeysExplicitErrorOrOmitWithoutFabricatingEvidence() {
    let Fixture = Fixture::New(false).await;
    let Build = Fixture
        .Host
        .InspectMemoryIndex(&Fixture.Archive, "w")
        .await
        .unwrap()
        .unwrap();
    Fixture
        .Host
        .Store
        .InvalidateMemoryIndex(Build.Snapshot.as_ref().unwrap())
        .await
        .unwrap();
    let Strict = Fixture.Session().await;
    Fixture.Start(&Strict, "Port 7315").await;
    let Error = Failed(&Fixture.Host, &Strict).await;
    assert_eq!(Error["Error"]["Code"], "Memory.IndexUnavailable");
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["SourceMemory"]["Bindings"]["Project"]["Recall"]["OnUnavailable"] = json!("Omit");
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    let Session = Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .Id;
    Fixture.Start(&Session, "Port 7315").await;
    Fixture.Done(&Session).await;
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 1);
    let Frame = Evidence(&Requests[0]);
    assert!(Frame["Items"].as_array().unwrap().is_empty());
    assert_eq!(Frame["Context"]["Recalls"][0]["State"], "Unavailable");
    assert_eq!(
        Frame["Context"]["Recalls"][0]["Reason"],
        "Memory.IndexUnavailable"
    );
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn RevokedAclDiscardsPreviouslySelectedContextBeforeNextTurn() {
    let Fixture = Fixture::New(false).await;
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["SourceMemory"]["Bindings"]["Project"]["Recall"]["OnUnavailable"] = json!("Omit");
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    let Session = Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .Id;
    Fixture.Backend.Hold.store(true, Ordering::SeqCst);
    Fixture.Start(&Session, "Port 7315 two-turn").await;
    tokio::time::timeout(Duration::from_secs(10), Fixture.Backend.Started.notified())
        .await
        .unwrap();
    let mut Archive = Fixture
        .Host
        .Config("MemoryArchives", "archive", 1)
        .await
        .unwrap();
    Archive["Revision"] = json!(2);
    Archive["WorkspaceIds"] = json!(["other"]);
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "MemoryArchives",
            1,
            Archive,
        )
        .await
        .unwrap();
    Fixture.Backend.Release.notify_one();
    Fixture.Done(&Session).await;
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    let After = Evidence(&Requests[1]);
    assert!(After["Items"].as_array().unwrap().is_empty());
    assert_eq!(After["Context"]["Recalls"][0]["State"], "Unavailable");
    assert!(After["Withheld"].as_u64().unwrap() > 0);
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn RequiredInputOverflowFailsBeforeAnyModelSampling() {
    let Fixture = Fixture::New(true).await;
    let mut Binding = Fixture.Host.Config("Bindings", "brain", 1).await.unwrap();
    Binding["Revision"] = json!(2);
    Binding["ContextTokens"] = json!(1024);
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            1,
            Binding,
        )
        .await
        .unwrap();
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    crate::ModelRoutes::Single(&Fixture.Host.Store, "brain", 2).await;
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    let Session = Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .Id;
    Fixture.Start(&Session, "Port 7315").await;
    let Error = Failed(&Fixture.Host, &Session).await;
    assert_eq!(Error["Error"]["Code"], "Model.ContextLimit");
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture.Host.Stop().await;
}
