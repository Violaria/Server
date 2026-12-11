#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
struct Backend {
    Requests: Mutex<Vec<Value>>,
}
async fn Chat(
    State(Backend): State<Arc<Backend>>,
    Json(Body): Json<Value>,
) -> impl axum::response::IntoResponse {
    Backend.Requests.lock().await.push(Body.clone());
    let Last = Body["Messages"].as_array().unwrap().last().unwrap();
    let Text = Last["Content"].as_str().unwrap_or("");
    let Calls = if Last["Role"] == "User" && Text == "save" {
        vec![
            (
                "Index",
                "MemoryWrite",
                json!({"Memory":"Project","Path":"MEMORY.md","ExpectedRevision":0,"Content":"Project preferences: read preferences.md"}),
            ),
            (
                "topic",
                "MemoryWrite",
                json!({"Memory":"Project","Path":"preferences.md","ExpectedRevision":0,"Content":"Clock color is celadon."}),
            ),
        ]
    } else if Last["Role"] == "User" && Text == "recall" {
        vec![(
            "Read",
            "MemoryRead",
            json!({"Memory":"Project","Path":"preferences.md"}),
        )]
    } else {
        vec![]
    };
    let Delta = if Calls.is_empty() {
        json!({"Content":"Done"})
    } else {
        json!({"tool_calls":Calls.iter().enumerate().map(|(Index,(Id,Name,Args))|json!({"Index":Index,"Id":Id,"type":"function","function":{"Name":Name,"Arguments":Args.to_string()}})).collect::<Vec<_>>()})
    };
    let Finish = if Calls.is_empty() {
        "Stop"
    } else {
        "tool_calls"
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":Delta,"index":0,"finish_reason":null}]}),
            json!({"choices":[{"delta":{},"index":0,"finish_reason":Finish}],"usage":{"completion_tokens":16}})
        ),
    )
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    Server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Server.abort();
    }
}
impl Fixture {
    async fn New(Approval: bool) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Backend = Arc::new(Backend {
            Requests: Mutex::new(vec![]),
        });
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let ServerState = Backend.clone();
        let Server = tokio::spawn(async move {
            axum::serve(
                Listener,
                Router::new()
                    .route("/v1/chat/completions", post(Chat))
                    .with_state(ServerState),
            )
            .await
            .unwrap()
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"readDescription":"Read file","toolDescriptions":{"MemoryRead":"Read an explicitly bound Markdown memory document.","MemoryWrite":"Conditionally save a memory document."}})).unwrap();
        let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":2,"Parameters":{"contextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local","Revision":1},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "MemorySpaces",
                json!({"Id":"notes","Revision":1,"Store":"SqliteMemory","Retriever":"TextMemory","Namespace":"Project","WorkspaceIds":["work"],"MaxDocumentBytes":131072,"MaxTotalBytes":16777216,"MaxDocuments":1024}),
            ),
            (
                "Prompts",
                json!({"Id":"memory","Revision":1,"Content":"External memory behavior. Verify source documents before answering.","Variables":[]}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain","Revision":1},"Prompts":{"System":{"Mode":"None"},"Memory":{"Mode":"Reference","Reference":{"Id":"memory","Revision":1}}},"Memory":{"Bindings":{"Project":{"Space":{"Id":"notes","Revision":1},"Writable":true}},"IndexMaxLines":200,"IndexMaxBytes":25000},"Permissions":{"AllowedTools":["MemoryRead","MemoryWrite"],"RequireApproval":if Approval{vec!["MemoryWrite"]}else{vec![]}},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":20}}),
            ),
        ] {
            if Kind == "Recipes" {
                crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
            }
            Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, Kind, 0, Body)
                .await
                .unwrap();
        }
        Self {
            _Dir: Dir,
            Host,
            Backend,
            Server,
        }
    }
    async fn Session(&self) -> String {
        self.Host
            .CreateSession(
                &ArmillaryHost::Caller::LocalOwner,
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
                    WorkspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }
    async fn Run(&self, Session: &str, Text: &str) {
        self.Host
            .StartRun(
                &ArmillaryHost::Caller::LocalOwner,
                Session,
                Text,
                RunRequest {
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: Text.into(),
                    AttemptOf: None,
                    Workflow: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
    }
    async fn Wait(&self, Session: &str, Predicate: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let Value = self
                    .Host
                    .Snapshot(&ArmillaryHost::Caller::LocalOwner, Session)
                    .await
                    .unwrap();
                if Predicate(&Value) {
                    return Value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Done(&self, Session: &str) -> Value {
        self.Wait(Session, |Value| {
            Value["Runs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|Run| Run["State"] == "Completed")
        })
        .await
    }
}

#[tokio::test]
async fn NewSessionLoadsPersistedIndexAndReadsTopicWithoutOldChat() {
    let Fixture = Fixture::New(false).await;
    let SaveSession = Fixture.Session().await;
    Fixture.Run(&SaveSession, "save").await;
    let Saved = Fixture.Done(&SaveSession).await;
    assert_eq!(Saved["MemoryContext"]["Indexes"][0]["Exists"], false);
    let RecallSession = Fixture.Session().await;
    Fixture.Run(&RecallSession, "recall").await;
    let Recalled = Fixture.Done(&RecallSession).await;
    assert_eq!(Recalled["MemoryContext"]["Indexes"][0]["Revision"], 1);
    assert_eq!(Recalled["MemoryContext"]["SessionId"], RecallSession);
    let Requests = Fixture.Backend.Requests.lock().await;
    let Body = Requests
        .iter()
        .find(|Request| {
            Request["Messages"].as_array().unwrap().last().unwrap()["Content"] == "recall"
        })
        .unwrap();
    assert!(
        Body["Messages"][0]["Content"]
            .as_str()
            .unwrap()
            .contains("External memory behavior")
    );
    let Loaded: Value =
        serde_json::from_str(Body["Messages"][1]["Content"].as_str().unwrap()).unwrap();
    assert_eq!(
        Loaded["MemoryContext"],
        json!({"SessionId":RecallSession,"Indexes":Recalled["MemoryContext"]["Indexes"]})
    );
    assert_eq!(Body["Messages"].as_array().unwrap().len(), 3);
    assert!(Recalled["Messages"].to_string().contains("celadon"));
    let Results: Vec<_> = Recalled["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|Message| Message["Blocks"].as_array().unwrap())
        .filter_map(|Block| Block.get("ToolResult"))
        .collect();
    assert_eq!(
        Results[0]["Content"]["Document"]["Source"]["SessionId"],
        SaveSession
    );
    assert_eq!(Results[0]["IsError"], false);
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn SecondRunRepeatsTheFirstRequestBeforeItsRecallFrame() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session().await;
    let Completed = |Count: usize| {
        move |Value: &Value| {
            Value["Runs"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|Run| Run["State"] == "Completed")
                .count()
                == Count
        }
    };
    Fixture.Run(&Session, "first question").await;
    Fixture.Wait(&Session, Completed(1)).await;
    Fixture.Run(&Session, "second question").await;
    Fixture.Wait(&Session, Completed(2)).await;
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    let Frame = |Body: &Value| {
        Body["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .position(|Message| {
                Message["Content"]
                    .as_str()
                    .is_some_and(|Text| Text.starts_with("{\"memoryContext\""))
            })
            .unwrap()
    };
    let (First, Second) = (&Requests[0], &Requests[1]);
    let (At, Later) = (Frame(First), Frame(Second));
    // Each Run's frame goes right before its first message; the earlier Run keeps its place.
    assert_eq!(First["Messages"][At + 1]["Content"], "first question");
    assert_eq!(Second["Messages"][Later + 1]["Content"], "second question");
    assert_eq!(Second["Messages"][At]["Content"], "first question");
    assert_eq!(First["Messages"][At], Second["Messages"][Later]);
    let Cut = |Body: &Value, End: usize| {
        let mut Body = Body.clone();
        Body["Messages"] = json!(Body["Messages"].as_array().unwrap()[..End].to_vec());
        serde_json::to_vec(&Body).unwrap()
    };
    assert_eq!(Cut(First, At), Cut(Second, At));
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn UnknownProviderAndDisallowedWorkspaceFailBeforeInference() {
    let Fixture = Fixture::New(false).await;
    let mut Space = Fixture
        .Host
        .Config("MemorySpaces", "notes", 1)
        .await
        .unwrap();
    Space["Id"] = json!("bad");
    Space["Store"] = json!("missing");
    assert_eq!(
        Fixture
            .Host
            .PublishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "MemorySpaces",
                0,
                Space.clone()
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.Store"
    );
    Space["Store"] = json!("SqliteMemory");
    Space["WorkspaceIds"] = json!(["other"]);
    Fixture
        .Host
        .PublishConfig(&ArmillaryHost::Caller::LocalOwner, "MemorySpaces", 0, Space)
        .await
        .unwrap();
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Id"] = json!("bad");
    Recipe["Memory"]["Bindings"]["Project"]["Space"]["Id"] = json!("bad");
    Fixture
        .Host
        .PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes", 0, Recipe)
        .await
        .unwrap();
    let Request = SessionCreate {
        Anonymous: None,
        ApprovalMode: None,
        Worktree: None,
        Model: None,
        Controls: None,
        Recipe: VersionRef {
            Id: "bad".into(),
            Revision: 1,
        }
        .into(),
        WorkspaceId: "work".into(),
    };
    assert_eq!(
        Fixture
            .Host
            .CreateSession(&ArmillaryHost::Caller::LocalOwner, Request)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture.Host.Stop().await;
}
