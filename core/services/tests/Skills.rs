#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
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
    let Last = Body["messages"].as_array().unwrap().last().unwrap();
    let Text = Last["content"].as_str().unwrap_or("");
    let Calls = if Last["role"] == "user" && Text.starts_with("invoke ") {
        vec![
            (
                "skill",
                "Skill",
                json!({"Skill":&Text[7..],"Args":"\"hello world\" tail"}),
            ),
            ("Read", "Read", json!({"Path":"missing.txt"})),
        ]
    } else if Last["role"] == "user" && Text.starts_with("Expanded:") {
        vec![("Forbidden", "Exec", json!({"Command":"whoami"}))]
    } else {
        vec![]
    };
    let Delta = if Calls.is_empty() {
        json!({"content":"Done"})
    } else {
        json!({"tool_calls":Calls.iter().enumerate().map(|(Index,(Id,Name,Args))|json!({"index":Index,"id":Id,"type":"function","function":{"name":Name,"arguments":Args.to_string()}})).collect::<Vec<_>>()})
    };
    let Finish = if Calls.is_empty() {
        "stop"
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
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"ReadDescription":"Read file","ToolDescriptions":{"Skill":"Load a configured skill from this catalog."}})).unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Skills",
                json!({"Id":"Review","Revision":1,"Description":"Review arguments","Content":"Expanded: $file / $1 / ${ARMILLARY_SESSION_ID}","ArgumentNames":["file"]}),
            ),
            (
                "Skills",
                json!({"Id":"hidden","Revision":1,"Description":"Secret catalog text","Content":"HIDDEN BODY","DisableModelInvocation":true,"EmptyArgumentsContent":"USAGE BODY"}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"SkillBindings":{"review":{"Id":"Review"},"hidden":{"Id":"hidden"}},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Skill","Read"],"RequireApproval":if Approval{vec!["Skill"]}else{vec![]}},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":20}}),
            ),
        ] {
            if Kind == "Recipes" {
                crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
            }
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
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
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                Text,
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: Text.into(),
                    AttemptOf: None,
                    Driven: None,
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
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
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
async fn PinnedSkillInjectionFollowsWholeBatchAndPreservesPermissions() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session().await;
    let Before = Fixture.Host.Store.SessionSnapshot(&Session).await.unwrap();
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Skills",
            1,
            json!({"Id":"Review","Revision":2,"Description":"new","Content":"NEW BODY"}),
        )
        .await
        .unwrap();
    Fixture.Run(&Session, "invoke /review").await;
    let Value = Fixture.Done(&Session).await;
    assert_eq!(
        Before,
        Fixture.Host.Store.SessionSnapshot(&Session).await.unwrap()
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 3);
    assert!(!Requests[0].to_string().contains("Secret catalog"));
    assert!(!Requests[0].to_string().contains("HIDDEN BODY"));
    let Msgs = Requests[1]["messages"].as_array().unwrap();
    assert_eq!(
        Msgs.iter()
            .map(|Message| Message["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "tool", "tool", "user"]
    );
    assert_eq!(
        Msgs.last().unwrap()["content"],
        format!("Expanded: hello world / tail / {Session}")
    );
    assert!(!Msgs[2]["content"].as_str().unwrap().contains("Expanded:"));
    assert!(Requests[2].to_string().contains("Permission.Denied"));
    let Messages: Vec<Message> = serde_json::from_value(Value["Messages"].clone()).unwrap();
    let Projected = ArmillaryServerPorts::Skills::ModelMessages(&Messages);
    let Injected: Vec<_> = Projected
        .iter()
        .filter(|Message| Message.Id.starts_with("skill:"))
        .collect();
    assert_eq!(Injected.len(), 1);
    assert_eq!(
        Injected[0].Blocks[0].Text.as_deref(),
        Some(format!("Expanded: hello world / tail / {Session}").as_str())
    );
    let Reloaded: Vec<Message> = serde_json::from_value(
        Fixture
            .Host
            .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()["Messages"]
            .clone(),
    )
    .unwrap();
    assert_eq!(
        Projected,
        ArmillaryServerPorts::Skills::ModelMessages(&Reloaded)
    );
    let Results: Vec<_> = Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolResult.as_ref())
        .collect();
    let Skill = Results[0].Skill.as_ref().unwrap();
    assert_eq!(Skill.Reference.Revision, 1);
    assert_eq!(
        Skill.Sha256,
        ArmillaryServerPorts::Digest(Skill.Content.as_bytes())
    );
    assert_eq!(
        Results
            .iter()
            .filter(|Result| Result.Skill.is_some())
            .count(),
        1
    );
    assert!(
        Messages
            .iter()
            .filter(|Message| Message.Role == "User")
            .count()
            == 1
    );
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn DisabledOrUnboundAliasDoesNotInject() {
    let Fixture = Fixture::New(false).await;
    for Alias in ["hidden", "missing"] {
        let Session = Fixture.Session().await;
        Fixture.Run(&Session, &format!("invoke {Alias}")).await;
        let Value = Fixture.Done(&Session).await;
        let Text = Value["Messages"].to_string();
        assert!(Text.contains("Skill.NotFound"));
        assert!(!Text.contains("HIDDEN BODY"));
    }
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn DeniedSkillDoesNotExpandOrAddAModelTurn() {
    let Fixture = Fixture::New(true).await;
    let Session = Fixture.Session().await;
    Fixture.Run(&Session, "invoke review").await;
    let Value = Fixture
        .Wait(&Session, |Value| {
            Value["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .any(|Approval| Approval["Status"] == "Pending")
        })
        .await;
    let Id = Value["Approvals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Approval| Approval["Status"] == "Pending")
        .unwrap()["Id"]
        .as_str()
        .unwrap();
    Fixture
        .Host
        .DecideApproval(&ArmillaryServerCore::Caller::LocalOwner, Id, "Deny")
        .await
        .unwrap();
    let Value = Fixture.Done(&Session).await;
    assert!(!Value["Messages"].to_string().contains("Expanded:"));
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn UnsupportedFeaturesAndOversizedSnapshotAreRejected() {
    let Fixture = Fixture::New(false).await;
    for Body in [
        json!({"Content":"!`pwd`"}),
        json!({"Content":"${ARMILLARY_SKILL_DIR}"}),
        json!({"Context":"Fork"}),
        json!({"Hooks":{}}),
        json!({"AllowedTools":["Exec"]}),
    ] {
        let mut Value =
            json!({"Id":"Unsupported","Revision":1,"Description":"Unsupported","Content":"body"});
        Value
            .as_object_mut()
            .unwrap()
            .extend(Body.as_object().unwrap().clone());
        assert!(
            Fixture
                .Host
                .PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Skills", 0, Value)
                .await
                .is_err()
        );
    }
    let Large =
        json!({"Id":"large","Revision":1,"Description":"large","Content":"x".repeat(32768)});
    Fixture
        .Host
        .PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Skills", 0, Large)
        .await
        .unwrap();
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Id"] = json!("large");
    Recipe["SkillBindings"] =
        json!({"a":{"Id":"large"},"b":{"Id":"large"},"c":{"Id":"large"},"d":{"Id":"large"}});
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            0,
            Recipe,
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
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
                        Id: "large".into(),
                        Revision: 1
                    }
                    .into(),
                    WorkspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Skill.SnapshotLimit"
    );
    let Session = Fixture.Session().await;
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Fixture._Dir.path().join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Configs SET Body=json_set(Body,'$.Content','tampered') WHERE Kind='Skills' AND Id='Review'").execute(&Pool).await.unwrap();
    assert_eq!(
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "tamper",
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: "invoke review".into(),
                    AttemptOf: None,
                    Driven: None,
                    Workflow: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Snapshot.Mismatch"
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn SkillsDoNotResetRunBudget() {
    let Fixture = Fixture::New(false).await;
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Budget"]["MaxTurns"] = json!(1);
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
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap()
        .Id;
    Fixture.Run(&Session, "invoke review").await;
    let Value = Fixture
        .Wait(&Session, |Value| {
            Value["Runs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|Run| Run["State"] == "Failed")
        })
        .await;
    assert!(Value["Runs"].to_string().contains("Budget.Turns"));
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ExplicitInputIsAtomicPinnedAndDoesNotGrantTools() {
    let Fixture = Fixture::New(true).await;
    let Session = Fixture.Session().await;
    let Before = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap();
    for (Text, Selector) in [("/missing x", "missing"), ("/review x", "hidden")] {
        let Request = RunRequest {
            TimeZone: None,
            CompactionWindow: None,
            Controls: None,
            Compaction: None,
            Input: Text.into(),
            Skill: Some(SkillInvocation {
                Skill: Selector.into(),
                Args: Some("x".into()),
            }),
            AttemptOf: None,
            Driven: None,
            Workflow: None,
            Attachments: None,
        };
        assert!(
            Fixture
                .Host
                .StartRun(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Session,
                    Text,
                    Request
                )
                .await
                .is_err()
        );
        assert_eq!(
            Fixture
                .Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
                .await
                .unwrap(),
            Before
        );
    }
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Skills",
            1,
            json!({"Id":"Review","Revision":2,"Description":"Changed","Content":"NEW BODY"}),
        )
        .await
        .unwrap();
    let Input = "/review \"hello world\" tail";
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Input: Input.into(),
        Skill: ParseSkillCommand(Input),
        AttemptOf: None,
        Driven: None,
        Workflow: None,
        Attachments: None,
    };
    let Run = Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "explicit",
            Request.clone(),
        )
        .await
        .unwrap();
    let Value = Fixture.Done(&Session).await;
    assert_eq!(Run.Skill, Request.Skill);
    assert_eq!(
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "explicit",
                Request.clone()
            )
            .await
            .unwrap()
            .Id,
        Run.Id
    );
    assert!(
        Value["Approvals"].as_array().unwrap().is_empty(),
        "user invocation is not a forged Skill call"
    );
    assert_eq!(Value["Messages"][0]["Skill"]["Reference"]["Revision"], 1);
    assert_eq!(Value["Messages"][0]["Blocks"][0]["Text"], Input);
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    assert_eq!(
        Requests[0]["messages"][1]["content"],
        format!("Expanded: hello world / tail / {Session}")
    );
    assert!(Requests[1].to_string().contains("Permission.Denied"));
    drop(Requests);
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn UserOnlySkillAndLiteralSlashAreDistinctAndEmptyBodyIsExternal() {
    let Fixture = Fixture::New(false).await;
    for (Input, Selected, Expected) in [
        ("/hidden", true, "USAGE BODY"),
        ("/hidden x", true, "HIDDEN BODY\n\nARGUMENTS: x"),
        ("/hidden", false, "/hidden"),
    ] {
        let Session = Fixture.Session().await;
        let Request = RunRequest {
            TimeZone: None,
            CompactionWindow: None,
            Controls: None,
            Compaction: None,
            Input: Input.into(),
            Skill: if Selected {
                ParseSkillCommand(Input)
            } else {
                None
            },
            Workflow: None,
            AttemptOf: None,
            Driven: None,
            Attachments: None,
        };
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Session,
                Request,
            )
            .await
            .unwrap();
        let Value = Fixture.Done(&Session).await;
        let Requests = Fixture.Backend.Requests.lock().await;
        let Messages = Requests.last().unwrap()["messages"].as_array().unwrap();
        assert_eq!(Messages.last().unwrap()["content"], Expected);
        assert_eq!(Value["Messages"][0].get("Skill").is_some(), Selected);
    }
    Fixture.Host.Stop().await;
}
