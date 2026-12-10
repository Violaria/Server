#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
struct Backend {
    requests: Mutex<Vec<Value>>,
}
async fn chat(
    State(backend): State<Arc<Backend>>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let last = body["messages"].as_array().unwrap().last().unwrap();
    let text = last["content"].as_str().unwrap_or("");
    let calls = if last["role"] == "user" && text.starts_with("invoke ") {
        vec![
            (
                "skill",
                "Skill",
                json!({"skill":&text[7..],"args":"\"hello world\" tail"}),
            ),
            ("read", "Read", json!({"path":"missing.txt"})),
        ]
    } else if last["role"] == "user" && text.starts_with("Expanded:") {
        vec![("forbidden", "Exec", json!({"command":"whoami"}))]
    } else {
        vec![]
    };
    let delta = if calls.is_empty() {
        json!({"content":"done"})
    } else {
        json!({"tool_calls":calls.iter().enumerate().map(|(index,(id,name,args))|json!({"index":index,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}})).collect::<Vec<_>>()})
    };
    let finish = if calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":delta,"index":0,"finish_reason":null}]}),
            json!({"choices":[{"delta":{},"index":0,"finish_reason":finish}],"usage":{"completion_tokens":16}})
        ),
    )
}
struct Fixture {
    _dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new(approval: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(Backend {
            requests: Mutex::new(vec![]),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serverState = backend.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/chat/completions", post(chat))
                    .with_state(serverState),
            )
            .await
            .unwrap()
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"readDescription":"Read file","toolDescriptions":{"Skill":"Load a configured skill from this catalog."}})).unwrap();
        let host = Host::open(config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "skills",
                json!({"id":"review","revision":1,"description":"Review arguments","content":"Expanded: $file / $1 / ${ARMILLARY_SESSION_ID}","argumentNames":["file"]}),
            ),
            (
                "skills",
                json!({"id":"hidden","revision":1,"description":"Secret catalog text","content":"HIDDEN BODY","disableModelInvocation":true,"emptyArgumentsContent":"USAGE BODY"}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"skillBindings":{"review":{"id":"review","revision":1},"hidden":{"id":"hidden","revision":1}},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Skill","Read"],"requireApproval":if approval{vec!["Skill"]}else{vec![]}},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::ModelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
        Self {
            _dir: dir,
            host,
            backend,
            server,
        }
    }
    async fn session(&self) -> String {
        self.host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "agent".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .id
    }
    async fn run(&self, session: &str, text: &str) {
        self.host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                text,
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    input: text.into(),
                    attemptOf: None,
                    workflow: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
    }
    async fn wait(&self, session: &str, predicate: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let value = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                if predicate(&value) {
                    return value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn done(&self, session: &str) -> Value {
        self.wait(session, |value| {
            value["runs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|run| run["state"] == "completed")
        })
        .await
    }
}
#[tokio::test]
async fn pinnedSkillInjectionFollowsWholeBatchAndPreservesPermissions() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session().await;
    let before = fixture.host.store.sessionSnapshot(&session).await.unwrap();
    fixture
        .host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "skills",
            1,
            json!({"id":"review","revision":2,"description":"new","content":"NEW BODY"}),
        )
        .await
        .unwrap();
    fixture.run(&session, "invoke /review").await;
    let value = fixture.done(&session).await;
    assert_eq!(
        before,
        fixture.host.store.sessionSnapshot(&session).await.unwrap()
    );
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].to_string().contains("Secret catalog"));
    assert!(!requests[0].to_string().contains("HIDDEN BODY"));
    let msgs = requests[1]["messages"].as_array().unwrap();
    assert_eq!(
        msgs.iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "tool", "tool", "user"]
    );
    assert_eq!(
        msgs.last().unwrap()["content"],
        format!("Expanded: hello world / tail / {session}")
    );
    assert!(!msgs[2]["content"].as_str().unwrap().contains("Expanded:"));
    assert!(requests[2].to_string().contains("permission.denied"));
    let messages: Vec<Message> = serde_json::from_value(value["messages"].clone()).unwrap();
    let projected = ArmillaryCore::Skills::modelMessages(&messages);
    let injected: Vec<_> = projected
        .iter()
        .filter(|message| message.id.starts_with("skill:"))
        .collect();
    assert_eq!(injected.len(), 1);
    assert_eq!(
        injected[0].blocks[0].text.as_deref(),
        Some(format!("Expanded: hello world / tail / {session}").as_str())
    );
    let reloaded: Vec<Message> = serde_json::from_value(
        fixture
            .host
            .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()["messages"]
            .clone(),
    )
    .unwrap();
    assert_eq!(projected, ArmillaryCore::Skills::modelMessages(&reloaded));
    let results: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolResult.as_ref())
        .collect();
    let skill = results[0].skill.as_ref().unwrap();
    assert_eq!(skill.reference.revision, 1);
    assert_eq!(
        skill.sha256,
        ArmillaryCore::digest(skill.content.as_bytes())
    );
    assert_eq!(
        results
            .iter()
            .filter(|result| result.skill.is_some())
            .count(),
        1
    );
    assert!(
        messages
            .iter()
            .filter(|message| message.role == "user")
            .count()
            == 1
    );
    fixture.host.stop().await;
}
#[tokio::test]
async fn disabledOrUnboundAliasDoesNotInject() {
    let fixture = Fixture::new(false).await;
    for alias in ["hidden", "missing"] {
        let session = fixture.session().await;
        fixture.run(&session, &format!("invoke {alias}")).await;
        let value = fixture.done(&session).await;
        let text = value["messages"].to_string();
        assert!(text.contains("skill.notFound"));
        assert!(!text.contains("HIDDEN BODY"));
    }
    fixture.host.stop().await;
}
#[tokio::test]
async fn deniedSkillDoesNotExpandOrAddAModelTurn() {
    let fixture = Fixture::new(true).await;
    let session = fixture.session().await;
    fixture.run(&session, "invoke review").await;
    let value = fixture
        .wait(&session, |value| {
            value["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .any(|approval| approval["status"] == "pending")
        })
        .await;
    let id = value["approvals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|approval| approval["status"] == "pending")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    fixture
        .host
        .decideApproval(&ArmillaryHost::Caller::LocalOwner, id, "deny")
        .await
        .unwrap();
    let value = fixture.done(&session).await;
    assert!(!value["messages"].to_string().contains("Expanded:"));
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
    fixture.host.stop().await;
}
#[tokio::test]
async fn unsupportedFeaturesAndOversizedSnapshotAreRejected() {
    let fixture = Fixture::new(false).await;
    for body in [
        json!({"content":"!`pwd`"}),
        json!({"content":"${ARMILLARY_SKILL_DIR}"}),
        json!({"context":"fork"}),
        json!({"hooks":{}}),
        json!({"allowedTools":["Exec"]}),
    ] {
        let mut value =
            json!({"id":"unsupported","revision":1,"description":"unsupported","content":"body"});
        value
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        assert!(
            fixture
                .host
                .publishConfig(&ArmillaryHost::Caller::LocalOwner, "skills", 0, value)
                .await
                .is_err()
        );
    }
    let large =
        json!({"id":"large","revision":1,"description":"large","content":"x".repeat(32768)});
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "skills", 0, large)
        .await
        .unwrap();
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["id"] = json!("large");
    recipe["skillBindings"] = json!({"a":{"id":"large","revision":1},"b":{"id":"large","revision":1},"c":{"id":"large","revision":1},"d":{"id":"large","revision":1}});
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 0, recipe)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "large".into(),
                        revision: 1
                    }
                    .into(),
                    workspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "skill.snapshotLimit"
    );
    let session = fixture.session().await;
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(fixture._dir.path().join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Configs SET Body=json_set(Body,'$.content','tampered') WHERE Kind='skills' AND Id='review'").execute(&pool).await.unwrap();
    assert_eq!(
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "tamper",
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    input: "invoke review".into(),
                    attemptOf: None,
                    workflow: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "snapshot.mismatch"
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn skillsDoNotResetRunBudget() {
    let fixture = Fixture::new(false).await;
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["budget"]["maxTurns"] = json!(1);
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let session = fixture
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap()
        .id;
    fixture.run(&session, "invoke review").await;
    let value = fixture
        .wait(&session, |value| {
            value["runs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|run| run["state"] == "failed")
        })
        .await;
    assert!(value["runs"].to_string().contains("budget.turns"));
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    fixture.host.stop().await;
}

#[tokio::test]
async fn explicitInputIsAtomicPinnedAndDoesNotGrantTools() {
    let fixture = Fixture::new(true).await;
    let session = fixture.session().await;
    let before = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap();
    for (text, selector) in [("/missing x", "missing"), ("/review x", "hidden")] {
        let request = RunRequest {
            compactionWindow: None,
            controls: None,
            compaction: None,
            input: text.into(),
            skill: Some(SkillInvocation {
                skill: selector.into(),
                args: Some("x".into()),
            }),
            attemptOf: None,
            workflow: None,
            attachments: None,
        };
        assert!(
            fixture
                .host
                .startRun(&ArmillaryHost::Caller::LocalOwner, &session, text, request)
                .await
                .is_err()
        );
        assert_eq!(
            fixture
                .host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
                .await
                .unwrap(),
            before
        );
    }
    fixture
        .host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "skills",
            1,
            json!({"id":"review","revision":2,"description":"Changed","content":"NEW BODY"}),
        )
        .await
        .unwrap();
    let input = "/review \"hello world\" tail";
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        input: input.into(),
        skill: ParseSkillCommand(input),
        attemptOf: None,
        workflow: None,
        attachments: None,
    };
    let run = fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "explicit",
            request.clone(),
        )
        .await
        .unwrap();
    let value = fixture.done(&session).await;
    assert_eq!(run.skill, request.skill);
    assert_eq!(
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "explicit",
                request.clone()
            )
            .await
            .unwrap()
            .id,
        run.id
    );
    assert!(
        value["approvals"].as_array().unwrap().is_empty(),
        "user invocation is not a forged Skill call"
    );
    assert_eq!(value["messages"][0]["skill"]["reference"]["revision"], 1);
    assert_eq!(value["messages"][0]["blocks"][0]["text"], input);
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0]["messages"][1]["content"],
        format!("Expanded: hello world / tail / {session}")
    );
    assert!(requests[1].to_string().contains("permission.denied"));
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn userOnlySkillAndLiteralSlashAreDistinctAndEmptyBodyIsExternal() {
    let fixture = Fixture::new(false).await;
    for (input, selected, expected) in [
        ("/hidden", true, "USAGE BODY"),
        ("/hidden x", true, "HIDDEN BODY\n\nARGUMENTS: x"),
        ("/hidden", false, "/hidden"),
    ] {
        let session = fixture.session().await;
        let request = RunRequest {
            compactionWindow: None,
            controls: None,
            compaction: None,
            input: input.into(),
            skill: if selected {
                ParseSkillCommand(input)
            } else {
                None
            },
            workflow: None,
            attemptOf: None,
            attachments: None,
        };
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                &session,
                request,
            )
            .await
            .unwrap();
        let value = fixture.done(&session).await;
        let requests = fixture.backend.requests.lock().await;
        let messages = requests.last().unwrap()["messages"].as_array().unwrap();
        assert_eq!(messages.last().unwrap()["content"], expected);
        assert_eq!(value["messages"][0].get("skill").is_some(), selected);
    }
    fixture.host.stop().await;
}
