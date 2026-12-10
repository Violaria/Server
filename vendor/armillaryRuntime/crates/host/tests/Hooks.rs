//! Hooks of local plugins: what each decision does to a Run, what a failing
//! hook does, which tools and Workspaces a hook covers, and what is refused.
#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::digest;
use ArmillaryHost::{Caller, Fault, Host, HostConfig, HostExtensions};
use ArmillaryProtocol::*;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

const PROGRAM: &str = r#"
import json, os, sys
document = json.load(sys.stdin)
event = document['event']
answer = None
if event == 'preToolUse':
    path = document['call']['arguments']['path']
    assert document['scope'] == 'run' and document['executionId']
    if path == 'denied.txt':
        answer = {'decision': 'deny', 'message': 'Read input.txt instead.'}
    if path == 'asked.txt':
        answer = {'decision': 'ask', 'message': 'This file is watched.'}
    if path == 'broken.txt':
        sys.exit(1)
    if path == 'malformed.txt':
        answer = {'decision': 'feedback', 'message': 'Not for this event.'}
if event == 'postToolUse' and document['call']['arguments']['path'] == 'noisy.txt':
    assert 'noisy.txt' in os.listdir(document['workspace'])
    assert not document['result']['isError']
    answer = {'decision': 'feedback', 'message': 'Noted.'}
if event == 'stop' and document['text'] == 'again' and document['continuations'] < 2:
    answer = {'decision': 'continue', 'message': 'Go on.'}
if event == 'stop' and document['text'] == 'forever':
    answer = {'decision': 'continue', 'message': 'forever'}
if answer:
    print(json.dumps(answer))
"#;

/// Input `read <path>` asks for Read; another input is answered with itself;
/// after a tool result the answer is `done`.
async fn chat(Json(body): Json<Value>) -> impl IntoResponse {
    let last = body["messages"].as_array().unwrap().last().unwrap().clone();
    let text = last["content"].as_str().unwrap_or_default().to_owned();
    let (delta, finish) = match text.strip_prefix("read ") {
        Some(path) if last["role"] == "user" => (
            json!({"tool_calls":[{"index":0,"id":format!("read-{path}"),"type":"function","function":{"name":"Read","arguments":json!({"path":path}).to_string()}}]}),
            "tool_calls",
        ),
        _ => {
            let answer = match (last["role"].as_str(), text.as_str()) {
                (Some("tool"), _) => "done",
                (_, "Go on.") => "again",
                (_, text) => text,
            };
            (json!({ "content": answer }), "stop")
        }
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

struct Fixture {
    /// The plugin's programs; outside the Workspaces, which sandboxes hide.
    plugin: tempfile::TempDir,
    /// Outside /tmp, which a sandbox replaces with its own.
    root: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let fixture = Self {
            plugin: tempfile::tempdir().unwrap(),
            root: tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap(),
        };
        std::fs::write(fixture.plugin.path().join("guard.py"), PROGRAM).unwrap();
        for workspace in ["work", "other"] {
            let path = fixture.root.path().join(workspace);
            std::fs::create_dir(&path).unwrap();
            for name in ["input", "denied", "asked", "broken", "malformed", "noisy"] {
                std::fs::write(path.join(format!("{name}.txt")), "text").unwrap();
            }
        }
        fixture
    }
    fn hook(&self, id: &str, event: &str) -> Value {
        json!({"id":id,"event":event,"program":"/usr/bin/python3","arguments":["-I","guard.py"],"directory":self.plugin.path(),"files":{"guard.py":digest(PROGRAM.as_bytes())},"timeoutSeconds":3})
    }
    fn config(&self, hooks: Value) -> Value {
        let root = self.root.path();
        let launcher = json!({"path":"/usr/bin/bwrap","sha256":digest(&std::fs::read("/usr/bin/bwrap").unwrap())});
        let bash = json!({"path":"/usr/bin/bash","sha256":digest(&std::fs::read("/usr/bin/bash").unwrap())});
        json!({"dataDir":root.join("data"),"workspaces":{"work":root.join("work"),"other":root.join("other")},"readDescription":"Read text",
            "execution":{"driver":"bubblewrap","launcher":launcher,"programs":{"bash":bash},"description":"Execute","timeoutSeconds":20,"outputLimitBytes":4096},
            "localPlugins":[{"id":"guard","version":"3","grants":["work"],"hooks":hooks}]})
    }
    fn hooks(&self) -> Value {
        let mut before = self.hook("before", "preToolUse");
        before["tools"] = json!(["Re*"]);
        let mut elsewhere = self.hook("elsewhere", "preToolUse");
        // Fails on every document, but covers no tool the model calls.
        elsewhere["arguments"] = json!(["-I", "absent.py"]);
        elsewhere["tools"] = json!(["Exec"]);
        let mut after = self.hook("after", "postToolUse");
        after["workspace"] = json!("read");
        json!([
            before,
            elsewhere,
            after,
            self.hook("end", "stop"),
            self.hook("opened", "sessionStart")
        ])
    }
    async fn open(&self, config: Value) -> Result<Arc<Host>, Fault> {
        let config: HostConfig = serde_json::from_value(config)
            .map_err(|error| Fault::new("config.parse", error.to_string()))?;
        Host::open(config, HostExtensions::default()).await
    }
}

struct Running {
    host: Arc<Host>,
    server: tokio::task::JoinHandle<()>,
    _fixture: Fixture,
}
impl Running {
    async fn start() -> Self {
        let fixture = Fixture::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let router = Router::new().route("/v1/chat/completions", post(chat));
            axum::serve(listener, router).await.unwrap();
        });
        let host = fixture.open(fixture.config(fixture.hooks())).await.unwrap();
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
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":12,"maxOutputTokens":32768,"timeoutSeconds":60}}),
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
            host,
            server,
            _fixture: fixture,
        }
    }
    async fn session(&self, workspace: &str) -> String {
        let request = json!({"recipe":{"id":"agent","revision":1},"workspaceId":workspace});
        self.host
            .createSession(
                &Caller::LocalOwner,
                serde_json::from_value(request).unwrap(),
            )
            .await
            .unwrap()
            .id
    }
    async fn run(&self, session: &str, input: &str, state: RunState) -> String {
        let request = serde_json::from_value(json!({ "input": input })).unwrap();
        let run = self
            .host
            .startRun(&Caller::LocalOwner, session, input, request)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while self
                .host
                .run(&Caller::LocalOwner, &run.id)
                .await
                .unwrap()
                .state
                != state
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        run.id
    }
    async fn events(&self, session: &str, kind: &str) -> Vec<Value> {
        self.host
            .events(&Caller::LocalOwner, session, 0, 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.r#type == kind)
            .map(|event| event.payload)
            .collect()
    }
    async fn messages(&self, session: &str) -> Vec<Message> {
        let snapshot = self
            .host
            .snapshot(&Caller::LocalOwner, session)
            .await
            .unwrap();
        serde_json::from_value(snapshot["messages"].clone()).unwrap()
    }
    async fn stop(self) {
        self.host.stop().await;
        self.server.abort();
    }
}

#[tokio::test]
async fn aHookRefusesACallAndAFailingHookRefusesItToo() {
    let running = Running::start().await;
    let session = running.session("work").await;
    for (path, code, outcome) in [
        ("denied.txt", "hook.denied", "deny"),
        ("broken.txt", "hook.unavailable", "hook.failed"),
        ("malformed.txt", "hook.unavailable", "hook.invalidOutput"),
    ] {
        let run = running
            .run(&session, &format!("read {path}"), RunState::Completed)
            .await;
        let result = running.events(&session, "tool.result").await.pop().unwrap();
        assert_eq!(result["isError"], true);
        assert_eq!(result["content"]["error"]["code"], code, "{result}");
        let record = running
            .events(&session, "extension.hook")
            .await
            .pop()
            .unwrap();
        assert_eq!(record["hook"], "guard.before");
        assert_eq!(record["version"], "3");
        assert_eq!(record["outcome"], outcome);
        assert_eq!(record["executionId"], run);
    }
    // A hook without objection leaves the call alone and records nothing.
    let recorded = running.events(&session, "extension.hook").await.len();
    running
        .run(&session, "read input.txt", RunState::Completed)
        .await;
    let result = running.events(&session, "tool.result").await.pop().unwrap();
    assert_eq!(result["isError"], false);
    assert_eq!(
        running.events(&session, "extension.hook").await.len(),
        recorded
    );
    // The plugin has no grant for the other Workspace.
    let other = running.session("other").await;
    running
        .run(&other, "read denied.txt", RunState::Completed)
        .await;
    let result = running.events(&other, "tool.result").await.pop().unwrap();
    assert_eq!(result["isError"], false);
    assert!(running.events(&other, "extension.hook").await.is_empty());
    running.stop().await;
}

#[tokio::test]
async fn aHookAsksForAnApprovalTheRecipeDoesNotRequire() {
    let running = Running::start().await;
    let session = running.session("work").await;
    let run = running
        .run(&session, "read asked.txt", RunState::AwaitingPermission)
        .await;
    let snapshot = running
        .host
        .snapshot(&Caller::LocalOwner, &session)
        .await
        .unwrap();
    let approval = &snapshot["approvals"][0];
    assert_eq!(
        approval["hook"],
        json!({"hook":"guard.before","message":"This file is watched."})
    );
    let decided = running
        .host
        .decideApproval(
            &Caller::LocalOwner,
            approval["id"].as_str().unwrap(),
            "approve",
        )
        .await
        .unwrap();
    assert_eq!(decided.hook.unwrap().hook, "guard.before");
    tokio::time::timeout(Duration::from_secs(10), async {
        while running
            .host
            .run(&Caller::LocalOwner, &run)
            .await
            .unwrap()
            .state
            != RunState::Completed
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let result = running.events(&session, "tool.result").await.pop().unwrap();
    assert_eq!(result["isError"], false);
    running.stop().await;
}

#[tokio::test]
async fn hooksSpeakToTheModelAndGiveItMoreTurns() {
    let running = Running::start().await;
    let session = running.session("work").await;
    running
        .run(&session, "read noisy.txt", RunState::Completed)
        .await;
    let messages = running.messages(&session).await;
    let feedback = messages
        .iter()
        .position(|message| message.source.is_some())
        .unwrap();
    assert_eq!(messages[feedback - 1].role, "tool");
    assert_eq!(messages[feedback].role, "user");
    let source = messages[feedback].source.as_ref().unwrap();
    assert_eq!(
        (source.kind.as_str(), source.taskId.as_str()),
        ("hook", "guard.after")
    );
    assert_eq!(messages[feedback].blocks[0].text.as_deref(), Some("Noted."));

    for (input, continuations) in [("again", 2), ("forever", 8)] {
        let before = running.messages(&session).await.len();
        running.run(&session, input, RunState::Completed).await;
        let messages = running.messages(&session).await;
        let continued = messages[before..]
            .iter()
            .filter(|message| message.source.is_some())
            .count();
        assert_eq!(continued, continuations, "{input}");
        assert_eq!(messages.last().unwrap().role, "assistant");
    }
    running.stop().await;
}

#[tokio::test]
async fn sessionEventsAreRecordedAndTheListNamesEveryHook() {
    let running = Running::start().await;
    let session = running.session("work").await;
    let records = running.events(&session, "extension.hook").await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["event"], "sessionStart");
    assert_eq!(records[0]["outcome"], "completed");
    let list = running.host.hooks();
    ValidateDocument("HookList", &json!(list)).unwrap();
    let names: Vec<_> = list.items.iter().map(|view| view.hook.as_str()).collect();
    assert_eq!(
        names,
        [
            "guard.before",
            "guard.elsewhere",
            "guard.after",
            "guard.end",
            "guard.opened"
        ]
    );
    assert!(list.items[2].readsWorkspace);
    running.stop().await;
}

#[tokio::test]
async fn aHostRefusesHooksThatCannotRunAsConfigured() {
    let fixture = Fixture::new();
    let valid = fixture.hook("before", "preToolUse");
    let altered = |key: &str, value: Value| {
        let mut hook = valid.clone();
        hook[key] = value;
        json!([hook])
    };
    for hooks in [
        altered("workspace", json!("write")),
        altered("timeoutSeconds", json!(11)),
        altered("timeoutSeconds", json!(0)),
        altered("tools", json!([])),
        altered("tools", json!(["R*d"])),
        altered("id", json!("no spaces")),
        altered("files", json!({})),
        altered("files", json!({"guard.py":"0".repeat(64)})),
        altered("directory", json!(fixture.root.path().join("work"))),
        altered("network", json!(true)),
        altered("event", json!("beforeEverything")),
        json!([valid, valid]),
    ] {
        assert!(
            fixture.open(fixture.config(hooks.clone())).await.is_err(),
            "{hooks}"
        );
    }
    // Only tool events name tools.
    let mut stop = fixture.hook("end", "stop");
    stop["tools"] = json!(["Read"]);
    assert!(fixture.open(fixture.config(json!([stop]))).await.is_err());
    // A hook needs the sandbox the execution configuration provides.
    let mut config = fixture.config(json!([valid]));
    config.as_object_mut().unwrap().remove("execution");
    assert!(fixture.open(config).await.is_err());
    let host = fixture.open(fixture.config(json!([valid]))).await.unwrap();
    host.stop().await;
}
