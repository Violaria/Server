//! Hooks of local plugins: what each decision does to a Run, what a failing
//! hook does, which tools and Workspaces a hook covers, and what is refused.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Fault, Host, HostConfig, HostExtensions};
use ArmillaryServerPorts::Digest;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

const Program: &str = r#"
import json, os, sys
document = json.load(sys.stdin)
event = document['Event']
answer = None
if event == 'PreToolUse':
    path = document['Call']['Arguments']['Path']
    assert document['Scope'] == 'Run' and document['ExecutionId']
    if path == 'denied.txt':
        answer = {'Decision': 'Deny', 'Message': 'Read input.txt instead.'}
    if path == 'asked.txt':
        answer = {'Decision': 'Ask', 'Message': 'This file is watched.'}
    if path == 'broken.txt':
        sys.exit(1)
    if path == 'malformed.txt':
        answer = {'Decision': 'Feedback', 'Message': 'Not for this event.'}
if event == 'PostToolUse' and document['Call']['Arguments']['Path'] == 'noisy.txt':
    assert 'noisy.txt' in os.listdir(document['Workspace'])
    assert not document['Result']['IsError']
    answer = {'Decision': 'Feedback', 'Message': 'Noted.'}
if event == 'Stop' and document['Text'] == 'again' and document['Continuations'] < 2:
    answer = {'Decision': 'Continue', 'Message': 'Go on.'}
if event == 'Stop' and document['Text'] == 'forever':
    answer = {'Decision': 'Continue', 'Message': 'forever'}
if answer:
    print(json.dumps(answer))
"#;

/// Input `read <path>` asks for Read; another input is answered with itself;
/// after a tool result the answer is `done`.
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let Last = Body["messages"].as_array().unwrap().last().unwrap().clone();
    let Text = Last["content"].as_str().unwrap_or_default().to_owned();
    let (Delta, Finish) = match Text.strip_prefix("read ") {
        Some(Path) if Last["role"] == "user" => (
            json!({"tool_calls":[{"index":0,"id":format!("read-{Path}"),"type":"function","function":{"name":"Read","arguments":json!({"Path":Path}).to_string()}}]}),
            "tool_calls",
        ),
        _ => {
            let Answer = match (Last["role"].as_str(), Text.as_str()) {
                (Some("tool"), _) => "Done",
                (_, "Go on.") => "again",
                (_, Text) => Text,
            };
            (json!({ "content": Answer }), "stop")
        }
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

struct Fixture {
    /// The plugin's programs; outside the Workspaces, which sandboxes hide.
    Plugin: tempfile::TempDir,
    /// Outside /tmp, which a sandbox replaces with its own.
    Root: tempfile::TempDir,
}
impl Fixture {
    fn New() -> Self {
        let Fixture = Self {
            Plugin: tempfile::tempdir().unwrap(),
            Root: tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap(),
        };
        std::fs::write(Fixture.Plugin.path().join("guard.py"), Program).unwrap();
        for Workspace in ["work", "other"] {
            let Path = Fixture.Root.path().join(Workspace);
            std::fs::create_dir(&Path).unwrap();
            for Name in ["input", "denied", "asked", "broken", "malformed", "noisy"] {
                std::fs::write(Path.join(format!("{Name}.txt")), "text").unwrap();
            }
        }
        Fixture
    }
    fn Hook(&self, Id: &str, Event: &str) -> Value {
        json!({"Id":Id,"Event":Event,"Program":"/usr/bin/python3","Arguments":["-I","guard.py"],"Directory":self.Plugin.path(),"Files":{"guard.py":Digest(Program.as_bytes())},"TimeoutSeconds":3})
    }
    fn Config(&self, Hooks: Value) -> Value {
        let Root = self.Root.path();
        let Launcher = json!({"Path":"/usr/bin/bwrap","Sha256":Digest(&std::fs::read("/usr/bin/bwrap").unwrap())});
        let Bash = json!({"Path":"/usr/bin/bash","Sha256":Digest(&std::fs::read("/usr/bin/bash").unwrap())});
        json!({"DataDir":Root.join("data"),"Workspaces":{"work":Root.join("work"),"other":Root.join("other")},"ReadDescription":"Read text",
            "Execution":{"Driver":"Bubblewrap","Launcher":Launcher,"Programs":{"bash":Bash},"Description":"Execute","TimeoutSeconds":20,"OutputLimitBytes":4096},
            "LocalPlugins":[{"Id":"guard","Version":"3","Grants":["work"],"Hooks":Hooks}]})
    }
    fn Hooks(&self) -> Value {
        let mut Before = self.Hook("before", "PreToolUse");
        Before["Tools"] = json!(["Re*"]);
        let mut Elsewhere = self.Hook("elsewhere", "PreToolUse");
        // Fails on every document, but covers no tool the model calls.
        Elsewhere["Arguments"] = json!(["-I", "absent.py"]);
        Elsewhere["Tools"] = json!(["Exec"]);
        let mut After = self.Hook("after", "PostToolUse");
        After["Workspace"] = json!("Read");
        json!([
            Before,
            Elsewhere,
            After,
            self.Hook("end", "Stop"),
            self.Hook("opened", "SessionStart")
        ])
    }
    async fn Open(&self, Config: Value) -> Result<Arc<Host>, Fault> {
        let Config: HostConfig = serde_json::from_value(Config)
            .map_err(|Error| Fault::New("Config.Parse", Error.to_string()))?;
        Host::Open(
            Config,
            HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
    }
}

struct Running {
    Host: Arc<Host>,
    Server: tokio::task::JoinHandle<()>,
    _Fixture: Fixture,
}
impl Running {
    async fn Start() -> Self {
        let Fixture = Fixture::New();
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Server = tokio::spawn(async move {
            let Router = Router::new().route("/v1/chat/completions", post(Chat));
            axum::serve(Listener, Router).await.unwrap();
        });
        let Host = Fixture.Open(Fixture.Config(Fixture.Hooks())).await.unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":12,"MaxOutputTokens":32768,"TimeoutSeconds":60}}),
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
            Host,
            Server,
            _Fixture: Fixture,
        }
    }
    async fn Session(&self, Workspace: &str) -> String {
        let Request = json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":Workspace});
        self.Host
            .CreateSession(
                &Caller::LocalOwner,
                serde_json::from_value(Request).unwrap(),
            )
            .await
            .unwrap()
            .Id
    }
    async fn Run(&self, Session: &str, Input: &str, State: RunState) -> String {
        self.RunKeyed(Session, Input, Input, State).await
    }
    /// Starts a Run under its own idempotency key, so the same input runs again.
    async fn RunKeyed(&self, Session: &str, Key: &str, Input: &str, State: RunState) -> String {
        let Request = serde_json::from_value(json!({ "Input": Input })).unwrap();
        let Run = self
            .Host
            .StartRun(&Caller::LocalOwner, Session, Key, Request)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while self
                .Host
                .Run(&Caller::LocalOwner, &Run.Id)
                .await
                .unwrap()
                .State
                != State
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        Run.Id
    }
    async fn Events(&self, Session: &str, Kind: &str) -> Vec<Value> {
        self.Host
            .Events(&Caller::LocalOwner, Session, 0, 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|Event| Event.Type == Kind)
            .map(|Event| Event.Payload)
            .collect()
    }
    async fn Messages(&self, Session: &str) -> Vec<Message> {
        let Snapshot = self
            .Host
            .Snapshot(&Caller::LocalOwner, Session)
            .await
            .unwrap();
        serde_json::from_value(Snapshot["Messages"].clone()).unwrap()
    }
    async fn Stop(self) {
        self.Host.Stop().await;
        self.Server.abort();
    }
}

#[tokio::test]
async fn AHookRefusesACallAndAFailingHookRefusesItToo() {
    let Running = Running::Start().await;
    let Session = Running.Session("work").await;
    for (Path, Code, Outcome) in [
        ("denied.txt", "Hook.Denied", "Deny"),
        ("broken.txt", "Hook.Unavailable", "Hook.Failed"),
        ("malformed.txt", "Hook.Unavailable", "Hook.InvalidOutput"),
    ] {
        let Run = Running
            .Run(&Session, &format!("read {Path}"), RunState::Completed)
            .await;
        let Result = Running.Events(&Session, "Tool.Result").await.pop().unwrap();
        assert_eq!(Result["IsError"], true);
        assert_eq!(Result["Content"]["Error"]["Code"], Code, "{Result}");
        let Record = Running
            .Events(&Session, "Extension.Hook")
            .await
            .pop()
            .unwrap();
        assert_eq!(Record["Hook"], "guard.before");
        assert_eq!(Record["Version"], "3");
        assert_eq!(Record["Outcome"], Outcome);
        assert_eq!(Record["ExecutionId"], Run);
    }
    // A hook without objection leaves the call alone and records nothing.
    let Recorded = Running.Events(&Session, "Extension.Hook").await.len();
    Running
        .Run(&Session, "read input.txt", RunState::Completed)
        .await;
    let Result = Running.Events(&Session, "Tool.Result").await.pop().unwrap();
    assert_eq!(Result["IsError"], false);
    assert_eq!(
        Running.Events(&Session, "Extension.Hook").await.len(),
        Recorded
    );
    // The plugin has no grant for the other Workspace.
    let Other = Running.Session("other").await;
    Running
        .Run(&Other, "read denied.txt", RunState::Completed)
        .await;
    let Result = Running.Events(&Other, "Tool.Result").await.pop().unwrap();
    assert_eq!(Result["IsError"], false);
    assert!(Running.Events(&Other, "Extension.Hook").await.is_empty());
    Running.Stop().await;
}

#[tokio::test]
async fn AHookAsksForAnApprovalTheRecipeDoesNotRequire() {
    let Running = Running::Start().await;
    let Session = Running.Session("work").await;
    let Run = Running
        .Run(&Session, "read asked.txt", RunState::AwaitingPermission)
        .await;
    let Snapshot = Running
        .Host
        .Snapshot(&Caller::LocalOwner, &Session)
        .await
        .unwrap();
    let Approval = &Snapshot["Approvals"][0];
    assert_eq!(
        Approval["Hook"],
        json!({"Hook":"guard.before","Message":"This file is watched."})
    );
    let Decided = Running
        .Host
        .DecideApproval(
            &Caller::LocalOwner,
            Approval["Id"].as_str().unwrap(),
            "Approve",
        )
        .await
        .unwrap();
    assert_eq!(Decided.Hook.unwrap().Hook, "guard.before");
    tokio::time::timeout(Duration::from_secs(10), async {
        while Running
            .Host
            .Run(&Caller::LocalOwner, &Run)
            .await
            .unwrap()
            .State
            != RunState::Completed
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let Result = Running.Events(&Session, "Tool.Result").await.pop().unwrap();
    assert_eq!(Result["IsError"], false);
    Running.Stop().await;
}

#[tokio::test]
async fn HooksSpeakToTheModelAndGiveItMoreTurns() {
    let Running = Running::Start().await;
    let Session = Running.Session("work").await;
    Running
        .Run(&Session, "read noisy.txt", RunState::Completed)
        .await;
    let Messages = Running.Messages(&Session).await;
    let Feedback = Messages
        .iter()
        .position(|Message| Message.Source.is_some())
        .unwrap();
    assert_eq!(Messages[Feedback - 1].Role, "Tool");
    assert_eq!(Messages[Feedback].Role, "User");
    let Source = Messages[Feedback].Source.as_ref().unwrap();
    assert_eq!(
        (Source.Kind.as_str(), Source.TaskId.as_str()),
        ("Hook", "guard.after")
    );
    assert_eq!(Messages[Feedback].Blocks[0].Text.as_deref(), Some("Noted."));

    for (Input, Continuations) in [("again", 2), ("forever", 8)] {
        let Before = Running.Messages(&Session).await.len();
        Running.Run(&Session, Input, RunState::Completed).await;
        let Messages = Running.Messages(&Session).await;
        let Continued = Messages[Before..]
            .iter()
            .filter(|Message| Message.Source.is_some())
            .count();
        assert_eq!(Continued, Continuations, "{Input}");
        assert_eq!(Messages.last().unwrap().Role, "Assistant");
    }
    Running.Stop().await;
}

#[tokio::test]
async fn SessionEventsAreRecordedAndTheListNamesEveryHook() {
    let Running = Running::Start().await;
    let Session = Running.Session("work").await;
    let Records = Running.Events(&Session, "Extension.Hook").await;
    assert_eq!(Records.len(), 1);
    assert_eq!(Records[0]["Event"], "SessionStart");
    assert_eq!(Records[0]["Outcome"], "Completed");
    let List = Running.Host.Hooks();
    ValidateDocument("HookList", &json!(List)).unwrap();
    let Names: Vec<_> = List.Items.iter().map(|View| View.Hook.as_str()).collect();
    assert_eq!(
        Names,
        [
            "guard.before",
            "guard.elsewhere",
            "guard.after",
            "guard.end",
            "guard.opened"
        ]
    );
    assert!(List.Items[2].ReadsWorkspace);
    Running.Stop().await;
}

#[tokio::test]
async fn AHostRefusesHooksThatCannotRunAsConfigured() {
    let Fixture = Fixture::New();
    let Valid = Fixture.Hook("before", "PreToolUse");
    let Altered = |Key: &str, Value: Value| {
        let mut Hook = Valid.clone();
        Hook[Key] = Value;
        json!([Hook])
    };
    for Hooks in [
        Altered("Workspace", json!("Write")),
        Altered("TimeoutSeconds", json!(11)),
        Altered("TimeoutSeconds", json!(0)),
        Altered("Tools", json!([])),
        Altered("Tools", json!(["R*d"])),
        Altered("Id", json!("no spaces")),
        Altered("Files", json!({})),
        Altered("Files", json!({"guard.py":"0".repeat(64)})),
        Altered("Directory", json!(Fixture.Root.path().join("work"))),
        Altered("Network", json!(true)),
        Altered("Event", json!("BeforeEverything")),
        json!([Valid, Valid]),
    ] {
        assert!(
            Fixture.Open(Fixture.Config(Hooks.clone())).await.is_err(),
            "{Hooks}"
        );
    }
    // Only tool events name tools.
    let mut Stop = Fixture.Hook("end", "Stop");
    Stop["Tools"] = json!(["Read"]);
    assert!(Fixture.Open(Fixture.Config(json!([Stop]))).await.is_err());
    // A hook needs the sandbox the execution configuration provides.
    let mut Config = Fixture.Config(json!([Valid]));
    Config.as_object_mut().unwrap().remove("Execution");
    assert!(Fixture.Open(Config).await.is_err());
    let Host = Fixture.Open(Fixture.Config(json!([Valid]))).await.unwrap();
    Host.Stop().await;
}

#[tokio::test]
async fn APublishedHookRunsAtOnceAndEndsWithItsDeletion() {
    let Running = Running::Start().await;
    let Session = Running.Session("work").await;
    // Reads the Workspace, so it also shows that the script sees it.
    let Source = r#"
import json, os, sys
document = json.load(sys.stdin)
if 'input.txt' in os.listdir(document['Workspace']):
    print(json.dumps({'Decision': 'Deny', 'Message': document['Hook']}))
"#;
    let Definition = |Revision: u64, Enabled: bool| json!({"Id":"Guard","Revision":Revision,"Enabled":Enabled,"Event":"PreToolUse","Tools":["Read"],"Script":{"Language":"Python","Source":Source},"ReadsWorkspace":true,"TimeoutSeconds":5});
    let Publish = async |Expected: u64, Body: Value| {
        Running
            .Host
            .PublishConfig(&Caller::LocalOwner, "Hooks", Expected, Body)
            .await
    };
    let Attempts = std::sync::atomic::AtomicU32::new(0);
    let Refused = async || {
        let Key = format!(
            "read {}",
            Attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        Running
            .RunKeyed(&Session, &Key, "read input.txt", RunState::Completed)
            .await;
        let Result = Running.Events(&Session, "Tool.Result").await.pop().unwrap();
        Result["IsError"] == true
    };
    assert!(!Refused().await);
    Publish(0, Definition(1, true)).await.unwrap();
    assert!(Refused().await);
    let Record = Running
        .Events(&Session, "Extension.Hook")
        .await
        .pop()
        .unwrap();
    assert_eq!(
        (&Record["Hook"], &Record["Version"], &Record["Outcome"]),
        (&json!("Guard"), &json!("1"), &json!("Deny"))
    );
    let List = Running.Host.Hooks();
    ValidateDocument("HookList", &json!(List)).unwrap();
    let Last = List.Items.last().unwrap();
    assert_eq!((Last.Hook.as_str(), &Last.Plugin), ("Guard", &None));
    Publish(1, Definition(2, false)).await.unwrap();
    assert!(!Refused().await);
    Publish(2, Definition(3, true)).await.unwrap();
    assert!(Refused().await);
    Running
        .Host
        .DeleteConfig(&Caller::LocalOwner, "Hooks", "Guard", 3)
        .await
        .unwrap();
    assert!(!Refused().await);
    Running.Stop().await;
}

#[tokio::test]
async fn ADefinitionTheHostCannotRunIsNotPublished() {
    let Running = Running::Start().await;
    let Valid = json!({"Id":"Shell","Revision":1,"Enabled":true,"Event":"Stop","Script":{"Language":"Shell","Source":"true"},"ReadsWorkspace":false,"TimeoutSeconds":300});
    for (Key, Value) in [
        ("TimeoutSeconds", json!(301)),
        ("Tools", json!(["Read"])),
        ("Event", json!("SessionStart")),
        ("Id", json!("guard.before")),
        ("Script", json!({"Language":"Perl","Source":"1"})),
    ] {
        let mut Body = Valid.clone();
        Body[Key] = Value;
        let Refused = Running
            .Host
            .PublishConfig(&Caller::LocalOwner, "Hooks", 0, Body.clone())
            .await;
        assert_eq!(Refused.unwrap_err().Code, "Config.Invalid", "{Body}");
    }
    Running
        .Host
        .PublishConfig(&Caller::LocalOwner, "Hooks", 0, Valid)
        .await
        .unwrap();
    Running.Stop().await;
}
