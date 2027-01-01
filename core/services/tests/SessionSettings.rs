//! Session settings: the controls a Session's model offers, revisioned
//! replacement, and their application to the next Run's native request.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::RunState;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{Json, Router, extract::State, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

async fn Generate(
    State(Requests): State<Arc<Mutex<Vec<Value>>>>,
    Json(Request): Json<Value>,
) -> String {
    Requests.lock().await.push(Request);
    let Delta = json!({"model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"Done."},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":2}});
    format!("data: {Delta}\n\ndata: [DONE]\n\n")
}

async fn Complete(Host: &Arc<Host>, Session: &str, Key: &str) -> ArmillaryProtocol::RunView {
    let Run = Host
        .StartRun(
            &Caller::LocalOwner,
            Session,
            Key,
            serde_json::from_value(json!({"Input":"Answer."})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let View = Host.Run(&Caller::LocalOwner, &Run.Id).await.unwrap();
            if View.State == RunState::Completed {
                return View;
            }
            assert!(
                matches!(View.State, RunState::Queued | RunState::Running),
                "{View:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

fn Update(Value: Value) -> ArmillaryProtocol::SessionSettingsUpdate {
    serde_json::from_value(Value).unwrap()
}

fn System(Request: &Value) -> String {
    Request["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn Fixture() -> (
    tempfile::TempDir,
    Arc<Host>,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(
        json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()}}),
    )
    .unwrap();
    let Requests = Arc::new(Mutex::new(Vec::new()));
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Router::new()
        .route("/v1/chat/completions", post(Generate))
        .with_state(Requests.clone());
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"v","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"b","Revision":1,"Instance":{"Id":"v"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":256,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Prompts",
        0,
        json!({"Id":"System","Revision":1,"Variants":{"en":"Answer briefly.","zh-CN":"先列出触发条件。"},"Variables":[]}),
    )
    .await
    .unwrap();
    crate::ModelRoutes::Single(&Host.Store, "b", 1).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"Reference","Reference":{"Id":"System","Language":"en"}}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":30}})).await.unwrap();
    (Dir, Host, Requests, Server)
}
#[tokio::test]
async fn SettingsOfferStandardControlsAndApplyFromTheNextRun() {
    let (_Dir, Host, Requests, Server) = Fixture().await;
    let Session = Host
        .CreateSession(
            &Caller::LocalOwner,
            serde_json::from_value(
                json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w","Controls":{"topP":0.8}}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
        .Id;

    let View = Host
        .SessionSettings(&Caller::LocalOwner, &Session)
        .await
        .unwrap();
    assert_eq!(View.Settings.Revision, 0);
    // The creation controls are the settings until the Session changes them.
    assert_eq!(json!(View.Settings.Controls), json!({"topP":0.8}));
    assert_eq!(
        json!(View.Controls["temperature"]),
        json!({"Kind":"Number","Minimum":0.0,"Maximum":2.0,"Default":null,"Native":"temperature"})
    );
    assert_eq!(View.Controls["stop"].Kind, "List");
    assert_eq!(View.Controls["stop"].MaxItems, Some(4));
    assert_eq!(View.Controls["maxOutputTokens"].Maximum, Some(256.0));
    assert_eq!(View.Controls["reasoningEffort"].Kind, "Enum");
    assert!(!View.Controls.contains_key("thinkingLevel"));

    let Published = Host
        .PublishSessionSettings(
            &Caller::LocalOwner,
            &Session,
            Update(json!({"ExpectedRevision":0,"Controls":{"temperature":0.3,"stop":["END"],"maxOutputTokens":100},
                "Instructions":"回答用英文。","InstructionsMode":"Append","IdleCompaction":false})),
        )
        .await
        .unwrap();
    assert_eq!(Published.Settings.Revision, 1);
    for (Value, Code) in [
        (
            json!({"ExpectedRevision":0,"Controls":{},"InstructionsMode":"Append"}),
            "Settings.Conflict",
        ),
        (
            json!({"ExpectedRevision":1,"Controls":{"bogus":1},"InstructionsMode":"Append"}),
            "Controls.Unknown",
        ),
        (
            json!({"ExpectedRevision":1,"Controls":{"temperature":5},"InstructionsMode":"Append"}),
            "Controls.Invalid",
        ),
        (
            json!({"ExpectedRevision":1,"Controls":{"stop":["a","b","c","d","e"]},"InstructionsMode":"Append"}),
            "Controls.Invalid",
        ),
    ] {
        let Error = Host
            .PublishSessionSettings(&Caller::LocalOwner, &Session, Update(Value))
            .await
            .unwrap_err();
        assert_eq!(Error.Code, Code);
    }
    let Events = Host
        .Events(&Caller::LocalOwner, &Session, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Session.Settings")
            .count(),
        1
    );

    let First = Complete(&Host, &Session, "First").await;
    assert_eq!(First.Settings.as_ref().unwrap().Revision, 1);
    let Sources = Host
        .Store
        .RunSnapshot(&First.Id)
        .await
        .unwrap()
        .Settings
        .unwrap();
    assert_eq!(Sources.Levels.last().unwrap().Revision, 1);
    assert_eq!(Sources.Instructions.last().unwrap().Level, "Session");
    {
        let Requests = Requests.lock().await;
        let Body = Requests.last().unwrap();
        assert_eq!(Body["temperature"], json!(0.3));
        assert!(Body.get("top_p").is_none());
        assert_eq!(Body["stop"], json!(["END"]));
        assert_eq!(Body["max_tokens"], json!(100));
        assert_eq!(
            System(Body),
            "Answer briefly.\n\n## 会话补充说明\n\n回答用英文。"
        );
    }

    Host.PublishSessionSettings(
        &Caller::LocalOwner,
        &Session,
        Update(json!({"ExpectedRevision":1,"Controls":{},"Instructions":"Only English.","InstructionsMode":"Replace"})),
    )
    .await
    .unwrap();
    let Second = Complete(&Host, &Session, "Second").await;
    assert_eq!(Second.Settings.as_ref().unwrap().Revision, 2);
    assert_eq!(
        Host.Run(&Caller::LocalOwner, &First.Id)
            .await
            .unwrap()
            .Settings
            .unwrap()
            .Revision,
        1
    );
    {
        let Requests = Requests.lock().await;
        let Body = Requests.last().unwrap();
        assert!(Body.get("temperature").is_none());
        assert!(Body.get("stop").is_none());
        assert_eq!(Body["max_tokens"], json!(256));
        assert_eq!(System(Body), "Only English.");
    }
    Host.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn AcceptedRunsAndPinnedSessionsRetainLayersWhileFamiliesRefresh() {
    let (Dir, Host, Requests, Server) = Fixture().await;
    let Owner = &Caller::LocalOwner;
    let File = Dir.path().join("AGENTS.md");
    std::fs::write(&File, "Project one").unwrap();
    let Skill = Dir.path().join(".armillary/skills/review");
    std::fs::create_dir_all(&Skill).unwrap();
    std::fs::write(
        Skill.join("SKILL.md"),
        "---\nname: review\ndescription: Local review\nallowed-tools: Exec\n---\nLocal text",
    )
    .unwrap();
    let mut Root = Host.Config("Recipes", "r", 1).await.unwrap();
    for Field in ["Id", "Revision"] {
        Root.as_object_mut().unwrap().remove(Field);
    }
    Root["Permissions"]["AllowedTools"] = json!(["Exec"]);
    Root["SkillBindings"] = json!({"review":{"Id":"Shared"},"check":{"Id":"Shared"}});
    for (Kind, Body) in [
        ("GlobalSettings", json!({"Id":"other","Revision":1})),
        ("UserSettings", json!({"Id":"missing","Revision":1})),
        (
            "UserSettings",
            json!({"Id":"LocalOwner","Revision":1,"Permissions":{"DeniedTools":["Read"]}}),
        ),
        ("WorkspaceSettings", json!({"Id":"missing","Revision":1})),
        (
            "GlobalSettings",
            json!({"Id":"Global","Revision":1,"SkillBindings":{"missing":{"Id":"unknown"}}}),
        ),
    ] {
        assert!(
            Host.PublishConfig(Owner, Kind, 0, Body).await.is_err(),
            "{Kind}"
        );
    }
    for (Kind, Body) in [
        (
            "Skills",
            json!({"Id":"Shared","Revision":1,"Description":"Shared skill","Content":"Shared text"}),
        ),
        (
            "GlobalSettings",
            json!({"Id":"Global","Revision":1,"SkillBindings":{"shared":{"Id":"Shared"}},"Instructions":"Global one"}),
        ),
        (
            "UserSettings",
            json!({"Id":"LocalOwner","Revision":1,"Instructions":"Personal"}),
        ),
        (
            "WorkspaceSettings",
            json!({"Id":"w","Revision":1,"Permissions":{"DeniedTools":["Exec"]},"Instructions":"Workspace one"}),
        ),
        (
            "RecipeFamilies",
            json!({"Id":"Family","Revision":1,"Root":Root,"Branches":{"Coding":{}}}),
        ),
    ] {
        Host.PublishConfig(Owner, Kind, 0, Body).await.unwrap();
    }
    let Create = async |Id: &str| {
        Host.CreateSession(
            Owner,
            serde_json::from_value(json!({"Recipe":{"Id":Id,"Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id
    };
    let Pinned = Create("r").await;
    let Following = Create("Family@Coding").await;
    let First = Complete(&Host, &Following, "one").await;
    let Old = Host.Store.RunSnapshot(&First.Id).await.unwrap();
    let Sources = Old.Settings.as_ref().unwrap();
    assert_eq!(
        json!(Sources.Skills),
        json!({"shared":"Global","review":"Workspace","check":"Recipe"})
    );
    assert_eq!(Sources.Files.len(), 2);
    assert_eq!(
        Sources.Files[0].Sha256,
        Some(ArmillaryServerPorts::Digest(b"Project one"))
    );
    assert_eq!(Old.Recipe.Permissions.AllowedTools, ["GetCurrentTime"]);
    assert_eq!(
        Old.SkillDefinitions.as_ref().unwrap()["review"]
            .Content
            .trim(),
        "Local text"
    );
    let Text = System(&Requests.lock().await[0]);
    let mut Rest = Text.as_str();
    for Part in [
        "Global one",
        "Personal",
        "Answer briefly.",
        "Workspace one",
        "Workspace project instructions (AGENTS.md)",
        "Project one",
    ] {
        Rest = Rest
            .split_once(Part)
            .unwrap_or_else(|| panic!("Missing {Part} in {Text}"))
            .1;
    }
    std::fs::write(&File, "Project two").unwrap();
    Host.PublishConfig(
        Owner,
        "GlobalSettings",
        1,
        json!({"Id":"Global","Revision":2,"Instructions":"Global two"}),
    )
    .await
    .unwrap();
    assert_eq!(Complete(&Host, &Following, "one").await.Id, First.Id);
    assert_eq!(Host.Store.RunSnapshot(&First.Id).await.unwrap(), Old);
    let Next = Complete(&Host, &Following, "two").await;
    let New = Host.Store.RunSnapshot(&Next.Id).await.unwrap();
    assert!(New.Prompts["System"].Content.contains("Project two"));
    assert_eq!(New.Settings.unwrap().Levels[0].Revision, 2);
    Host.PublishConfig(
        Owner,
        "WorkspaceSettings",
        1,
        json!({"Id":"w","Revision":2,"ProjectFiles":false,"Permissions":{"DeniedTools":["Exec"]}}),
    )
    .await
    .unwrap();
    let Last = Complete(&Host, &Following, "three").await;
    assert!(
        Host.Store
            .RunSnapshot(&Last.Id)
            .await
            .unwrap()
            .Settings
            .unwrap()
            .Files
            .is_empty()
    );
    let Fixed = Complete(&Host, &Pinned, "fixed").await;
    let Content = Host.Store.RunSnapshot(&Fixed.Id).await.unwrap().Prompts["System"]
        .Content
        .clone();
    assert!(Content.contains("Project one") && Content.contains("Global one"));
    Host.Stop().await;
    Server.abort();
}
