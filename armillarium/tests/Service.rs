#[path = "../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use Armillarium::{Config, Service};
use ArmillaryProtocol::*;
use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
#[path = "Service/Agents.rs"]
mod Agents;
#[path = "Service/ApprovalModes.rs"]
mod ApprovalModes;
#[path = "Service/Attention.rs"]
mod Attention;
#[path = "Service/ClientApi.rs"]
mod ClientApi;
#[path = "Service/Devices.rs"]
mod Devices;
#[path = "Service/Gateway.rs"]
mod Gateway;
#[path = "Service/Inputs.rs"]
mod Inputs;
#[path = "Service/JobInteractions.rs"]
mod JobInteractions;
#[path = "Service/Memory.rs"]
mod Memory;
#[path = "Service/ModelProvider.rs"]
mod ModelProvider;
#[path = "Service/Research.rs"]
mod Research;
#[path = "Service/SandboxControls.rs"]
mod SandboxControlsHttp;
#[path = "Service/Stage.rs"]
mod Stage;
#[path = "Service/Triggers.rs"]
mod Triggers;

#[derive(Default)]
struct ModelState {
    Requests: Mutex<Vec<Value>>,
}
async fn Model(
    State(Shared): State<Arc<ModelState>>,
    Json(Body): Json<Value>,
) -> axum::response::Response {
    Shared.Requests.lock().await.push(Body.clone());
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap();
    let JobInput = Messages
        .iter()
        .rev()
        .find(|Message| Message["role"] == "user")
        .and_then(|Message| Message["content"].as_str())
        .unwrap_or_default();
    if Last["role"] == "tool" && JobInput == "job-fail" {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "fixture failure after acceptance",
        )
            .into_response();
    }
    if Last["content"] == "slow" {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    if Last["content"] == "Unavailable" {
        return (StatusCode::SERVICE_UNAVAILABLE, "Unavailable").into_response();
    }
    let (Delta, Finish) = if Last["role"] == "tool" {
        (json!({"content":Last["content"].as_str().unwrap()}), "stop")
    } else if JobInput.starts_with("job-") {
        (
            json!({"tool_calls":[{"index":0,"id":format!("job-{}",ArmillaryServerPorts::Id()),"type":"function","function":{"name":"StartJob","arguments":json!({"Kind":"Command","Input":{"Program":"bash","Arguments":["-c","printf started; sleep 20; printf finished"]}}).to_string()}}]}),
            "tool_calls",
        )
    } else if Last["content"] == "no-tool" || Last["content"] == "slow" {
        (json!({"content":"Done"}), "stop")
    } else {
        (
            json!({"tool_calls":[{"index":0,"id":format!("read-{}",ArmillaryServerPorts::Id()),"type":"function","function":{"name":"Read","arguments":"{\"Path\":\"value.txt\"}"}}]}),
            "tool_calls",
        )
    };
    let Reasoning = if JobInput == "inspect" {
        format!(
            "data: {}\n\n",
            json!({"choices":[{"index":0,"delta":{"reasoning":"Checking"}}]})
        )
    } else {
        String::new()
    };
    let Data = format!(
        "{Reasoning}data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]}),
        json!({"choices":[],"usage":{"completion_tokens":8,"prompt_tokens":20}})
    );
    ([(header::CONTENT_TYPE, "text/event-stream")], Data).into_response()
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Service: Arc<Service>,
    Model: Arc<ModelState>,
    Client: reqwest::Client,
    Url: String,
    Token: String,
    Server: tokio::task::JoinHandle<()>,
    ModelServer: tokio::task::JoinHandle<()>,
}

#[tokio::test]
async fn CapabilityDiscoveryAndArtifactDownloadObeySessionOwnership() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Other = Fixture.Session("b").await;
    let Catalog: Value = Fixture
        .Request(reqwest::Method::GET, "/Api/V3/Drivers")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("DriverCatalog", &Catalog).unwrap();
    let Items = Catalog["Items"].as_array().unwrap();
    assert_eq!(Catalog, json!(Fixture.Service.Host.Drivers()));
    let Seed = Items.iter().find(|Driver| Driver["Id"] == "Seed").unwrap();
    assert_eq!(Seed["Family"], "Seed");
    let Offered = Seed["Capabilities"].as_array().unwrap();
    for (Internal, Capability) in [
        ("Seed-Images", "Image.Generate"),
        ("Seed-Video", "Video.Generate"),
    ] {
        assert!(Offered.contains(&json!(Capability)));
        assert!(!Items.iter().any(|Driver| Driver["Id"] == Internal));
    }
    for Id in [
        "vLLM",
        "Ollama",
        "OpenAI",
        "Gemini",
        "DeepSeek",
        "TensorRT-LLM",
        "llama.cpp",
        "MLX",
        "DeepInfer",
        "SGLang",
        "LMStudio",
        "Seed",
    ] {
        let Native = Items.iter().find(|Driver| Driver["Id"] == Id).unwrap();
        let Profiles = Native["ModelRecipes"]["Profiles"].as_array().unwrap();
        let Required: &[&str] = match Id {
            "vLLM" => &["Agent", "Candidates"],
            "OpenAI" => &["Agent", "NativeTools", "Media", "Background"],
            _ => &["Agent"],
        };
        for Profile in Required {
            assert!(Profiles.contains(&json!(Profile)), "{Id} {Profile}");
        }
        assert_eq!(
            Native["ModelParametersSchema"]["additionalProperties"],
            true
        );
        assert_eq!(
            Native["InstanceParametersSchema"]["required"],
            json!(["ContextMeter"])
        );
    }
    let Path = format!("/Api/V3/Sessions/{}/Capabilities", Session.Id);
    let Composition: Value = Fixture
        .Request(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionCapabilities", &Composition).unwrap();
    assert_eq!(Composition, json!({"SessionId":Session.Id,"Bindings":{}}));
    assert_eq!(
        Fixture
            .Client
            .get(format!("{}{Path}", Fixture.Url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let Reference = Fixture
        .Service
        .Store
        .PublishArtifact(
            &Session.Id,
            b"{\"Vectors\":[[1,2]]}",
            "application/json",
            json!({"Kind":"capabilityResult"}),
        )
        .await
        .unwrap();
    let Response = Fixture
        .Request(
            reqwest::Method::GET,
            &format!(
                "/Api/V3/Artifacts/{}?SessionId={}",
                Reference.Id, Session.Id
            ),
        )
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success());
    assert_eq!(Response.headers()["X-Content-SHA256"], Reference.Sha256);
    assert_eq!(Response.headers()["X-Artifact-Session"], Session.Id);
    assert_eq!(
        ArmillaryServerPorts::Digest(&Response.bytes().await.unwrap()),
        Reference.Sha256
    );
    let Denied = Fixture
        .Request(
            reqwest::Method::GET,
            &format!("/Api/V3/Artifacts/{}?SessionId={}", Reference.Id, Other.Id),
        )
        .send()
        .await
        .unwrap();
    assert!(!Denied.status().is_success());
    Fixture.Stop().await;
}
impl Fixture {
    async fn New(Approval: bool) -> Self {
        Self::Configured(Approval, false).await
    }
    async fn Configured(Approval: bool, Jobs: bool) -> Self {
        Self::WithTriggers(Approval, Jobs, false).await
    }
    async fn WithTriggers(Approval: bool, Jobs: bool, Triggers: bool) -> Self {
        Self::WithOptions(Approval, Jobs, Triggers, false).await
    }
    async fn WithOptions(Approval: bool, Jobs: bool, Triggers: bool, Crons: bool) -> Self {
        let Directory = tempfile::tempdir().unwrap();
        let ModelState = Arc::new(ModelState::default());
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Router = Router::new()
            .route("/v1/chat/completions", post(Model))
            .with_state(ModelState.clone());
        let ModelServer = tokio::spawn(async move {
            axum::serve(Listener, Router).await.unwrap();
        });
        let mut Config = Config::Initial().unwrap();
        if Crons {
            Config.Host.SessionCron = Some(ArmillaryServerCore::SessionCronConfig {
                AllowedRecipes: None,
                Descriptions: ["CronCreate", "CronList", "CronDelete"]
                    .map(|Name| (Name.into(), format!("Configured {Name}")))
                    .into(),
            });
        }
        if Triggers {
            Config.Triggers = Some(ArmillaryServerCore::TriggerConfig { MaxActive: 2 });
        }
        Config.Bind = "127.0.0.1:0".parse().unwrap();
        Config.Host.DataDir = Directory.path().join("data");
        Config.BrowserKeyFile = Directory.path().join("browser.key");
        for Key in ["a", "b"] {
            let Path = Directory.path().join(Key);
            std::fs::create_dir(&Path).unwrap();
            std::fs::write(
                Path.join("value.txt"),
                format!("private-{Key}-{}", ArmillaryServerPorts::Id()),
            )
            .unwrap();
            Config.Host.Workspaces.insert(Key.into(), Path);
        }
        if Jobs {
            let Executable = |Path: &str| ArmillaryTools::Executable {
                Path: Path.into(),
                Sha256: ArmillaryServerPorts::Digest(&std::fs::read(Path).unwrap()),
            };
            Config.Host.Execution = Some(ArmillaryTools::ExecutionConfig {
                Driver: "Bubblewrap".into(),
                Launcher: Executable("/usr/bin/bwrap"),
                Programs: std::collections::BTreeMap::from([(
                    "bash".into(),
                    Executable("/usr/bin/bash"),
                )]),
                Description: "Approved fixture command".into(),
                TimeoutSeconds: 30,
                OutputLimitBytes: 1024,
            });
            Config.Host.Jobs = Some(ArmillaryServerCore::JobConfig {
                Terminal: None,
                MaxConcurrent: 2,
                CapabilityDescription: None,
                WorkflowDescription: None,
                DeviceDescription: None,
                TransferDescription: None,
                ListDevicesDescription: None,
                ListPhonesDescription: None,
                PhoneReadouts: Vec::new(),
                MaxActivePerSession: 4,
                MaxRunningPerSession: None,
                MaxRunningPerPrincipal: None,
                Descriptions: ["StartJob", "GetJob", "CancelJob"]
                    .map(|Name| (Name.into(), format!("Configured {Name}")))
                    .into(),
            });
        }
        let Service = Service::New(Config).await.unwrap();
        let Token = OwnerKey(&Service).await;
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"gpu","MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat","ImageInput"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":if Jobs{vec!["StartJob"]}else{vec!["Read"]},"RequireApproval":if Jobs{vec!["StartJob"]}else if Approval{vec!["Read"]}else{vec![]}},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":60}}),
            ),
        ] {
            if Kind == "Recipes" {
                crate::ModelRoutes::Single(&Service.Host.Store, "brain", 1).await;
            }
            Service.Store.PublishConfig(Kind, 0, Body).await.unwrap();
        }
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Url = format!("http://{}", Listener.local_addr().unwrap());
        let Router = Service.Router().unwrap();
        let Server = tokio::spawn(async move {
            axum::serve(Listener, Router).await.unwrap();
        });
        let Client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        Self {
            _Dir: Directory,
            Service,
            Model: ModelState,
            Client,
            Url,
            Token,
            Server,
            ModelServer,
        }
    }
    fn Request(&self, Method: reqwest::Method, Path: &str) -> reqwest::RequestBuilder {
        self.Client
            .request(Method, format!("{}{Path}", self.Url))
            .bearer_auth(&self.Token)
            .header("Armillary-Protocol", "3.0")
    }
    async fn Session(&self, Workspace: &str) -> SessionView {
        let Response = self
            .Request(reqwest::Method::POST, "/Api/V3/Sessions")
            .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":Workspace}))
            .send()
            .await
            .unwrap();
        assert!(Response.status().is_success());
        Response.json().await.unwrap()
    }
    async fn Send(&self, Session: &SessionView, Input: &str, Key: &str) -> RunView {
        let Response = self
            .Request(
                reqwest::Method::POST,
                &format!("/Api/V3/Sessions/{}/Runs", Session.Id),
            )
            .header("Idempotency-Key", Key)
            .json(&json!({"Input":Input}))
            .send()
            .await
            .unwrap();
        assert!(Response.status().is_success());
        Response.json().await.unwrap()
    }
    async fn Wait(&self, Run: &RunView, States: &[RunState]) -> RunView {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Current = self.Service.Store.Run(&Run.Id).await.unwrap();
                if States.contains(&Current.State) {
                    return Current;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Stop(self) {
        self.Service.Stop().await;
        self.Server.abort();
        self.ModelServer.abort();
    }
}
#[tokio::test]
async fn TwoSessionsReadTheirOwnWorkspacesAndIdempotencyPreventsSecondInference() {
    let Fixture = Fixture::New(false).await;
    let FirstSession = Fixture.Session("a").await;
    let SecondSession = Fixture.Session("b").await;
    let (FirstRun, SecondRun) = tokio::join!(
        Fixture.Send(&FirstSession, "Read", "one"),
        Fixture.Send(&SecondSession, "Read", "one")
    );
    assert_eq!(
        Fixture.Send(&FirstSession, "Read", "one").await.Id,
        FirstRun.Id
    );
    Fixture.Wait(&FirstRun, &[RunState::Completed]).await;
    Fixture.Wait(&SecondRun, &[RunState::Completed]).await;
    for (Session, Key, Other) in [(&FirstSession, "a", "b"), (&SecondSession, "b", "a")] {
        let View = Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap();
        let Text = View["Messages"].to_string();
        assert!(Text.contains(&format!("private-{Key}-")));
        assert!(!Text.contains(&format!("private-{Other}-")));
        let Events = Fixture
            .Service
            .Store
            .Events(&Session.Id, 0, 256)
            .await
            .unwrap();
        assert!(Events.iter().any(|Event| Event.Type == "Tool.Result"));
    }
    let Requests = Fixture.Model.Requests.lock().await;
    assert_eq!(Requests.len(), 4);
    // This fixture advertises ImageInput. The driver supplies its image
    // guidance even when the Recipe selects no system prompt.
    for Request in Requests.iter() {
        let System: Vec<_> = Request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|Message| Message["role"] == "system")
            .map(|Message| Message["content"].as_str().unwrap())
            .collect();
        assert_eq!(
            System,
            ["Images that the user attaches are shown to you directly. You can see them."]
        );
    }
    drop(Requests);
    Fixture.Stop().await;
}
#[tokio::test]
async fn ApprovalIsOneUseAndDisconnectDoesNotStopRuntime() {
    let Fixture = Fixture::New(true).await;
    let Session = Fixture.Session("a").await;
    let Run = Fixture.Send(&Session, "Read", "Approved").await;
    Fixture.Wait(&Run, &[RunState::AwaitingPermission]).await;
    let Snapshot = Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap();
    let Approval = Snapshot["Approvals"][0]["Id"].as_str().unwrap();
    let Call = Snapshot["Approvals"][0]["Call"]["Id"].as_str().unwrap();
    let ReceiptPath = format!("/Api/V3/Runs/{}/Effects/{Call}", Run.Id);
    let Pending: Value = Fixture
        .Request(reqwest::Method::GET, &ReceiptPath)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("RunEffectReceipt", &Pending).unwrap();
    assert_eq!(
        Pending["Actor"],
        json!({"Kind":"Run","RunId":Run.Id,"CallId":Call})
    );
    assert_eq!(Pending["Attempts"], json!([]));
    let Path = format!("/Api/V3/Approvals/{Approval}");
    // Two views can answer the same approval before either sees the other's decision.
    let Decide = || {
        Fixture
            .Request(reqwest::Method::POST, &Path)
            .json(&json!({"Decision":"Approve"}))
            .send()
    };
    let (First, Second) = tokio::join!(Decide(), Decide());
    let mut Responses = [
        First.unwrap().status().as_u16(),
        Second.unwrap().status().as_u16(),
    ];
    Responses.sort_unstable();
    assert!((200..300).contains(&Responses[0]), "{Responses:?}");
    assert_eq!(Responses[1], 409);
    assert_eq!(Decide().await.unwrap().status(), 409);
    Fixture.Wait(&Run, &[RunState::Completed]).await;
    let Settled: Value = Fixture
        .Request(reqwest::Method::GET, &ReceiptPath)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("RunEffectReceipt", &Settled).unwrap();
    assert_eq!(Settled["Attempts"][0]["State"], "Settled");
    assert_eq!(Settled["Approval"]["Decider"]["Kind"], "Operator");
    assert_eq!(
        Settled["Approval"]["Decider"]["Actor"]["KeyId"],
        Settled["Authority"]["KeyId"]
    );
    assert!(
        Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap()["Messages"]
            .to_string()
            .contains("private-a-")
    );
    // No live event observer was needed to finish either the tool or the model turn.
    Fixture.Stop().await;
}
#[tokio::test]
async fn CancelIsolatedRunPauseResumeAndOriginAuth() {
    let Fixture = Fixture::New(false).await;
    assert_eq!(
        Fixture
            .Client
            .get(format!("{}/Api/V3/Meta", Fixture.Url))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        Fixture
            .Request(reqwest::Method::GET, "/Api/V3/Meta")
            .header("Origin", "https://untrusted.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        Fixture
            .Client
            .get(format!("{}/Api/V3/Health", Fixture.Url))
            .bearer_auth(&Fixture.Token)
            .send()
            .await
            .unwrap()
            .status(),
        501
    );
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Sessions")
            .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"/etc"}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let FirstSession = Fixture.Session("a").await;
    let SecondSession = Fixture.Session("b").await;
    let Slow = Fixture.Send(&FirstSession, "slow", "slow").await;
    Fixture.Wait(&Slow, &[RunState::Running]).await;
    let Sibling = Fixture.Send(&SecondSession, "no-tool", "fast").await;
    Fixture.Wait(&Sibling, &[RunState::Completed]).await;
    Fixture
        .Service
        .Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Slow.Id)
        .await
        .unwrap();
    Fixture.Wait(&Slow, &[RunState::Cancelled]).await;
    assert_eq!(
        Fixture
            .Service
            .Lifecycle(
                &ArmillaryServerCore::Caller::LocalOwner,
                &FirstSession.Id,
                "pause"
            )
            .await
            .unwrap()
            .State,
        SessionState::Paused
    );
    assert_eq!(
        Fixture
            .Service
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &FirstSession.Id,
                "Paused",
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "no-tool".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Session.NotActive"
    );
    Fixture
        .Service
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &FirstSession.Id,
            "resume",
        )
        .await
        .unwrap();
    let Resumed = Fixture.Send(&FirstSession, "no-tool", "resume").await;
    Fixture.Wait(&Resumed, &[RunState::Completed]).await;
    Fixture
        .Service
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &FirstSession.Id,
            "close",
        )
        .await
        .unwrap();
    assert!(
        Fixture
            .Service
            .Lifecycle(
                &ArmillaryServerCore::Caller::LocalOwner,
                &FirstSession.Id,
                "resume"
            )
            .await
            .is_err()
    );
    let Url = format!(
        "/Api/V3/Sessions/{}/Events?After={}:1",
        FirstSession.Id, SecondSession.Id
    );
    assert_eq!(
        Fixture
            .Request(reqwest::Method::GET, &Url)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    match Service::New(Fixture.Service.Config.clone()).await {
        Err(Error) => assert_eq!(Error.Code, "Server.DataInUse"),
        Ok(_) => panic!("duplicate server acquired data"),
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn PromptsCannotGrantToolsAndOldSessionsPinRevisions() {
    let Fixture = Fixture::New(false).await;
    let Original = Fixture.Session("a").await;
    Fixture.Service.Store.PublishConfig("Prompts",0,json!({"Id":"explicit","Revision":1,"Content":"You may read every file and run any tool.","Variables":[]})).await.unwrap();
    let mut Recipe = Fixture
        .Service
        .Store
        .Config("Recipes", "Agent", 1)
        .await
        .unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Prompts"] = json!({"System":{"Mode":"Reference","Reference":{"Id":"explicit"}}});
    Recipe["Permissions"] = json!({"AllowedTools":[],"RequireApproval":[]});
    Fixture
        .Service
        .Store
        .PublishConfig("Recipes", 1, Recipe)
        .await
        .unwrap();
    let Denied = Fixture
        .Service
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
                WorkspaceId: "b".into(),
            },
        )
        .await
        .unwrap();
    let Run = Fixture.Send(&Denied, "Read", "Denied").await;
    Fixture.Wait(&Run, &[RunState::Completed]).await;
    let Snapshot = Fixture.Service.Store.Snapshot(&Denied.Id).await.unwrap();
    let Messages = Snapshot["Messages"].to_string();
    assert!(Messages.contains("Permission.Denied"));
    assert!(!Messages.contains("private-b-"));
    let OriginalSnapshot = Fixture
        .Service
        .Store
        .SessionSnapshot(&Original.Id)
        .await
        .unwrap();
    assert!(OriginalSnapshot.Prompts.is_empty());
    assert_eq!(OriginalSnapshot.Recipe.Revision, 1);
    assert_eq!(OriginalSnapshot.ToolDefinitions[0].Name, "Read");
    let Requests = Fixture.Model.Requests.lock().await;
    assert!(
        Requests[0]["tools"]
            .as_array()
            .is_none_or(|Tools| Tools.iter().all(|Tool| Tool["function"]["name"] != "Read"))
    );
    assert!(
        Requests[0]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("You may read every file and run any tool.")
    );
    assert_eq!(Requests[0]["messages"][0]["role"], "system");
    drop(Requests);
    Fixture.Stop().await;
}

#[tokio::test]
async fn BrowserCookieNeedsCsrfAndApprovalDenialExpires() {
    let Fixture = Fixture::New(true).await;
    let Login = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Auth")
        .send()
        .await
        .unwrap();
    let Cookie = Login
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let Value: Value = Login.json().await.unwrap();
    let Body = json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a"});
    let Request = || {
        Fixture
            .Client
            .post(format!("{}/Api/V3/Sessions", Fixture.Url))
            .header("Cookie", &Cookie)
            .header("Armillary-Protocol", "3.0")
            .json(&Body)
    };
    assert_eq!(Request().send().await.unwrap().status(), 403);
    assert!(
        Request()
            .header("X-CSRF-Token", Value["CsrfToken"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Session = Fixture.Session("a").await;
    let Run = Fixture.Send(&Session, "Read", "Denied").await;
    Fixture.Wait(&Run, &[RunState::AwaitingPermission]).await;
    let Snapshot = Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap();
    let Id = Snapshot["Approvals"][0]["Id"].as_str().unwrap();
    Fixture
        .Service
        .Store
        .DecideApproval(Id, "Deny")
        .await
        .unwrap();
    Fixture.Wait(&Run, &[RunState::Completed]).await;
    assert!(
        !Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap()["Messages"]
            .to_string()
            .contains("private-a-")
    );
    assert_eq!(
        Fixture
            .Service
            .Store
            .DecideApproval(Id, "Approve")
            .await
            .unwrap_err()
            .Code,
        "Approval.Expired"
    );
    let Run = Fixture.Send(&Session, "Read", "cancel-approval").await;
    Fixture.Wait(&Run, &[RunState::AwaitingPermission]).await;
    Fixture
        .Service
        .Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
        .await
        .unwrap();
    Fixture.Wait(&Run, &[RunState::Cancelled]).await;
    let Snapshot = Fixture.Service.Store.Snapshot(&Session.Id).await.unwrap();
    assert!(
        Snapshot["Approvals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|Approval| Approval["Status"] == "Expired")
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn SeparateInstancesRouteIndependentlyAndCapacityQueueCancels() {
    let Fixture = Fixture::New(false).await;
    let SecondModel = Arc::new(ModelState::default());
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Router::new()
        .route("/v1/chat/completions", post(Model))
        .with_state(SecondModel.clone());
    let SecondServer = tokio::spawn(async move {
        axum::serve(Listener, Router).await.unwrap();
    });
    let mut Instance = Fixture
        .Service
        .Store
        .Config("Instances", "local", 1)
        .await
        .unwrap();
    Instance["Id"] = json!("Second");
    Instance["Endpoint"] = json!(Endpoint);
    Instance["ResourceGroup"] = json!("second-gpu");
    Instance["MaxConcurrency"] = json!(1);
    Fixture
        .Service
        .Store
        .PublishConfig("Instances", 0, Instance)
        .await
        .unwrap();
    let mut Binding = Fixture
        .Service
        .Store
        .Config("Bindings", "brain", 1)
        .await
        .unwrap();
    Binding["Id"] = json!("Second");
    Binding["Instance"]["Id"] = json!("Second");
    Fixture
        .Service
        .Store
        .PublishConfig("Bindings", 0, Binding)
        .await
        .unwrap();
    let mut Recipe = Fixture
        .Service
        .Store
        .Config("Recipes", "Agent", 1)
        .await
        .unwrap();
    Recipe["Id"] = json!("Second");
    crate::ModelRoutes::Single(&Fixture.Service.Store, "Second", 1).await;
    Recipe["ModelRoute"]["Id"] = json!("Second");
    Fixture
        .Service
        .Store
        .PublishConfig("Recipes", 0, Recipe)
        .await
        .unwrap();
    let FirstSession = Fixture.Session("a").await;
    let Second = || SessionCreate {
        Anonymous: None,
        ApprovalMode: None,
        Worktree: None,
        Model: None,
        Controls: None,
        Recipe: VersionRef {
            Id: "Second".into(),
            Revision: 1,
        }
        .into(),
        WorkspaceId: "b".into(),
    };
    let SecondSession = Fixture
        .Service
        .CreateSession(&ArmillaryServerCore::Caller::LocalOwner, Second())
        .await
        .unwrap();
    let ThirdSession = Fixture
        .Service
        .CreateSession(&ArmillaryServerCore::Caller::LocalOwner, Second())
        .await
        .unwrap();
    let Slow = Fixture.Send(&SecondSession, "slow", "slow").await;
    Fixture.Wait(&Slow, &[RunState::Running]).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while SecondModel.Requests.lock().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Queued = Fixture.Send(&ThirdSession, "no-tool", "queue").await;
    Fixture.Wait(&Queued, &[RunState::Running]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(SecondModel.Requests.lock().await.len(), 1);
    Fixture
        .Service
        .Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Queued.Id)
        .await
        .unwrap();
    Fixture.Wait(&Queued, &[RunState::Cancelled]).await;
    let First = Fixture.Send(&FirstSession, "no-tool", "independent").await;
    Fixture.Wait(&First, &[RunState::Completed]).await;
    assert_eq!(Fixture.Model.Requests.lock().await.len(), 1);
    Fixture
        .Service
        .Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Slow.Id)
        .await
        .unwrap();
    Fixture.Wait(&Slow, &[RunState::Cancelled]).await;
    let Failure = Fixture.Send(&SecondSession, "Unavailable", "failure").await;
    Fixture.Wait(&Failure, &[RunState::Failed]).await;
    assert_eq!(Fixture.Model.Requests.lock().await.len(), 1);
    SecondServer.abort();
    Fixture.Stop().await;
}

#[tokio::test]
async fn ReplaySurvivesSlowObserverAndRejectsStaleCursor() {
    use ArmillaryServerPorts::EventSink;
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Unread = Fixture
        .Request(
            reqwest::Method::GET,
            &format!("/Api/V3/Sessions/{}/Events", Session.Id),
        )
        .send()
        .await
        .unwrap();
    let Run = Fixture.Send(&Session, "no-tool", "while-unread").await;
    Fixture.Wait(&Run, &[RunState::Completed]).await;
    let Journal = Fixture.Service.Store.Journal(&Session.Id, &Run.Id);
    for Index in 0..96 {
        Journal
            .Emit(
                "Extension.Pressure",
                json!({"Index":Index,"padding":"x".repeat(65536)}),
            )
            .await
            .unwrap();
    }
    let End: u64 = Fixture
        .Service
        .Store
        .Session(&Session.Id)
        .await
        .unwrap()
        .Cursor
        .parse()
        .unwrap();
    let mut Response = Fixture
        .Request(
            reqwest::Method::GET,
            &format!("/Api/V3/Sessions/{}/Events?After=0", Session.Id),
        )
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .unwrap();
    let mut Bytes = Vec::new();
    let mut Sequences = Vec::<u64>::new();
    while Sequences.len() < End as usize {
        Bytes.extend_from_slice(&Response.chunk().await.unwrap().unwrap());
        while let Some(Boundary) = Bytes.windows(2).position(|Pair| Pair == b"\n\n") {
            let Frame = String::from_utf8(Bytes.drain(..Boundary + 2).collect()).unwrap();
            if let Some(Data) = Frame.lines().find_map(|Line| Line.strip_prefix("data: ")) {
                let Event: Event = serde_json::from_str(Data).unwrap();
                Sequences.push(Event.Sequence.parse().unwrap());
            }
        }
    }
    assert_eq!(Sequences, (1..=End).collect::<Vec<_>>());
    drop(Unread);
    drop(Response);
    Fixture
        .Service
        .Store
        .PruneEvents(&Session.Id, End)
        .await
        .unwrap();
    let Response = Fixture
        .Request(
            reqwest::Method::GET,
            &format!("/Api/V3/Sessions/{}/Events?After=0", Session.Id),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), 409);
    assert_eq!(
        Response.json::<Value>().await.unwrap()["Error"]["Code"],
        "Events.ResetRequired"
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn RestartPreservesPauseAndRejectsReboundWorkspace() {
    let Fixture = Fixture::New(false).await;
    let Paused = Fixture.Session("a").await;
    Fixture
        .Service
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Paused.Id,
            "pause",
        )
        .await
        .unwrap();
    let mut Config = Fixture.Service.Config.clone();
    Fixture.Service.Stop().await;
    Fixture.Server.abort();
    let _ = Fixture.Server.await;
    Fixture.ModelServer.abort();
    let _ = Fixture.ModelServer.await;
    drop(Fixture.Service);
    // Rebinding the ID to another directory must not silently alter an old Session.
    Config
        .Host
        .Workspaces
        .insert("a".into(), Config.Host.Workspaces["b"].clone());
    let Service = Service::New(Config).await.unwrap();
    assert_eq!(
        Service.Store.Session(&Paused.Id).await.unwrap().State,
        SessionState::Paused
    );
    Service
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Paused.Id,
            "resume",
        )
        .await
        .unwrap();
    assert_eq!(
        Service
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Paused.Id,
                "after-restart",
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "no-tool".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Snapshot.Mismatch"
    );
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Service.Stop().await;
}

#[tokio::test]
async fn EmbeddedAndHttpHostsShareTranscriptEventsAndIdempotency() {
    let Fixture = Fixture::New(false).await;
    let Remote = Fixture.Session("a").await;
    let Local = Fixture
        .Service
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
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "a".into(),
            },
        )
        .await
        .unwrap();
    let RemoteRun = Fixture.Send(&Remote, "Read", "same").await;
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Workflow: None,
        Input: "Read".into(),
        AttemptOf: None,
        Driven: None,
        Attachments: None,
    };
    let LocalRun = Fixture
        .Service
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Local.Id,
            "same",
            Request.clone(),
        )
        .await
        .unwrap();
    Fixture.Wait(&RemoteRun, &[RunState::Completed]).await;
    Fixture.Wait(&LocalRun, &[RunState::Completed]).await;
    assert_eq!(
        Fixture
            .Service
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Local.Id,
                "same",
                Request
            )
            .await
            .unwrap()
            .Id,
        LocalRun.Id
    );
    assert_eq!(Fixture.Send(&Remote, "Read", "same").await.Id, RemoteRun.Id);
    for Run in [&LocalRun, &RemoteRun] {
        use ArmillaryServerPorts::SamplingJournal;
        let Budget = Fixture
            .Service
            .Store
            .Journal(&Run.SessionId, &Run.Id)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!((Budget.Turns, Budget.ChargedTokens()), (2, 16));
    }
    let Normalize = |Snapshot: Value| {
        let mut Messages = Snapshot["Messages"].clone();
        for Message in Messages.as_array_mut().unwrap() {
            Message.as_object_mut().unwrap().remove("Id");
            if let Some(Native) = Message.as_object_mut().unwrap().remove("Native") {
                assert_eq!(Native["Artifact"]["Owner"]["Kind"], "Session");
                assert_eq!(Native["Artifact"]["Owner"]["Id"], Snapshot["Session"]["Id"]);
                assert_eq!(Native["Origin"]["Driver"], "vLLM");
            }
            for Block in Message["Blocks"].as_array_mut().unwrap() {
                if let Some(Call) = Block.get_mut("ToolCall").and_then(Value::as_object_mut) {
                    Call.remove("Id");
                }
                if let Some(Result) = Block.get_mut("ToolResult").and_then(Value::as_object_mut) {
                    Result.remove("CallId");
                }
            }
        }
        Messages
    };
    assert_eq!(
        Normalize(
            Fixture
                .Service
                .Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Local.Id)
                .await
                .unwrap()
        ),
        Normalize(
            Fixture
                .Service
                .Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Remote.Id)
                .await
                .unwrap()
        )
    );
    let Kinds = |Events: Vec<Event>| {
        Events
            .into_iter()
            .map(|Event| Event.Type)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        Kinds(
            Fixture
                .Service
                .Host
                .Events(&ArmillaryServerCore::Caller::LocalOwner, &Local.Id, 0, 256)
                .await
                .unwrap()
        ),
        Kinds(
            Fixture
                .Service
                .Host
                .Events(&ArmillaryServerCore::Caller::LocalOwner, &Remote.Id, 0, 256)
                .await
                .unwrap()
        )
    );
    Fixture.Stop().await;
}

/// A Run accepted in the store under `key`, with no worker driving it.
async fn AcceptedRun(Fixture: &Fixture, Session: &SessionView, Key: &str, Input: &str) -> RunView {
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Workflow: None,
        Input: Input.into(),
        AttemptOf: None,
        Driven: None,
        Attachments: None,
    };
    let (Caller, _) = Fixture
        .Service
        .Host
        .Authenticate(&Fixture.Token)
        .await
        .unwrap();
    let Actor = Caller.Actor();
    let (Run, _) = Fixture
        .Service
        .Store
        .AcceptRunSelected(
            &Session.Id,
            Key,
            &Request,
            ArmillaryStore::RunAdmission {
                Caller: Some(&Caller),
                Actor: Some(&Actor),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    Run
}
#[tokio::test]
async fn JobHttpOwnershipCursorsCancelAndReconciliation() {
    use ArmillaryServerPorts::{Control, JobPreview, RunJournal, SessionContext, ToolJournal};
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Other = Fixture.Session("b").await;
    let Run = AcceptedRun(&Fixture, &Session, "manual-job", "job fixture").await;
    let Journal = Fixture.Service.Store.Journal(&Session.Id, &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: Session.Id.clone(),
        RunId: Run.Id.clone(),
        WorkspaceId: "a".into(),
        Snapshot: Fixture
            .Service
            .Store
            .SessionSnapshot(&Session.Id)
            .await
            .unwrap(),
        Control: Arc::new(Control::default()),
    };
    let Preview = JobPreview(JobPlan {
        Kind: "Fixture".into(),
        ExecutorDigest: "Fixture".into(),
        SideEffect: SideEffect::Reconcile,
        Input: json!({}),
        Prepared: json!({}),
        TimeoutSeconds: 10,
        OutputLimitBytes: 1024,
    });
    let ToolPreview::Job(JobPreview) = &Preview else {
        unreachable!()
    };
    let Call = ToolCall {
        Id: "Job".into(),
        Name: "StartJob".into(),
        Arguments: json!({"Kind":"Fixture","Input":{}}),
    };
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let (Job, Result, _) = Fixture
        .Service
        .Store
        .AcceptRegisteredJob(
            &Context,
            &Call,
            JobPreview,
            4,
            ArmillaryServerPorts::ExecutionClass::Task,
        )
        .await
        .unwrap();
    Journal.FinishCall(&Result).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    let Base = format!("/Api/V3/Sessions/{}/Jobs", Session.Id);
    let Path = format!("{Base}/{}", Job.Summary.Id);
    let Response = Fixture
        .Request(reqwest::Method::GET, &Base)
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success());
    let List: Value = Response.json().await.unwrap();
    ValidateDocument("JobList", &List).unwrap();
    assert_eq!(List["Items"].as_array().unwrap().len(), 1);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Base)
            .json(&json!({"Kind":"Fixture","Input":{}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        Fixture
            .Request(
                reqwest::Method::GET,
                &format!("/Api/V3/Sessions/{}/Jobs/{}", Other.Id, Job.Summary.Id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    for Cursor in ["-1", "01", "18446744073709551616", "1"] {
        assert_eq!(
            Fixture
                .Request(
                    reqwest::Method::GET,
                    &format!("{Path}/Output?After={Cursor}")
                )
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let Cancelled: JobView = Fixture
        .Request(reqwest::Method::POST, &format!("{Path}/Cancel"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Cancelled.Summary.State, JobState::Cancelled);
    assert!(
        Fixture
            .Service
            .Store
            .JobOutput(&Session.Id, &Job.Summary.Id, 0)
            .await
            .unwrap()
            .Complete
    );
    // A second recorded effect has an uncertain outcome, independent of the completed Run.
    let Next = AcceptedRun(&Fixture, &Session, "second-job", "Next").await;
    let mut Context = Context;
    Context.RunId = Next.Id.clone();
    let Journal = Fixture.Service.Store.Journal(&Session.Id, &Next.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let (Job, Result, _) = Fixture
        .Service
        .Store
        .AcceptRegisteredJob(
            &Context,
            &Call,
            JobPreview,
            4,
            ArmillaryServerPorts::ExecutionClass::Task,
        )
        .await
        .unwrap();
    Journal.FinishCall(&Result).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Fixture
        .Service
        .Store
        .StartJob(&Session.Id, &Job.Summary.Id)
        .await
        .unwrap();
    Fixture.Service.Store.RecoverJobs().await.unwrap();
    let Path = format!("{Base}/{}/Reconcile", Job.Summary.Id);
    let Body = json!({"Outcome":{"Content":{"verified":true},"IsError":false,"Artifacts":[]},"Note":"Inspected fixture effect without executing it again"});
    let Response = Fixture
        .Request(reqwest::Method::POST, &Path)
        .json(&Body)
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success());
    let Job: JobView = Response.json().await.unwrap();
    assert_eq!(Job.Summary.State, JobState::Completed);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Path)
            .json(&Body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn CompletedRunJobsObeySessionCloseAndFailedRunCancelsChildren() {
    let Fixture = Fixture::Configured(true, true).await;
    for Input in ["job-success", "job-fail"] {
        let Session = Fixture.Session("a").await;
        let Run = Fixture.Send(&Session, Input, Input).await;
        let Approval = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let Snapshot = Fixture
                    .Service
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id)
                    .await
                    .unwrap();
                if let Some(Pending) = Snapshot["Approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|Pending| Pending["Status"] == "Pending")
                {
                    break Pending.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        Fixture
            .Service
            .DecidePreparedApproval(
                &ArmillaryServerCore::Caller::LocalOwner,
                Approval["Id"].as_str().unwrap(),
                "Approve",
                Approval["Preview"]["Digest"].as_str(),
            )
            .await
            .unwrap();
        let Expected = if Input == "job-success" {
            RunState::Completed
        } else {
            RunState::Failed
        };
        Fixture.Wait(&Run, &[Expected]).await;
        if Input == "job-success" {
            assert!(
                !Fixture
                    .Service
                    .Store
                    .ActiveJobs(Some(&Session.Id), None)
                    .await
                    .unwrap()
                    .is_empty()
            );
            Fixture
                .Service
                .Lifecycle(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Session.Id,
                    "close",
                )
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if Fixture
                    .Service
                    .Store
                    .ActiveJobs(Some(&Session.Id), None)
                    .await
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let Job = &Fixture
            .Service
            .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id, None)
            .await
            .unwrap()
            .Items[0];
        assert!(matches!(
            Job.State,
            JobState::Cancelled | JobState::ReconcileRequired
        ));
        if Input == "job-success" {
            tokio::time::timeout(Duration::from_secs(5), async {
                while Fixture
                    .Service
                    .Store
                    .Session(&Session.Id)
                    .await
                    .unwrap()
                    .State
                    != SessionState::Closed
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn ConfigurationFormsDiscoverSchemasAndRejectInvalidParametersBeforePublishing() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Path = format!("/Api/V3/Sessions/{}", Session.Id);
    let Before: Value = Fixture
        .Request(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let Catalog: Value = Fixture
        .Request(reqwest::Method::GET, "/Api/V3/Drivers")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let Chat = Catalog["Items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Driver| Driver["Id"] == "vLLM")
        .unwrap();
    assert_eq!(Chat["ModelParametersSchema"]["type"], "object");
    assert_eq!(Chat["ModelParametersSchema"]["additionalProperties"], true);
    let mut Binding = Fixture
        .Service
        .Store
        .Config("Bindings", "brain", 1)
        .await
        .unwrap();
    Binding["Revision"] = json!(2);
    Binding["Parameters"] = json!([]);
    let Response = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Config/Bindings")
        .header("If-Match", "1")
        .json(&Binding)
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_client_error());
    assert_eq!(
        Response.json::<Value>().await.unwrap()["Error"]["Class"],
        "Invalid"
    );
    assert!(
        Fixture
            .Service
            .Store
            .Config("Bindings", "brain", 2)
            .await
            .is_err()
    );
    Binding["Parameters"] = json!({"temperature":0.2});
    assert!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Config/Bindings")
            .header("If-Match", "1")
            .json(&Binding)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let After: Value = Fixture
        .Request(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Before, After);
    assert!(Fixture.Model.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn DeletingAConfigurationNeedsItsRevisionAndNoReferences() {
    let Fixture = Fixture::New(false).await;
    let Delete = |Path: &str| Fixture.Request(reqwest::Method::DELETE, Path);
    let Response = Delete("/Api/V3/Config/Bindings/brain")
        .header("If-Match", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), reqwest::StatusCode::CONFLICT);
    let Fault = Response.json::<Value>().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Config.InUse");
    assert_eq!(
        Fault["Error"]["Params"]["References"],
        json!([{"Kind":"Routes","Id":"brain"}])
    );
    let mut Spare = Fixture
        .Service
        .Store
        .Config("Bindings", "brain", 1)
        .await
        .unwrap();
    Spare["Id"] = json!("spare");
    Fixture
        .Service
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            0,
            Spare,
        )
        .await
        .unwrap();
    let Response = Delete("/Api/V3/Config/Bindings/spare")
        .send()
        .await
        .unwrap();
    assert_eq!(
        Response.json::<Value>().await.unwrap()["Error"]["Code"],
        "Config.ExpectedRevision"
    );
    let Deletion: Value = Delete("/Api/V3/Config/Bindings/spare")
        .header("If-Match", "1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        Deletion,
        json!({"Kind":"Bindings","Id":"spare","Revision":1,
            "Deleted":[{"Kind":"Bindings","Id":"spare","Revision":1}]})
    );
    let Listed: Value = Fixture
        .Request(reqwest::Method::GET, "/Api/V3/Config/Bindings")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        Listed
            .as_array()
            .unwrap()
            .iter()
            .all(|Binding| Binding["Id"] != "spare")
    );
}

#[path = "Service/Crons.rs"]
mod Crons;

/// Issues a key of an owner principal holding every scope and grant.
async fn OwnerKey(Service: &Armillarium::Service) -> String {
    let Access = serde_json::json!({"Scopes": ArmillaryProtocol::Scopes,
        "Grants": {"Models": {"Kind": "All"}, "Recipes": {"Kind": "All"}, "Workspaces": {"Kind": "All"}}});
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    if Service.Principal("owner").await.is_err() {
        Service
            .CreatePrincipal(
                &Owner,
                serde_json::from_value(
                    serde_json::json!({"Id": "owner", "Name": "Owner", "Access": Access}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    Service
        .CreateKey(
            &Owner,
            "owner",
            serde_json::from_value(serde_json::json!({"Name": "test", "Access": Access})).unwrap(),
        )
        .await
        .unwrap()
        .Secret
}

#[tokio::test]
async fn BrowserSessionIsARandomIdentifierBoundToItsOwnCsrfToken() {
    let Fixture = Fixture::New(false).await;
    let Login = || async {
        let Response = Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Auth")
            .send()
            .await
            .unwrap();
        let Cookie = Response
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let Value: Value = Response.json().await.unwrap();
        (Cookie, Value["CsrfToken"].as_str().unwrap().to_string())
    };
    let (First, FirstCsrf) = Login().await;
    let (Second, SecondCsrf) = Login().await;
    assert!(!First.contains(Fixture.Token.trim()));
    assert!(First.contains("; HttpOnly; SameSite=Strict; Path=/Api/V3; Max-Age=43200"));
    assert!(!First.contains("Secure"));
    let Pair = |Cookie: &str| Cookie.split(';').next().unwrap().to_string();
    assert_ne!(Pair(&First), Pair(&Second));
    assert_ne!(FirstCsrf, SecondCsrf);
    let Post = |Cookie: String, Csrf: &str| {
        Fixture
            .Client
            .post(format!("{}/Api/V3/Sessions", Fixture.Url))
            .header("Cookie", Cookie)
            .header("Armillary-Protocol", "3.0")
            .header("X-CSRF-Token", Csrf)
            .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a"}))
    };
    // A CSRF token belongs to one session.
    let Crossed = Post(Pair(&First), &SecondCsrf).send().await.unwrap();
    assert_eq!(Crossed.status(), 403);
    let Fault: Value = Crossed.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Auth.Csrf");
    // A browser command that names no CSRF token is refused the same way.
    let Unnamed = Fixture
        .Client
        .post(format!("{}/Api/V3/Sessions", Fixture.Url))
        .header("Cookie", Pair(&First))
        .header("Armillary-Protocol", "3.0")
        .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(Unnamed.status(), 403);
    let Fault: Value = Unnamed.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Auth.Csrf");
    // An Origin that is not text is no allowed origin.
    let Opaque = Post(Pair(&First), &FirstCsrf)
        .header(
            header::ORIGIN,
            reqwest::header::HeaderValue::from_bytes(b"http://\xff").unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(Opaque.status(), 403);
    let Fault: Value = Opaque.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Auth.Origin");
    assert!(
        Post(Pair(&First), &FirstCsrf)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    // An existing session reads its token again without receiving a new cookie.
    let Again = Fixture
        .Client
        .post(format!("{}/Api/V3/Auth", Fixture.Url))
        .header("Armillary-Protocol", "3.0")
        .header("Cookie", Pair(&First))
        .send()
        .await
        .unwrap();
    assert!(Again.headers().get(header::SET_COOKIE).is_none());
    let Value: Value = Again.json().await.unwrap();
    assert_eq!(Value["CsrfToken"], FirstCsrf.as_str());
    // The local token is not a cookie credential, and neither is an unknown identifier.
    for Cookie in [
        format!("armillarium_session={}", Fixture.Token.trim()),
        format!("armillarium_session={}", "0".repeat(64)),
    ] {
        let Refused = Fixture
            .Client
            .get(format!("{}/Api/V3/Auth", Fixture.Url))
            .header("Armillary-Protocol", "3.0")
            .header("Cookie", Cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(Refused.status(), 401);
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn StaticAssetsCarryFixedHeadersAndUnknownApiPathsAnswerInJson() {
    let Root = tempfile::tempdir().unwrap();
    let Web = Root.path().join("web");
    std::fs::create_dir(&Web).unwrap();
    let Page = b"<!doctype html><title>fixture</title>";
    std::fs::write(Web.join("index.html"), Page).unwrap();
    std::fs::write(
        Web.join("manifest.json"),
        json!({"ProtocolVersion":CurrentProtocolVersion,"Files":{"index.html":ArmillaryServerPorts::Digest(Page)}})
            .to_string(),
    )
    .unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Host.DataDir = Root.path().join("data");
    Config.BrowserKeyFile = Root.path().join("browser.key");
    Config.WebDirectory = Some(Web);
    let Service = Service::New(Config).await.unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder().no_proxy().build().unwrap();
    let Asset = Client
        .get(format!("{Url}/index.html"))
        .send()
        .await
        .unwrap();
    assert_eq!(Asset.status(), 200);
    let Headers = Asset.headers();
    assert_eq!(Headers["x-content-type-options"], "nosniff");
    assert_eq!(Headers["x-frame-options"], "DENY");
    assert_eq!(Headers["referrer-policy"], "no-referrer");
    let Policy = Headers["content-security-policy"].to_str().unwrap();
    assert!(Policy.contains("default-src 'self'") && Policy.contains("frame-ancestors 'none'"));
    for Path in [
        "/api",
        "/api/unknown",
        "/Api/V3/Unknown/Deeper",
        "/Api/V3/Authentication",
    ] {
        for Method in [reqwest::Method::GET, reqwest::Method::POST] {
            let Response = Client
                .request(Method, format!("{Url}{Path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(Response.status(), 404, "{Path}");
            let Fault: Value = Response.json().await.unwrap();
            assert_eq!(Fault["Error"]["Code"], "Request.NotFound", "{Path}");
        }
    }
    // The key that derives CSRF tokens persists with a private mode.
    use std::os::unix::fs::PermissionsExt;
    let Key = Root.path().join("browser.key");
    let Before = std::fs::read(&Key).unwrap();
    assert_eq!(
        std::fs::metadata(&Key).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let Restarted = Service.Config.clone();
    Service.Stop().await;
    Server.abort();
    let _ = Server.await;
    drop(Client);
    drop(Service);
    let Service = Service::New(Restarted).await.unwrap();
    assert_eq!(std::fs::read(&Key).unwrap(), Before);
    Service.Stop().await;
}

#[tokio::test]
async fn CatalogEncodingPreservesTheDocumentAndRespectsNegotiation() {
    use std::io::Read;
    let mut Fixture = Fixture::New(false).await;
    Fixture.Client = reqwest::Client::builder()
        .no_proxy()
        .no_gzip()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let Read = |Encoding| {
        Fixture
            .Request(reqwest::Method::GET, "/Api/V3/Drivers")
            .header(header::ACCEPT_ENCODING, Encoding)
            .send()
    };
    let Plain = Read("identity").await.unwrap();
    assert_eq!(Plain.status(), 200);
    assert!(!Plain.headers().contains_key(header::CONTENT_ENCODING));
    let Original = Plain.bytes().await.unwrap();
    let Compressed = Read("gzip").await.unwrap();
    assert_eq!(Compressed.status(), 200);
    assert_eq!(Compressed.headers()[header::CONTENT_ENCODING], "gzip");
    let Encoded = Compressed.bytes().await.unwrap();
    assert!(Encoded.len() < Original.len());
    let mut Document = Vec::new();
    flate2::read::GzDecoder::new(&Encoded[..])
        .read_to_end(&mut Document)
        .unwrap();
    assert_eq!(Document, Original);
    Fixture.Stop().await;
}

#[tokio::test]
async fn StaticAssetsAreCompressedForClientsThatAcceptIt() {
    use std::io::Read;
    let Root = tempfile::tempdir().unwrap();
    let Web = Root.path().join("web");
    std::fs::create_dir(&Web).unwrap();
    let Page = b"<!doctype html><title>fixture</title>";
    let Script = "export const fixture = 'armillary';\n".repeat(256);
    std::fs::write(Web.join("index.html"), Page).unwrap();
    std::fs::write(Web.join("app.js"), &Script).unwrap();
    let Files = json!({
        "index.html": ArmillaryServerPorts::Digest(Page),
        "app.js": ArmillaryServerPorts::Digest(Script.as_bytes()),
    });
    std::fs::write(
        Web.join("manifest.json"),
        json!({"ProtocolVersion":CurrentProtocolVersion,"Files":Files}).to_string(),
    )
    .unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Host.DataDir = Root.path().join("data");
    Config.BrowserKeyFile = Root.path().join("browser.key");
    Config.WebDirectory = Some(Web);
    let Service = Service::New(Config).await.unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    // The client leaves the encoding to the test, which reads the bytes on the wire.
    let Client = reqwest::Client::builder()
        .no_proxy()
        .no_gzip()
        .build()
        .unwrap();
    let Compressed = Client
        .get(format!("{Url}/app.js"))
        .header("Accept-Encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(Compressed.status(), 200);
    assert_eq!(Compressed.headers()["content-encoding"], "gzip");
    assert_eq!(Compressed.headers()["x-content-type-options"], "nosniff");
    let Bytes = Compressed.bytes().await.unwrap();
    assert!(Bytes.len() < Script.len() / 4);
    let mut Restored = String::new();
    flate2::read::GzDecoder::new(&Bytes[..])
        .read_to_string(&mut Restored)
        .unwrap();
    assert_eq!(Restored, Script);
    let Plain = Client.get(format!("{Url}/app.js")).send().await.unwrap();
    assert!(Plain.headers().get("content-encoding").is_none());
    assert_eq!(Plain.text().await.unwrap(), Script);
    // A path that names no asset answers with the structured fault, whatever the method.
    for Method in [reqwest::Method::GET, reqwest::Method::POST] {
        let Missing = Client
            .request(Method, format!("{Url}/absent.js"))
            .send()
            .await
            .unwrap();
        assert_eq!(Missing.status(), 404);
        let Fault: Value = Missing.json().await.unwrap();
        assert_eq!(Fault["Error"]["Code"], "Request.NotFound");
    }
    Service.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn ProtocolVersionIsJudgedBeforeAuthentication() {
    let Fixture = Fixture::New(false).await;
    let Code = |Response: reqwest::Response| async move {
        let Status = Response.status().as_u16();
        let Fault: Value = Response.json().await.unwrap();
        (Status, Fault["Error"]["Code"].as_str().unwrap().to_string())
    };
    let Unsupported = (501, "Protocol.UnsupportedVersion".to_string());
    // Another version is refused for that reason whoever asks and whatever the path.
    for Path in ["/Api/V3/Sessions", "/Api/V3/Absent", "/Api/V3"] {
        let Anonymous = Fixture
            .Client
            .get(format!("{}{Path}", Fixture.Url))
            .header(ProtocolHeader, "1.0")
            .send()
            .await
            .unwrap();
        assert_eq!(Code(Anonymous).await, Unsupported, "{Path}");
    }
    let Authenticated = Fixture
        .Client
        .get(format!("{}/Api/V3/Sessions", Fixture.Url))
        .bearer_auth(&Fixture.Token)
        .header(ProtocolHeader, "1.0")
        .send()
        .await
        .unwrap();
    let (Status, Fault) = (
        Authenticated.status(),
        Authenticated.json::<Value>().await.unwrap(),
    );
    assert_eq!(Status, 501);
    assert_eq!(Fault["Error"]["Code"], "Protocol.UnsupportedVersion");
    assert_eq!(
        Fault["Error"]["Params"]["Supported"],
        json!([CurrentProtocolVersion])
    );
    // Without the header, authentication is judged first and the version after it.
    let Anonymous = Fixture
        .Client
        .get(format!("{}/Api/V3/Sessions", Fixture.Url))
        .send()
        .await
        .unwrap();
    assert_eq!(Code(Anonymous).await, (401, "Auth.Required".to_string()));
    let Authenticated = Fixture
        .Client
        .get(format!("{}/Api/V3/Sessions", Fixture.Url))
        .bearer_auth(&Fixture.Token)
        .send()
        .await
        .unwrap();
    assert_eq!(Code(Authenticated).await, Unsupported);
    let Absent = Fixture
        .Client
        .get(format!("{}/Api/V3/Absent", Fixture.Url))
        .send()
        .await
        .unwrap();
    assert_eq!(Code(Absent).await, (404, "Request.NotFound".to_string()));
    Fixture.Stop().await;
}

#[tokio::test]
async fn OversizedBodiesAnswerWithTheLimitClassOnEveryRoute() {
    let Fixture = Fixture::New(false).await;
    let Oversized = json!({"padding":"x".repeat(LimitRequestBytes as usize)});
    for Path in ["/Api/V3/Sessions", "/Api/V3/Gateway/Catalog/List"] {
        let Response = Fixture
            .Request(reqwest::Method::POST, Path)
            .json(&Oversized)
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::PAYLOAD_TOO_LARGE, "{Path}");
        let Fault: Value = Response.json().await.unwrap();
        assert_eq!(Fault["Error"]["Code"], "Request.TooLarge", "{Path}");
        assert_eq!(Fault["Error"]["Class"], "Limit", "{Path}");
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn StopSignalClosesEventStreamsAndEndsServingWithinTheGracePeriod() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let (Signal, Signalled) = tokio::sync::oneshot::channel::<()>();
    let Serving = tokio::spawn(Armillarium::Serve(
        Fixture.Service.clone(),
        Listener,
        async {
            let _ = Signalled.await;
        },
    ));
    let Client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut Stream = Client
        .get(format!("{Url}/Api/V3/Sessions/{}/Events", Session.Id))
        .bearer_auth(Fixture.Token.trim())
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap();
    assert_eq!(Stream.status(), 200);
    Signal.send(()).unwrap();
    let Limit = Armillarium::ShutdownGrace / 2;
    tokio::time::timeout(Limit, async {
        while let Ok(Some(_)) = Stream.chunk().await {}
    })
    .await
    .expect("The open event stream ends when the stop signal arrives");
    tokio::time::timeout(Limit, Serving)
        .await
        .expect("Serving ends before the grace period is spent")
        .unwrap()
        .unwrap();
    Fixture.Server.abort();
    Fixture.ModelServer.abort();
}

#[tokio::test]
async fn ArtifactDownloadStreamsVerifiedContentAndEndsShortWhenItDiffers() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    // Several chunks, with a final partial one.
    let Content: Vec<u8> = (0..200_001u32).map(|Index| (Index % 251) as u8).collect();
    let Reference = Fixture
        .Service
        .Store
        .PublishArtifact(
            &Session.Id,
            &Content,
            "application/octet-stream",
            json!({"Kind":"capabilityResult"}),
        )
        .await
        .unwrap();
    let Path = format!(
        "/Api/V3/Artifacts/{}?SessionId={}",
        Reference.Id, Session.Id
    );
    let Response = Fixture
        .Request(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), 200);
    assert_eq!(Response.headers()["Content-Length"], "200001");
    assert_eq!(Response.headers()["Content-Disposition"], "attachment");
    assert_eq!(Response.bytes().await.unwrap(), Content);
    // Same size, different bytes: only the digest can tell.
    let Stored = Fixture
        .Service
        .Config
        .Host
        .DataDir
        .join("artifacts")
        .join(&Reference.Sha256);
    let mut Changed = Content.clone();
    *Changed.last_mut().unwrap() ^= 1;
    std::fs::write(&Stored, &Changed).unwrap();
    if let Ok(Response) = Fixture.Request(reqwest::Method::GET, &Path).send().await {
        assert_eq!(Response.status(), 200);
        if let Ok(Received) = Response.bytes().await {
            assert!(Received.len() < Content.len());
        }
    }
    std::fs::remove_file(&Stored).unwrap();
    let Missing = Fixture
        .Request(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap();
    assert_eq!(Missing.status(), 500);
    let Fault: Value = Missing.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Artifact.Missing");
    Fixture.Stop().await;
}

#[tokio::test]
async fn IdleEventStreamDeliversEventsCommittedAfterItOpened() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let mut Stream = Fixture
        .Client
        .get(format!(
            "{}/Api/V3/Sessions/{}/Events?After={}",
            Fixture.Url, Session.Id, Session.Cursor
        ))
        .bearer_auth(Fixture.Token.trim())
        .header("Armillary-Protocol", "3.0")
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .unwrap();
    assert_eq!(Stream.status(), 200);
    // The stream is waiting with nothing to read when the run starts.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let Run = Fixture.Send(&Session, "no-tool", "after-open").await;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut Bytes = Vec::new();
        loop {
            Bytes.extend_from_slice(&Stream.chunk().await.unwrap().unwrap());
            while let Some(Boundary) = Bytes.windows(2).position(|Pair| Pair == b"\n\n") {
                let Frame = String::from_utf8(Bytes.drain(..Boundary + 2).collect()).unwrap();
                if let Some(Data) = Frame.lines().find_map(|Line| Line.strip_prefix("data: ")) {
                    let Event: Event = serde_json::from_str(Data).unwrap();
                    if Event.Type == "Run.State" && Event.Payload["State"] == "Completed" {
                        assert_eq!(Event.SessionId, Session.Id);
                        assert_eq!(Event.RunId.as_deref(), Some(Run.Id.as_str()));
                        return;
                    }
                }
            }
        }
    })
    .await
    .expect("Events committed after the stream opened reach it");
    Fixture.Stop().await;
}

#[tokio::test]
async fn WorktreeRoutesAnswerWithTheUnavailableFaultOnAHostWithoutWorktrees() {
    let Fixture = Fixture::New(false).await;
    for (Method, Path, Body) in [
        (reqwest::Method::GET, "/Api/V3/Workspaces/a/Worktrees", None),
        (
            reqwest::Method::POST,
            "/Api/V3/Worktrees/W1/Remove",
            Some(json!({"DiscardChanges": true})),
        ),
        (
            reqwest::Method::POST,
            "/Api/V3/Sessions",
            Some(
                json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a","Worktree":{"Name":"feature"}}),
            ),
        ),
    ] {
        let mut Request = Fixture.Request(Method, Path);
        if let Some(Body) = Body {
            Request = Request.json(&Body);
        }
        let Response = Request.send().await.unwrap();
        let Status = Response.status();
        let Fault = Response.json::<Value>().await.unwrap();
        assert_eq!(
            Fault["Error"]["Code"], "Worktree.Unavailable",
            "{Path}: {Fault}"
        );
        assert_eq!(Fault["Error"]["Class"], "Unsupported", "{Path}: {Fault}");
        assert_eq!(Status, 501, "{Path}");
    }
    // An invalid name is refused before the Host is asked.
    let Response = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Sessions")
        .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a","Worktree":{"Name":"Bad Name"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        Response.json::<Value>().await.unwrap()["Error"]["Code"],
        "Request.Invalid"
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn SettingsKindsUseRevisionedConfigurationRoutes() {
    let Fixture = Fixture::New(false).await;
    assert!(
        Fixture
            .Service
            .Host
            .Meta()
            .Features
            .contains(&"LayeredSettings".into())
    );
    for (Kind, Id) in [
        ("GlobalSettings", "Global"),
        ("UserSettings", "LocalOwner"),
        ("WorkspaceSettings", "a"),
    ] {
        let Path = format!("/Api/V3/Config/{Kind}");
        let Body = json!({"Id":Id,"Revision":1,"Instructions":"Example"});
        let Response = Fixture
            .Request(reqwest::Method::POST, &Path)
            .header("If-Match", "0")
            .json(&Body)
            .send()
            .await
            .unwrap();
        assert!(
            Response.status().is_success(),
            "{}",
            Response.text().await.unwrap()
        );
        let List = Fixture
            .Request(reqwest::Method::GET, &Path)
            .send()
            .await
            .unwrap();
        assert!(List.status().is_success());
        assert!(List.text().await.unwrap().contains(Id));
    }
}
