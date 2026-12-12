use super::*;
use reqwest::{Method, StatusCode};

/// An authenticated client of one served instance.
struct Caller {
    Client: reqwest::Client,
    Base: String,
    Token: String,
}
impl Caller {
    fn Auth(&self, Method: Method, Path: &str) -> reqwest::RequestBuilder {
        self.Client
            .request(Method, format!("{}{Path}", self.Base))
            .bearer_auth(&self.Token)
            .header("Armillary-Protocol", "3.0")
    }
}
/// The paths of one pending selection and of its Run's recovery.
struct Paths {
    Root: String,
    Detail: String,
    Choose: String,
    Recover: String,
}
/// Starts a Run whose model answers with candidates and returns it with the
/// selection left pending when the service stops.
async fn RunLeftWithPendingSelection(
    Config: Config,
    Extensions: HostExtensions,
    Responses: &NativeStore,
) -> (SessionView, RunView, ModelSelectionSummary) {
    let Service = Service::NewWithExtensions(Config, Extensions)
        .await
        .unwrap();
    *Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Service.Host.Store.clone())),
    ));
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"native","Revision":1,"Driver":"fixtureNative","Endpoint":"http://127.0.0.1:1","ResourceGroup":"native","MaxConcurrency":1,"Parameters":{}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"native"},"ProviderModel":"opaque","ContextTokens":8192,"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Candidates","CandidateSelection":{"Kind":"Manual"}}}),
        ),
        (
            "Recipes",
            json!({"Id":"Recipe","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":1,"MaxOutputTokens":128,"TimeoutSeconds":60}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Service.Host.Store, "brain", 1).await;
        }
        Service
            .Host
            .PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    let Session = Service
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(
                json!({"Recipe":{"Id":"Recipe","Revision":1},"WorkspaceId":"Project"}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let Run = Service
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            "original",
            serde_json::from_value(json!({"Input":"choose"})).unwrap(),
        )
        .await
        .unwrap();
    let Pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Page = Service
                .Host
                .ModelCandidateSelections(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id, 0)
                .await
                .unwrap();
            if let Some(Item) = Page.Items.first() {
                break Item.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    Service.Host.Stop().await;
    drop(Service);
    (Session, Run, Pending)
}
/// Reads require authentication, canonical cursors and the owning Session.
async fn ReadsEnforceAuthCursorsAndScope(Caller: &Caller, Paths: &Paths, Session: &SessionView) {
    let Paths { Root, Detail, .. } = Paths;
    let (Client, Base) = (&Caller.Client, &Caller.Base);
    let Auth = |Method, Path: &str| Caller.Auth(Method, Path);
    assert_eq!(
        Client
            .get(format!("{Base}{Root}"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for Cursor in ["-1", "01", "9007199254740992"] {
        assert_eq!(
            Auth(Method::GET, &format!("{Root}?After={Cursor}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let Page: Value = Auth(Method::GET, Root)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelSelectionPage", &Page).unwrap();
    assert_eq!(Page["Items"].as_array().unwrap().len(), 1);
    let Preview: Value = Auth(Method::GET, Detail)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelSelectionDetail", &Preview).unwrap();
    assert!(!Preview.to_string().contains("signature"));
    assert!(!Preview.to_string().contains("native"));
    assert_eq!(
        Auth(Method::GET, &Detail.replace(&Session.Id, "foreign"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn CandidateRoutesEnforceAuthScopeDecisionIdentityAndExplicitRecovery() {
    let Directory = tempfile::tempdir().unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Bind = "127.0.0.1:0".parse().unwrap();
    Config.Host.DataDir = Directory.path().join("data");
    Config.BrowserKeyFile = Directory.path().join("browser.key");
    Config
        .Host
        .Workspaces
        .insert("Project".into(), Directory.path().into());
    let Calls = Arc::new(Mutex::new(vec![]));
    let Responses: NativeStore = Arc::new(Mutex::new(None));
    let Extensions = || HostExtensions {
        ModelDrivers: vec![Arc::new(NativeModel(Calls.clone(), Responses.clone()))],
        ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
    };
    let (Session, Run, Pending) =
        RunLeftWithPendingSelection(Config.clone(), Extensions(), &Responses).await;
    let Service = Service::NewWithExtensions(Config, Extensions())
        .await
        .unwrap();
    *Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Service.Host.Store.clone())),
    ));
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Router = Service.Router().unwrap();
    let Caller = Caller {
        Client: reqwest::Client::builder().no_proxy().build().unwrap(),
        Base: format!("http://{}", Listener.local_addr().unwrap()),
        Token: super::OwnerKey(&Service).await,
    };
    let Task = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let (Client, Base) = (&Caller.Client, &Caller.Base);
    let Auth = |Method, Path: &str| Caller.Auth(Method, Path);
    let Root = format!("/Api/V3/Sessions/{}/ModelSelections", Session.Id);
    let Detail = format!("{Root}/{}", Pending.AttemptId);
    let Paths = Paths {
        Choose: format!("{Detail}/Choose"),
        Recover: format!(
            "/Api/V3/Sessions/{}/Runs/{}/RecoverCandidates",
            Session.Id, Run.Id
        ),
        Root,
        Detail,
    };
    ReadsEnforceAuthCursorsAndScope(&Caller, &Paths, &Session).await;
    let Paths {
        Choose, Recover, ..
    } = &Paths;
    let Decision = json!({"ResultDigest":Pending.ResultDigest,"CandidateId":"choice-1"});
    assert_eq!(
        Auth(Method::POST, Choose)
            .json(&Decision)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let Request = json!({"AttemptId":Pending.AttemptId,"ResultDigest":Pending.ResultDigest});
    assert_eq!(
        Auth(Method::POST, Recover)
            .json(&Request)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(Auth(Method::POST, Recover).header("Idempotency-Key", "recover").json(&json!({"AttemptId":Pending.AttemptId,"ResultDigest":Pending.ResultDigest,"ModelOverrides":{}})).send().await.unwrap().status(), StatusCode::BAD_REQUEST);
    let Accepted: RunView = Auth(Method::POST, Recover)
        .header("Idempotency-Key", "recover")
        .json(&Request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Accepted.Id, Run.Id);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if Service
                .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap()
                .State
                == RunState::Running
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Forged = json!({"ResultDigest":Pending.ResultDigest,"CandidateId":"choice-1","Owner":{"Kind":"Run"},"Epoch":1});
    assert_eq!(
        Auth(Method::POST, Choose)
            .json(&Forged)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    // A browser session without its CSRF token cannot decide.
    let Login = Auth(Method::POST, "/Api/V3/Auth").send().await.unwrap();
    let Cookie = Login.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    assert_eq!(
        Client
            .post(format!("{Base}{Choose}"))
            .header("Armillary-Protocol", "3.0")
            .header("Cookie", Cookie)
            .json(&Decision)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    for _ in 0..2 {
        let Selected: Value = Auth(Method::POST, Choose)
            .json(&Decision)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(Selected["CandidateId"], "choice-1");
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let View = Service
                .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap();
            if View.State == RunState::Completed {
                break;
            }
            assert!(
                matches!(View.State, RunState::Running | RunState::Queued),
                "{View:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Replay: RunView = Auth(Method::POST, Recover)
        .header("Idempotency-Key", "recover")
        .json(&Request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Replay, Accepted);
    assert_eq!(
        Auth(Method::POST, Choose)
            .json(&json!({"ResultDigest":Pending.ResultDigest,"CandidateId":"choice-0"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(Calls.lock().await.len(), 1);
    *Responses.lock().await = None;
    Service.Host.Stop().await;
    Task.abort();
}
