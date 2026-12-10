use super::*;
use reqwest::{Method, StatusCode};

/// An authenticated client of one served instance.
struct Caller {
    client: reqwest::Client,
    base: String,
    token: String,
}
impl Caller {
    fn auth(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("Armillary-Protocol", "2.0")
    }
}
/// The paths of one pending selection and of its Run's recovery.
struct Paths {
    root: String,
    detail: String,
    choose: String,
    recover: String,
}
/// Starts a Run whose model answers with candidates and returns it with the
/// selection left pending when the service stops.
async fn runLeftWithPendingSelection(
    config: Config,
    extensions: HostExtensions,
    responses: &NativeStore,
) -> (SessionView, RunView, ModelSelectionSummary) {
    let service = Service::newWithExtensions(config, extensions)
        .await
        .unwrap();
    *responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(service.host.store.clone()),
    )));
    for (kind, body) in [
        (
            "instances",
            json!({"id":"native","revision":1,"driver":"fixtureNative","endpoint":"http://127.0.0.1:1","resourceGroup":"native","maxConcurrency":1,"parameters":{}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"native","revision":1},"providerModel":"opaque","contextTokens":8192,"maxOutputTokens":128,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"},"recipe":{"version":"1","profile":"candidates","candidateSelection":{"kind":"manual"}}}),
        ),
        (
            "recipes",
            json!({"id":"recipe","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":1,"maxOutputTokens":128,"timeoutSeconds":60}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(&service.host.store, "brain", 1).await;
        }
        service
            .host
            .publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
            .await
            .unwrap();
    }
    let session = service
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(
                json!({"recipe":{"id":"recipe","revision":1},"workspaceId":"project"}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let run = service
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session.id,
            "original",
            serde_json::from_value(json!({"input":"choose"})).unwrap(),
        )
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = service
                .host
                .modelCandidateSelections(&ArmillaryHost::Caller::LocalOwner, &session.id, 0)
                .await
                .unwrap();
            if let Some(item) = page.items.first() {
                break item.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    service.host.stop().await;
    drop(service);
    (session, run, pending)
}
/// Reads require authentication, canonical cursors and the owning Session.
async fn readsEnforceAuthCursorsAndScope(caller: &Caller, paths: &Paths, session: &SessionView) {
    let Paths { root, detail, .. } = paths;
    let (client, base) = (&caller.client, &caller.base);
    let auth = |method, path: &str| caller.auth(method, path);
    assert_eq!(
        client
            .get(format!("{base}{root}"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for cursor in ["-1", "01", "9007199254740992"] {
        assert_eq!(
            auth(Method::GET, &format!("{root}?after={cursor}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let page: Value = auth(Method::GET, root)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelSelectionPage", &page).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    let preview: Value = auth(Method::GET, detail)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelSelectionDetail", &preview).unwrap();
    assert!(!preview.to_string().contains("signature"));
    assert!(!preview.to_string().contains("native"));
    assert_eq!(
        auth(Method::GET, &detail.replace(&session.id, "foreign"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn candidateRoutesEnforceAuthScopeDecisionIdentityAndExplicitRecovery() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = Config::initial().unwrap();
    config.bind = "127.0.0.1:0".parse().unwrap();
    config.host.dataDir = directory.path().join("data");
    config.browserKeyFile = directory.path().join("browser.key");
    config
        .host
        .workspaces
        .insert("project".into(), directory.path().into());
    let calls = Arc::new(Mutex::new(vec![]));
    let responses: NativeStore = Arc::new(Mutex::new(None));
    let extensions = || HostExtensions {
        modelDrivers: vec![Arc::new(NativeModel(calls.clone(), responses.clone()))],
        ..HostExtensions::default()
    };
    let (session, run, pending) =
        runLeftWithPendingSelection(config.clone(), extensions(), &responses).await;
    let service = Service::newWithExtensions(config, extensions())
        .await
        .unwrap();
    *responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(service.host.store.clone()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = service.router().unwrap();
    let caller = Caller {
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        base: format!("http://{}", listener.local_addr().unwrap()),
        token: super::ownerKey(&service).await,
    };
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (client, base) = (&caller.client, &caller.base);
    let auth = |method, path: &str| caller.auth(method, path);
    let root = format!("/api/v2/sessions/{}/modelSelections", session.id);
    let detail = format!("{root}/{}", pending.attemptId);
    let paths = Paths {
        choose: format!("{detail}/choose"),
        recover: format!(
            "/api/v2/sessions/{}/runs/{}/recoverCandidates",
            session.id, run.id
        ),
        root,
        detail,
    };
    readsEnforceAuthCursorsAndScope(&caller, &paths, &session).await;
    let Paths {
        choose, recover, ..
    } = &paths;
    let decision = json!({"resultDigest":pending.resultDigest,"candidateId":"choice-1"});
    assert_eq!(
        auth(Method::POST, choose)
            .json(&decision)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let request = json!({"attemptId":pending.attemptId,"resultDigest":pending.resultDigest});
    assert_eq!(
        auth(Method::POST, recover)
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(auth(Method::POST, recover).header("Idempotency-Key", "recover").json(&json!({"attemptId":pending.attemptId,"resultDigest":pending.resultDigest,"modelOverrides":{}})).send().await.unwrap().status(), StatusCode::BAD_REQUEST);
    let accepted: RunView = auth(Method::POST, recover)
        .header("Idempotency-Key", "recover")
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(accepted.id, run.id);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if service
                .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap()
                .state
                == RunState::Running
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let forged = json!({"resultDigest":pending.resultDigest,"candidateId":"choice-1","owner":{"kind":"run"},"epoch":1});
    assert_eq!(
        auth(Method::POST, choose)
            .json(&forged)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    // A browser session without its CSRF token cannot decide.
    let login = auth(Method::POST, "/api/v2/auth").send().await.unwrap();
    let cookie = login.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    assert_eq!(
        client
            .post(format!("{base}{choose}"))
            .header("Armillary-Protocol", "2.0")
            .header("Cookie", cookie)
            .json(&decision)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    for _ in 0..2 {
        let selected: Value = auth(Method::POST, choose)
            .json(&decision)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(selected["candidateId"], "choice-1");
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = service
                .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap();
            if view.state == RunState::Completed {
                break;
            }
            assert!(
                matches!(view.state, RunState::Running | RunState::Queued),
                "{view:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let replay: RunView = auth(Method::POST, recover)
        .header("Idempotency-Key", "recover")
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay, accepted);
    assert_eq!(
        auth(Method::POST, choose)
            .json(&json!({"resultDigest":pending.resultDigest,"candidateId":"choice-0"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(calls.lock().await.len(), 1);
    *responses.lock().await = None;
    service.host.stop().await;
    task.abort();
}
