#[path = "../../../vendor/armillaryRuntime/crates/host/tests/support/modelRoutes.rs"]
mod modelRoutes;
use armillarium::{Config, Service};
use armillaryCore::{EventSink, ModelOutput, Result, ToolSpec, context, digest, textMessage};
use armillaryHost::{HostExtensions, ModelDriver};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

#[path = "modelDrivers/candidates.rs"]
mod candidates;

/// Issues a key of an owner principal holding every scope and grant.
async fn ownerKey(service: &armillarium::Service) -> String {
    let access = serde_json::json!({"scopes": armillaryProtocol::SCOPES,
        "grants": {"models": {"kind": "all"}, "recipes": {"kind": "all"}, "workspaces": {"kind": "all"}}});
    let owner = armillaryHost::Caller::LocalOwner;
    if service.principal("owner").await.is_err() {
        service
            .createPrincipal(
                &owner,
                serde_json::from_value(
                    serde_json::json!({"id": "owner", "name": "Owner", "access": access}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    service
        .createKey(
            &owner,
            "owner",
            serde_json::from_value(serde_json::json!({"name": "test", "access": access})).unwrap(),
        )
        .await
        .unwrap()
        .secret
}

type NativeStore = Arc<Mutex<Option<Arc<armillaryCore::native::NativeResponses>>>>;
struct NativeModel(Arc<Mutex<Vec<Value>>>, NativeStore);
#[async_trait]
impl ModelDriver for NativeModel {
    fn preflight(
        &self,
        context: &armillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<armillaryCore::gateway::dispatch::ModelRequestCheck> {
        let outputTokens = remaining.min(context.binding.maxOutputTokens);
        Ok(armillaryCore::gateway::dispatch::ModelRequestCheck {
            sequenceOutputTokens: None,
            digest: armillaryCore::stableJson::digest(&json!({
                "binding":context.binding,"messages":messages,"tools":tools,
                "outputTokens":outputTokens,"controls":context.controls
            })),
            outputTokens,
        })
    }

    fn nativeFormats(&self) -> &'static [&'static str] {
        &["fixture.native"]
    }
    fn manifest(&self) -> DriverManifest {
        serde_json::from_value(
            json!({"id":"fixtureNative","version":"1.0.0","protocol":"native-fixture",
            "capabilities":["chat"],"remoteCancellation":false,
            "instanceParametersSchema":{"type":"object","additionalProperties":true},
            "modelParametersSchema":{"type":"object","additionalProperties":true},"modelRecipes":{"version":"1","profiles":["agent","candidates"]}}),
        )
        .unwrap()
    }
    fn implementationDigest(&self) -> String {
        digest(b"nativeHttpFixture")
    }
    fn validateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn validateBinding(&self, _: &BackendInstance, _: &ModelBinding) -> Result<()> {
        Ok(())
    }
    async fn probe(&self, _: &BackendInstance) -> Result<Value> {
        Ok(json!({"driver":"fixtureNative"}))
    }
    async fn measure(
        &self,
        inference: &armillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement> {
        context::measurement(inference.binding, "utf8Estimate", 16, None, remaining)
    }
    async fn inferResultMeasured(
        &self,
        context: &armillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<armillaryCore::ModelOutcome> {
        if context.binding.recipe.as_ref().unwrap().profile != "candidates" {
            return Ok(self
                .infer(context, messages, tools, remaining, events)
                .await?
                .into());
        }
        self.0.lock().await.push(json!({"candidates":true}));
        let responses = self.1.lock().await.clone().unwrap();
        let private = serde_json::from_value(json!({"version":"1","events":[{"data":"candidate response"}],"continuation":{"signature":"candidate-private-signature"}})).unwrap();
        let mut candidates = vec![];
        for index in 0..2 {
            let message = responses
                .capture(
                    context,
                    textMessage("assistant", format!("option {index}")),
                    "fixture.native",
                    &private,
                )
                .await?;
            candidates.push(ModelCandidate {
                id: format!("choice-{index}"),
                index,
                message,
            });
        }
        Ok(armillaryCore::ModelOutcome {
            result: ModelInferenceResult::Candidates(ModelCandidatesResult {
                kind: "candidates".into(),
                id: "candidate-result".into(),
                candidates,
            }),
            outputTokens: 6,
        })
    }
    async fn infer(
        &self,
        context: &armillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.0
            .lock()
            .await
            .push(json!({"parameters":context.binding.parameters,"controls":context.controls}));
        events
            .emit("assistant.delta", json!({"text":"native reply"}))
            .await?;
        let responses = self.1.lock().await.clone().unwrap();
        let message=responses.capture(context,textMessage("assistant","native reply"),"fixture.native",&serde_json::from_value(json!({"version":"1","events":[{"data":"{\"signature\":\"server-private-signature\"}"}],"continuation":{"signature":"server-private-signature"}})).unwrap()).await?;
        Ok(ModelOutput {
            message,
            outputTokens: 3,
        })
    }
}

#[tokio::test]
async fn authenticatedServicePreservesNativeConfigurationAndDispatchesRegisteredDriver() {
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
    let service = Service::newWithExtensions(
        config,
        HostExtensions {
            modelDrivers: vec![Arc::new(NativeModel(calls.clone(), responses.clone()))],
            ..HostExtensions::default()
        },
    )
    .await
    .unwrap();
    *responses.lock().await = Some(Arc::new(armillaryCore::native::NativeResponses::new(
        Arc::new(service.host.store.clone()),
    )));
    let token = ownerKey(&service).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = service.router().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = |method, path: &str| {
        client
            .request(method, format!("{base}{path}"))
            .bearer_auth(&token)
            .header("Armillary-Protocol", "2.0")
    };
    let catalog: Value = auth(reqwest::Method::GET, "/api/v2/drivers")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        catalog["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|manifest| manifest["id"] == "fixtureNative"
                && manifest["modelParametersSchema"]["additionalProperties"] == true)
    );
    let parameters = json!({"unlisted_native":{"nested":[null,false,0]},"provider/extension":{"a.b":[]},"structured_outputs":{"json":{"type":"object"}},"top_k":17});
    for (kind, body) in [
        (
            "instances",
            json!({"id":"native","revision":1,"driver":"fixtureNative","endpoint":"http://127.0.0.1:1","resourceGroup":"native","maxConcurrency":1,"parameters":{}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"native","revision":1},"providerModel":"opaque","contextTokens":8192,"maxOutputTokens":128,"capabilities":["chat"],"parameters":parameters,"recipe":{"version":"1","profile":"agent","controls":{"topK":{"kind":"integer","minimum":1,"maximum":100,"default":17,"path":"/top_k"}}}}),
        ),
        (
            "recipes",
            json!({"id":"recipe","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":2,"maxOutputTokens":256,"timeoutSeconds":30}}),
        ),
    ] {
        if kind == "recipes" {
            crate::modelRoutes::single(&service.host.store, "brain", 1).await;
        }
        let response = auth(reqwest::Method::POST, &format!("/api/v2/config/{kind}"))
            .header("If-Match", "0")
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        let result: Value = response.json().await.unwrap();
        assert!(status.is_success(), "{kind}: {status} {result}");
    }
    let session: SessionView = auth(reqwest::Method::POST, "/api/v2/sessions")
        .json(&json!({"recipe":{"id":"recipe","revision":1},"workspaceId":"project"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: RunView = auth(
        reqwest::Method::POST,
        &format!("/api/v2/sessions/{}/runs", session.id),
    )
    .header("Idempotency-Key", "native-http-run")
    .json(&json!({"input":"Respond.","controls":{"topK":23}}))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = service
                .run(&armillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap();
            if view.state == RunState::Completed {
                break;
            }
            assert!(
                matches!(view.state, RunState::Queued | RunState::Running),
                "{view:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *calls.lock().await,
        vec![json!({"parameters":parameters,"controls":{"topK":23}})]
    );
    assert_eq!(json!(run.controls), json!({"topK":23}));
    let rejected = auth(
        reqwest::Method::POST,
        &format!("/api/v2/sessions/{}/runs", session.id),
    )
    .header("Idempotency-Key", "unknown-control")
    .json(&json!({"input":"No dispatch.","controls":{"seed":1}}))
    .send()
    .await
    .unwrap();
    assert!(!rejected.status().is_success());
    let error: Value = rejected.json().await.unwrap();
    assert!(error.to_string().contains("controls.unknown"));
    assert_eq!(calls.lock().await.len(), 1);
    let snapshot = service
        .host
        .snapshot(&armillaryHost::Caller::LocalOwner, &session.id)
        .await
        .unwrap();
    assert!(!snapshot.to_string().contains("server-private-signature"));
    let native = snapshot["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|message| message.get("native"))
        .unwrap();
    let path = format!(
        "/api/v2/artifacts/{}?sessionId={}",
        native["artifact"]["id"].as_str().unwrap(),
        session.id
    );
    let payload: Value = auth(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        payload["continuation"]["signature"],
        "server-private-signature"
    );
    assert!(
        !client
            .get(format!("{base}{path}"))
            .header("Armillary-Protocol", "2.0")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let wrong = path.replace(&session.id, "foreign");
    assert!(
        !auth(reqwest::Method::GET, &wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    *responses.lock().await = None;
    service.host.stop().await;
    task.abort();
}
