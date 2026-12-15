#[path = "../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use Armillarium::{Config, Service};
use ArmillaryProtocol::*;
use ArmillaryServerCore::{HostExtensions, ModelDriver};
use ArmillaryServerPorts::{
    Context, Digest, EventSink, ModelOutput, Result, TextMessage, ToolSpec,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;

#[path = "ModelDrivers/Candidates.rs"]
mod Candidates;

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

type NativeStore = Arc<Mutex<Option<Arc<ArmillaryServerPorts::Native::NativeResponses>>>>;
struct NativeModel(Arc<Mutex<Vec<Value>>>, NativeStore);
#[async_trait]
impl ModelDriver for NativeModel {
    fn Preflight(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ArmillaryServerPorts::Gateway::Dispatch::ModelRequestCheck> {
        let OutputTokens = Remaining.min(Context.Binding.MaxOutputTokens);
        Ok(ArmillaryServerPorts::Gateway::Dispatch::ModelRequestCheck {
            RequestedTier: None,
            SequenceOutputTokens: None,
            Digest: ArmillaryServerPorts::StableJson::Digest(&json!({
                "Binding":Context.Binding,"Messages":Messages,"Tools":Tools,
                "OutputTokens":OutputTokens,"Controls":Context.Controls
            })),
            OutputTokens,
        })
    }

    fn NativeFormats(&self) -> &'static [&'static str] {
        &["Fixture.Native"]
    }
    fn Manifest(&self) -> DriverManifest {
        serde_json::from_value(
            json!({"Id":"fixtureNative","Version":"1.0.0","Protocol":"native-fixture",
            "Capabilities":["Chat"],"RemoteCancellation":false,
            "InstanceParametersSchema":{"type":"object","additionalProperties":true},
            "ModelParametersSchema":{"type":"object","additionalProperties":true},"ModelRecipes":{"Version":"1","Profiles":["Agent","Candidates"]}}),
        )
        .unwrap()
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"nativeHttpFixture")
    }
    fn ValidateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn ValidateBinding(&self, _: &BackendInstance, _: &ModelBinding) -> Result<()> {
        Ok(())
    }
    async fn Probe(&self, _: &BackendInstance) -> Result<Value> {
        Ok(json!({"Driver":"fixtureNative"}))
    }
    async fn Measure(
        &self,
        Inference: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        Context::Measurement(Inference.Binding, "Utf8Estimate", 16, None, Remaining)
    }
    async fn InferResultMeasured(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::ModelOutcome> {
        if Context.Binding.Recipe.as_ref().unwrap().Profile != "Candidates" {
            return Ok(self
                .Infer(Context, Messages, Tools, Remaining, Events)
                .await?
                .into());
        }
        self.0.lock().await.push(json!({"Candidates":true}));
        let Responses = self.1.lock().await.clone().unwrap();
        let Private = serde_json::from_value(json!({"Version":"1","Events":[{"Data":"candidate response"}],"Continuation":{"Signature":"candidate-private-signature"}})).unwrap();
        let mut Candidates = vec![];
        for Index in 0..2 {
            let Message = Responses
                .Capture(
                    Context,
                    TextMessage("Assistant", format!("option {Index}")),
                    "Fixture.Native",
                    &Private,
                )
                .await?;
            Candidates.push(ModelCandidate {
                Id: format!("choice-{Index}"),
                Index,
                Message,
            });
        }
        Ok(ArmillaryServerPorts::ModelOutcome {
            Result: ModelInferenceResult::Candidates(ModelCandidatesResult {
                Kind: "Candidates".into(),
                Id: "candidate-result".into(),
                Candidates,
            }),
            OutputTokens: 6,
        })
    }
    async fn Infer(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.0
            .lock()
            .await
            .push(json!({"Parameters":Context.Binding.Parameters,"Controls":Context.Controls}));
        Events
            .Emit("Assistant.Delta", json!({"Text":"native reply"}))
            .await?;
        let Responses = self.1.lock().await.clone().unwrap();
        let Message=Responses.Capture(Context,TextMessage("Assistant","native reply"),"Fixture.Native",&serde_json::from_value(json!({"Version":"1","Events":[{"Data":"{\"Signature\":\"server-private-signature\"}"}],"Continuation":{"Signature":"server-private-signature"}})).unwrap()).await?;
        Ok(ModelOutput {
            Message,
            OutputTokens: 3,
        })
    }
}

#[tokio::test]
async fn AuthenticatedServicePreservesNativeConfigurationAndDispatchesRegisteredDriver() {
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
    let Service = Service::NewWithExtensions(
        Config,
        HostExtensions {
            ModelDrivers: vec![Arc::new(NativeModel(Calls.clone(), Responses.clone()))],
            ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    *Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Service.Host.Store.clone())),
    ));
    let Token = OwnerKey(&Service).await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Base = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Task = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder().no_proxy().build().unwrap();
    let Auth = |Method, Path: &str| {
        Client
            .request(Method, format!("{Base}{Path}"))
            .bearer_auth(&Token)
            .header("Armillary-Protocol", "3.0")
    };
    let Catalog: Value = Auth(reqwest::Method::GET, "/Api/V3/Drivers")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        Catalog["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|Manifest| Manifest["Id"] == "fixtureNative"
                && Manifest["ModelParametersSchema"]["additionalProperties"] == true)
    );
    let Parameters = json!({"unlisted_native":{"nested":[null,false,0]},"provider/extension":{"a.b":[]},"structured_outputs":{"json":{"type":"object"}},"top_k":17});
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"native","Revision":1,"Driver":"fixtureNative","Endpoint":"http://127.0.0.1:1","ResourceGroup":"native","MaxConcurrency":1,"Parameters":{}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"native"},"ProviderModel":"opaque","ContextTokens":8192,"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":Parameters,"Recipe":{"Version":"1","Profile":"Agent","Controls":{"topK":{"Kind":"Integer","Minimum":1,"Maximum":100,"Default":17,"Path":"/top_k"}}}}),
        ),
        (
            "Recipes",
            json!({"Id":"Recipe","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":2,"MaxOutputTokens":256,"TimeoutSeconds":30}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Service.Host.Store, "brain", 1).await;
        }
        let Response = Auth(reqwest::Method::POST, &format!("/Api/V3/Config/{Kind}"))
            .header("If-Match", "0")
            .json(&Body)
            .send()
            .await
            .unwrap();
        let Status = Response.status();
        let Result: Value = Response.json().await.unwrap();
        assert!(Status.is_success(), "{Kind}: {Status} {Result}");
    }
    let Session: SessionView = Auth(reqwest::Method::POST, "/Api/V3/Sessions")
        .json(&json!({"Recipe":{"Id":"Recipe","Revision":1},"WorkspaceId":"Project"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Run: RunView = Auth(
        reqwest::Method::POST,
        &format!("/Api/V3/Sessions/{}/Runs", Session.Id),
    )
    .header("Idempotency-Key", "native-http-run")
    .json(&json!({"Input":"Respond.","Controls":{"topK":23}}))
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
            let View = Service
                .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap();
            if View.State == RunState::Completed {
                break;
            }
            assert!(
                matches!(View.State, RunState::Queued | RunState::Running),
                "{View:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *Calls.lock().await,
        vec![json!({"Parameters":Parameters,"Controls":{"topK":23}})]
    );
    assert_eq!(json!(Run.Controls), json!({"topK":23}));
    let Rejected = Auth(
        reqwest::Method::POST,
        &format!("/Api/V3/Sessions/{}/Runs", Session.Id),
    )
    .header("Idempotency-Key", "unknown-control")
    .json(&json!({"Input":"No dispatch.","Controls":{"seed":1}}))
    .send()
    .await
    .unwrap();
    assert!(!Rejected.status().is_success());
    let Error: Value = Rejected.json().await.unwrap();
    assert!(Error.to_string().contains("Controls.Unknown"));
    assert_eq!(Calls.lock().await.len(), 1);
    let Snapshot = Service
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id)
        .await
        .unwrap();
    assert!(!Snapshot.to_string().contains("server-private-signature"));
    let Native = Snapshot["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|Message| Message.get("Native"))
        .unwrap();
    let Path = format!(
        "/Api/V3/Artifacts/{}?SessionId={}",
        Native["Artifact"]["Id"].as_str().unwrap(),
        Session.Id
    );
    let Payload: Value = Auth(reqwest::Method::GET, &Path)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        Payload["Continuation"]["Signature"],
        "server-private-signature"
    );
    assert!(
        !Client
            .get(format!("{Base}{Path}"))
            .header("Armillary-Protocol", "3.0")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Wrong = Path.replace(&Session.Id, "foreign");
    assert!(
        !Auth(reqwest::Method::GET, &Wrong)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    *Responses.lock().await = None;
    Service.Host.Stop().await;
    Task.abort();
}
