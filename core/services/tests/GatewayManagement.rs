use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig, HostExtensions, ModelDriver};
use ArmillaryServerPorts::{EventSink, Fault, ModelOutput, Result, ToolSpec};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

async fn Fixture() -> (tempfile::TempDir, Arc<Host>) {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir":Dir.path().join("data"),
        "Secrets":{"accountA":Dir.path().join("accountA"),"account-b":Dir.path().join("account-b")}
    }))
    .unwrap();
    let Host = Host::Open(
        Config,
        HostExtensions {
            ModelDrivers: vec![Arc::new(NativeCatalogDriver)],
            ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    (Dir, Host)
}
struct NativeCatalogDriver;
#[async_trait]
impl ModelDriver for NativeCatalogDriver {
    fn Manifest(&self) -> DriverManifest {
        serde_json::from_value(
            json!({"Id":"nativeCatalog","Version":"1.0.0","Protocol":"test-native",
            "Capabilities":["Chat"],"RemoteCancellation":false,
            "ModelRecipes":{"Version":"1","Profiles":["Agent"]}}),
        )
        .unwrap()
    }
    fn ImplementationDigest(&self) -> String {
        ArmillaryServerPorts::Digest(b"catalog-test-driver")
    }
    fn ValidateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn ValidateBinding(&self, Instance: &BackendInstance, Binding: &ModelBinding) -> Result<()> {
        ArmillaryDrivers::Recipes::ValidateBinding(&self.Manifest(), Instance, Binding)
    }
    async fn Probe(&self, _: &BackendInstance) -> Result<Value> {
        Err(Fault::New("test.noProbe", "Management must not probe"))
    }
    async fn Measure(
        &self,
        _: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> Result<ContextMeasurement> {
        Err(Fault::New("test.noInference", "Management must not infer"))
    }
    async fn Infer(
        &self,
        _: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        Err(Fault::New("test.noInference", "Management must not infer"))
    }
}
async fn Catalog(Host: &Host, Kind: &str, Value: Value) -> Value {
    Host.Gateway
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Catalog/Publish",
            json!({
                "ExpectedRevision":Value["Revision"].as_u64().unwrap()-1,
                "Configuration":{"Kind":Kind,"Value":Value}
            }),
        )
        .await
        .unwrap()
}
fn Instance(Id: &str, Endpoint: &str) -> Value {
    json!({"Id":Id,"Revision":1,"Driver":"vLLM","Endpoint":Endpoint,
        "SecretRef":Id,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})
}
fn Binding(Id: &str, Instance: &str, Revision: u64) -> Value {
    json!({"Id":Id,"Revision":Revision,"Instance":{"Id":Instance},
        "ProviderModel":"same-model","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],
        "Parameters":{"temperature":0.3,"provider_extension":{"preserved":true}},"Recipe":{"Version":"1","Profile":"Agent"}})
}

#[tokio::test]
async fn BoundedCurrentRostersKeepAccountsNativeParametersAndHistoryDistinct() {
    let (_Dir, Host) = Fixture().await;
    for Id in ["accountA", "account-b"] {
        let mut Created = Instance(Id, "http://127.0.0.1:9");
        Created["Driver"] = json!("nativeCatalog");
        Catalog(&Host, "Instances", Created).await;
    }
    for Id in ["one", "two", "three"] {
        Catalog(&Host, "Bindings", Binding(Id, "accountA", 1)).await;
    }
    Catalog(&Host, "Bindings", Binding("one", "account-b", 2)).await;
    let Page = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Rosters/List",
            json!({"Instance":{"Id":"accountA","Revision":1},"Limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(Page["Items"][0]["Value"]["Id"], "three");
    assert_eq!(
        Page["Items"][0]["Value"]["Parameters"]["provider_extension"]["preserved"],
        true
    );
    let Next = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Rosters/List",
            json!({"Instance":{"Id":"accountA","Revision":1},"Limit":1,"AfterId":Page["NextId"]}),
        )
        .await
        .unwrap();
    assert_eq!(Next["Items"][0]["Value"]["Id"], "two");
    assert!(Next.get("NextId").is_none());
    let Other = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Rosters/List",
            json!({"Instance":{"Id":"account-b","Revision":1},"Limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(Other["Items"][0]["Value"]["Id"], "one");
    let Old = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Catalog/Read",
            json!({"Kind":"Bindings","Reference":{"Id":"one","Revision":1}}),
        )
        .await
        .unwrap();
    assert_eq!(Old["Value"]["Instance"]["Id"], "accountA");
    // Bindings name their instance by ID, so the filter ignores the instance revision.
    assert_eq!(
        Host.Store
            .GatewayCatalog(&GatewayCatalogQuery {
                Kind: "Bindings".into(),
                Limit: 1,
                AfterId: None,
                Instance: Some(VersionRef {
                    Id: "accountA".into(),
                    Revision: u64::MAX
                }),
            })
            .await
            .unwrap()
            .NextId
            .as_deref(),
        Some("three")
    );
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Catalog/List",
            json!({"Kind":"Instances","Limit":201})
        )
        .await
        .unwrap_err()
        .Code,
        "Request.Invalid"
    );
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Catalog/List",
            json!({"Kind":"Instances","Limit":1,"Instance":{"Id":"accountA","Revision":1}})
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.Invalid"
    );
    let Bad = json!({"Kind":"Bindings","Value":Binding("Invalid","missing",1)});
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Catalog/Publish",
            json!({"ExpectedRevision":0,"Configuration":Bad})
        )
        .await
        .unwrap_err()
        .Code,
        "Config.Missing"
    );
    Host.Stop().await;
}

#[tokio::test]
async fn StatusReadsDoNotProbeOrExposeCredentialsAndDoNotCertifyCapabilities() {
    use axum::{Router, routing::get};
    let Calls = Arc::new(AtomicUsize::new(0));
    let ServerCalls = Calls.clone();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route(
                "/v1/models",
                // The list comes in two pages; the second continues after the first page's last ID.
                get(
                    move |axum::extract::Query(Query): axum::extract::Query<
                        std::collections::HashMap<String, String>,
                    >| {
                        ServerCalls.fetch_add(1, Ordering::SeqCst);
                        async move {
                            axum::Json(match Query.get("after").map(String::as_str) {
                                None => json!({"data":[{"id":"discovered"}],"has_more":true}),
                                Some("discovered") => {
                                    json!({"data":[{"id":"paged"}],"has_more":false})
                                }
                                Some(_) => json!({"data":[]}),
                            })
                        }
                    },
                ),
            ),
        )
        .await
        .unwrap();
    });
    let (Dir, Host) = Fixture().await;
    Catalog(&Host, "Instances", Instance("accountA", &Endpoint)).await;
    let Query = json!({"Instance":{"Id":"accountA","Revision":1}});
    let State = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances/Status",
            Query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(State["Implemented"], true);
    assert_eq!(State["Credential"]["Configured"], true);
    assert_eq!(State["Ready"], false);
    assert_eq!(State["Health"], "Unknown");
    assert_eq!(State["Verification"], "Unverified");
    assert_eq!(Calls.load(Ordering::SeqCst), 0);
    let Key = "test-credential-never-returned";
    std::fs::write(Dir.path().join("accountA"), Key).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            Dir.path().join("accountA"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let State = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances/Status",
            Query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(State["Ready"], true);
    assert!(!State.to_string().contains(Key));
    assert!(
        !State
            .to_string()
            .contains(&Dir.path().to_string_lossy().to_string())
    );
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances/Probe",
            Query.clone()
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.ProbeDisabled"
    );
    Host.GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, "Configurations/Publish",json!({"OperationId":"enable-probe","ExpectedRevision":0,"Configuration":{"Kind":"InstancePolicies","Value":{
        "Id":"probe-policy","Revision":1,"Instance":{"Id":"accountA"},"Enabled":true,"Rate":{"Concurrent":2},"Probe":{"Enabled":true,"IntervalSeconds":60}}}})).await.unwrap();
    let Probe = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances/Probe",
            Query.clone(),
        )
        .await
        .unwrap();
    let Rates = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Rates/List",
            json!({"Offset":0,"Limit":20}),
        )
        .await
        .unwrap();
    assert_eq!(Rates["Items"][0]["Id"], "accountA");
    assert_eq!(Rates["Items"][0]["Rate"]["Concurrent"], 2);
    assert_eq!(Rates["Items"][0]["Usage"]["RequestsPerMinute"], 1);
    assert_eq!(Rates["Items"][0]["Usage"]["Concurrent"], 0);
    assert_eq!(
        Probe["Observation"]["Models"],
        json!(["discovered", "paged"])
    );
    let State = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances/Status",
            Query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(State["Health"], "Healthy");
    assert_eq!(State["Verification"], "Unverified");
    let Health = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Health/Read",
            Query,
        )
        .await
        .unwrap();
    assert_eq!(Health["Successful"], 0);
    assert_eq!(Health["LastProbeOk"], true);
    assert_eq!(Calls.load(Ordering::SeqCst), 2);
    let Usage=Host.GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, "Usage/Query",json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991u64,"Limit":2,"InstanceId":"accountA"})).await.unwrap();
    assert_eq!(Usage["Items"].as_array().unwrap().len(), 1);
    assert!(!Usage.to_string().contains(Key));
    assert!(
        Host.Sessions(&ArmillaryServerCore::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    Host.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn ManagementPreservesConditionalWritesAndCannotEditExecutionFacts() {
    let (_Dir, Host) = Fixture().await;
    let Input = json!({"OperationId":"publish-policy","ExpectedRevision":0,"Configuration":{"Kind":"Policies","Value":{
        "Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":30000,"MaxQueued":32}}});
    let First = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Input.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Input.clone()
        )
        .await
        .unwrap(),
        First
    );
    let mut Changed = Input;
    Changed["Configuration"]["Value"]["MaxQueued"] = json!(1);
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Changed
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.OperationConflict"
    );
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "attempts/settle",
            json!({})
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.OperationNotFound"
    );
    let Page = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/List",
            json!({"Kind":"Policies","Limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(Page["Items"], json!([First]));
    Host.Stop().await;
    assert_eq!(
        Host.GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            json!({"OperationId":"Stopped","ExpectedRevision":0,"Configuration":First})
        )
        .await
        .unwrap_err()
        .Code,
        "Server.Stopping"
    );
}

/// Longest wait for a probe that another task already claimed to reach the backend.
const ProbeHeaderWait: std::time::Duration = std::time::Duration::from_secs(10);

#[tokio::test]
async fn ManagedCredentialsRotateActualNativeHeadersWithoutEnteringTheCatalogOrLedger() {
    use axum::{Router, http::HeaderMap, routing::get};
    let Seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let Headers = Seen.clone();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route(
                "/v1/models",
                get(move |HeaderMap: HeaderMap| {
                    Headers
                        .lock()
                        .unwrap()
                        .push(HeaderMap["authorization"].to_str().unwrap().to_owned());
                    async { axum::Json(json!({"data":[]})) }
                }),
            ),
        )
        .await
        .unwrap();
    });
    let (_Dir, Host) = Fixture().await;
    let Reference = "managed:rotation-test";
    let Old = "old-native-key-private";
    let New = "new-native-key-private";
    let First =
        json!({"SecretRef":Reference,"ExpectedRevision":0,"OperationId":"Create","Value":Old});
    let Receipt = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Credentials/Write",
            First.clone(),
        )
        .await
        .unwrap();
    assert_eq!(Receipt["AppliedRevision"], 1);
    assert_eq!(Receipt["Status"]["Writable"], true);
    for (Id, Key) in [("First", Old), ("Second", New)] {
        if Id == "Second" {
            Host.GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, "Credentials/Write", json!({"SecretRef":Reference,"ExpectedRevision":1,"OperationId":"rotate","Value":New})).await.unwrap();
            let Replay = Host
                .GatewayOperation(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    "Credentials/Write",
                    First.clone(),
                )
                .await
                .unwrap();
            assert_eq!(Replay["AppliedRevision"], 1);
            assert_eq!(Replay["Status"]["Revision"], 2);
        }
        let mut Value = Instance(Id, &Endpoint);
        Value["SecretRef"] = json!(Reference);
        Catalog(&Host, "Instances", Value).await;
        Host.GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, "Configurations/Publish", json!({"OperationId":Id,"ExpectedRevision":0,"Configuration":{"Kind":"InstancePolicies","Value":{
            "Id":Id,"Revision":1,"Instance":{"Id":Id},"Enabled":true,"Probe":{"Enabled":true,"IntervalSeconds":60}
        }}})).await.unwrap();
        let Query = json!({"Instance":{"Id":Id,"Revision":1}});
        let Status = Host
            .GatewayOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Instances/Status",
                Query.clone(),
            )
            .await
            .unwrap();
        assert_eq!(Status["Ready"], true);
        // The scheduled scan and this request enter the same interval gate; whichever claims it sends the probe.
        if let Err(Error) = Host
            .GatewayOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Instances/Probe",
                Query,
            )
            .await
        {
            assert_eq!(Error.Code, "Gateway.ProbeInterval");
        }
        let Expected = format!("Bearer {Key}");
        tokio::time::timeout(ProbeHeaderWait, async {
            while Seen.lock().unwrap().last() != Some(&Expected) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the probe carried the current credential");
    }
    for (Operation, Input) in [
        ("Catalog/List", json!({"Kind":"Instances","Limit":10})),
        (
            "Usage/Query",
            json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991u64,"Limit":10}),
        ),
        ("Credentials/Status", json!({"SecretRef":Reference})),
    ] {
        let Output = Host
            .GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, Operation, Input)
            .await
            .unwrap()
            .to_string();
        assert!(!Output.contains(Old) && !Output.contains(New));
    }
    let Error = Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Credentials/Write",
            json!({"SecretRef":Reference,"OperationId":"Invalid","Value":New,"extra":Old}),
        )
        .await
        .unwrap_err();
    assert!(!format!("{Error:?}").contains(Old));
    assert!(!format!("{Error:?}").contains(New));
    Host.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn ServiceDirectoryOwnsConnectionsAndRestrictsBillingPublication() {
    let (_Dir, Host) = Fixture().await;
    let Owner = &ArmillaryServerCore::Caller::LocalOwner;
    let Directory = Host.Configuration.Services().await.unwrap();
    assert!(
        Directory
            .LanguageModels
            .Drivers
            .contains(&"nativeCatalog".into())
    );
    assert!(
        Directory
            .SpecializedInference
            .Drivers
            .contains(&"ComfyUI".into())
    );
    assert!(Directory.MailAccounts.Drivers.contains(&"JMAP".into()));
    assert_eq!(
        Directory.KnowledgeSources.Drivers,
        [
            "Confluence",
            "Elasticsearch",
            "GitLab",
            "Markdown",
            "MediaWiki",
            "Notion",
            "RAGFlow"
        ]
    );
    for Driver in &Directory.KnowledgeSources.Drivers {
        assert!(!Directory.SpecializedInference.Drivers.contains(Driver));
        assert!(!Directory.LanguageModels.Drivers.contains(Driver));
    }
    let mut Account = json!({"Id":"mailbox","Revision":1,"Driver":"JMAP","Endpoint":"http://127.0.0.1:9","ResourceGroup":"mail","MaxConcurrency":1,"Parameters":{}});
    Catalog(&Host, "Instances", Account.clone()).await;
    Account["Revision"] = json!(2);
    Account["DisplayName"] = json!("Personal");
    Catalog(&Host, "Instances", Account.clone()).await;
    let Directory = Host.Configuration.Services().await.unwrap();
    assert_eq!(
        json!(Directory.MailAccounts.Items),
        json!([{"Id":"mailbox","Revision":2,"DisplayName":"Personal","Driver":"JMAP"}])
    );
    assert!(Directory.LanguageModels.Items.is_empty());
    assert!(Directory.SpecializedInference.Items.is_empty());
    let Mutate = |Operation, Request| Host.GatewayOperation(Owner, Operation, Request);
    let Currency =
        json!({"Kind":"Instance","InstanceId":"mailbox","Revision":1,"BillingCurrency":"USD"});
    let Rejected = Mutate("Billing/Publish", Currency).await.unwrap_err();
    assert_eq!(Rejected.Params["Driver"], "JMAP");
    for Scope in [
        json!({"Instance":{"Id":"mailbox"}}),
        json!({"Scope":"Provider","Provider":"JMAP"}),
        json!({"Scope":"Provider","Provider":"GitLab"}),
    ] {
        let mut Price = json!({"Id":"charge","Revision":1,"Metric":"Request","Unit":"Request","Currency":"USD","PricePerUnit":"1","EffectiveFromUnixMs":1});
        Price
            .as_object_mut()
            .unwrap()
            .extend(Scope.as_object().unwrap().clone());
        let Rejected=Mutate("Configurations/Publish",json!({"OperationId":"deny-price","ExpectedRevision":0,"Configuration":{"Kind":"Prices","Value":Price}})).await.unwrap_err();
        assert!(Rejected.Params.get("Driver").is_some(), "{Rejected:?}");
    }
    Account["Revision"] = json!(3);
    Account["Driver"] = json!("nativeCatalog");
    let Rejected = Host
        .PublishConfig(Owner, "Instances", 2, Account)
        .await
        .unwrap_err();
    assert_eq!(Rejected.Code, "Config.Invalid");
    assert_eq!(
        Host.Config("Instances", "mailbox", 1).await.unwrap()["Driver"],
        "JMAP"
    );
    let mut Model = Instance("accountA", "http://127.0.0.1:9");
    Model["Driver"] = json!("nativeCatalog");
    Catalog(&Host, "Instances", Model).await;
    Mutate(
        "Billing/Publish",
        json!({"Kind":"Instance","InstanceId":"accountA","Revision":1,"BillingCurrency":"USD"}),
    )
    .await
    .unwrap();
}
