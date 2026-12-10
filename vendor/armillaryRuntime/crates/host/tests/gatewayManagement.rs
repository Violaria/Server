use armillaryCore::{EventSink, Fault, ModelOutput, Result, ToolSpec};
use armillaryHost::{Host, HostConfig, HostExtensions, ModelDriver};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

async fn fixture() -> (tempfile::TempDir, Arc<Host>) {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(json!({
        "dataDir":dir.path().join("data"),
        "secrets":{"accountA":dir.path().join("accountA"),"account-b":dir.path().join("account-b")}
    }))
    .unwrap();
    let host = Host::open(
        config,
        HostExtensions {
            modelDrivers: vec![Arc::new(NativeCatalogDriver)],
            ..HostExtensions::default()
        },
    )
    .await
    .unwrap();
    (dir, host)
}
struct NativeCatalogDriver;
#[async_trait]
impl ModelDriver for NativeCatalogDriver {
    fn manifest(&self) -> DriverManifest {
        serde_json::from_value(
            json!({"id":"nativeCatalog","version":"1.0.0","protocol":"test-native",
            "capabilities":["chat"],"remoteCancellation":false,
            "modelRecipes":{"version":"1","profiles":["agent"]}}),
        )
        .unwrap()
    }
    fn implementationDigest(&self) -> String {
        armillaryCore::digest(b"catalog-test-driver")
    }
    fn validateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn validateBinding(&self, instance: &BackendInstance, binding: &ModelBinding) -> Result<()> {
        armillaryDrivers::recipes::validateBinding(&self.manifest(), instance, binding)
    }
    async fn probe(&self, _: &BackendInstance) -> Result<Value> {
        Err(Fault::new("test.noProbe", "Management must not probe"))
    }
    async fn measure(
        &self,
        _: &armillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> Result<ContextMeasurement> {
        Err(Fault::new("test.noInference", "Management must not infer"))
    }
    async fn infer(
        &self,
        _: &armillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        Err(Fault::new("test.noInference", "Management must not infer"))
    }
}
async fn catalog(host: &Host, kind: &str, value: Value) -> Value {
    host.gatewayOperation(
        &armillaryHost::Caller::LocalOwner,
        "catalog/publish",
        json!({
            "expectedRevision":value["revision"].as_u64().unwrap()-1,
            "configuration":{"kind":kind,"value":value}
        }),
    )
    .await
    .unwrap()
}
fn instance(id: &str, endpoint: &str) -> Value {
    json!({"id":id,"revision":1,"driver":"vLLM","endpoint":endpoint,
        "secretRef":id,"resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})
}
fn binding(id: &str, instance: &str, revision: u64) -> Value {
    json!({"id":id,"revision":revision,"instance":{"id":instance,"revision":1},
        "providerModel":"same-model","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],
        "parameters":{"temperature":0.3,"provider_extension":{"preserved":true}},"recipe":{"version":"1","profile":"agent"}})
}

#[tokio::test]
async fn boundedCurrentRostersKeepAccountsNativeParametersAndHistoryDistinct() {
    let (_dir, host) = fixture().await;
    for id in ["accountA", "account-b"] {
        let mut created = instance(id, "http://127.0.0.1:9");
        created["driver"] = json!("nativeCatalog");
        catalog(&host, "instances", created).await;
    }
    for id in ["one", "two", "three"] {
        catalog(&host, "bindings", binding(id, "accountA", 1)).await;
    }
    catalog(&host, "bindings", binding("one", "account-b", 2)).await;
    let page = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "rosters/list",
            json!({"instance":{"id":"accountA","revision":1},"limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(page["items"][0]["value"]["id"], "three");
    assert_eq!(
        page["items"][0]["value"]["parameters"]["provider_extension"]["preserved"],
        true
    );
    let next = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "rosters/list",
            json!({"instance":{"id":"accountA","revision":1},"limit":1,"afterId":page["nextId"]}),
        )
        .await
        .unwrap();
    assert_eq!(next["items"][0]["value"]["id"], "two");
    assert!(next.get("nextId").is_none());
    let other = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "rosters/list",
            json!({"instance":{"id":"account-b","revision":1},"limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(other["items"][0]["value"]["id"], "one");
    let old = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "catalog/read",
            json!({"kind":"bindings","reference":{"id":"one","revision":1}}),
        )
        .await
        .unwrap();
    assert_eq!(old["value"]["instance"]["id"], "accountA");
    assert_eq!(
        host.store
            .gatewayCatalog(&GatewayCatalogQuery {
                kind: "bindings".into(),
                limit: 1,
                afterId: None,
                instance: Some(VersionRef {
                    id: "accountA".into(),
                    revision: u64::MAX
                }),
            })
            .await
            .unwrap_err()
            .code,
        "gateway.invalid"
    );
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "catalog/list",
            json!({"kind":"instances","limit":201})
        )
        .await
        .unwrap_err()
        .code,
        "request.invalid"
    );
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "catalog/list",
            json!({"kind":"instances","limit":1,"instance":{"id":"accountA","revision":1}})
        )
        .await
        .unwrap_err()
        .code,
        "gateway.invalid"
    );
    let bad = json!({"kind":"bindings","value":binding("invalid","missing",1)});
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "catalog/publish",
            json!({"expectedRevision":0,"configuration":bad})
        )
        .await
        .unwrap_err()
        .code,
        "config.missing"
    );
    host.stop().await;
}

#[tokio::test]
async fn statusReadsDoNotProbeOrExposeCredentialsAndDoNotCertifyCapabilities() {
    use axum::{Router, routing::get};
    let calls = Arc::new(AtomicUsize::new(0));
    let serverCalls = calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/models",
                // The list comes in two pages; the second continues after the first page's last ID.
                get(
                    move |axum::extract::Query(query): axum::extract::Query<
                        std::collections::HashMap<String, String>,
                    >| {
                        serverCalls.fetch_add(1, Ordering::SeqCst);
                        async move {
                            axum::Json(match query.get("after").map(String::as_str) {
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
    let (dir, host) = fixture().await;
    catalog(&host, "instances", instance("accountA", &endpoint)).await;
    let query = json!({"instance":{"id":"accountA","revision":1}});
    let state = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "instances/status",
            query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(state["implemented"], true);
    assert_eq!(state["credential"]["configured"], true);
    assert_eq!(state["ready"], false);
    assert_eq!(state["health"], "unknown");
    assert_eq!(state["verification"], "unverified");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let key = "test-credential-never-returned";
    std::fs::write(dir.path().join("accountA"), key).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            dir.path().join("accountA"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let state = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "instances/status",
            query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(state["ready"], true);
    assert!(!state.to_string().contains(key));
    assert!(
        !state
            .to_string()
            .contains(&dir.path().to_string_lossy().to_string())
    );
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "instances/probe",
            query.clone()
        )
        .await
        .unwrap_err()
        .code,
        "gateway.probeDisabled"
    );
    host.gatewayOperation(&armillaryHost::Caller::LocalOwner, "configurations/publish",json!({"operationId":"enable-probe","expectedRevision":0,"configuration":{"kind":"instancePolicies","value":{
        "id":"probe-policy","revision":1,"instance":{"id":"accountA","revision":1},"enabled":true,"probe":{"enabled":true,"intervalSeconds":60}}}})).await.unwrap();
    let probe = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "instances/probe",
            query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        probe["observation"]["models"],
        json!(["discovered", "paged"])
    );
    let state = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "instances/status",
            query.clone(),
        )
        .await
        .unwrap();
    assert_eq!(state["health"], "healthy");
    assert_eq!(state["verification"], "unverified");
    let health = host
        .gatewayOperation(&armillaryHost::Caller::LocalOwner, "health/read", query)
        .await
        .unwrap();
    assert_eq!(health["successful"], 0);
    assert_eq!(health["lastProbeOk"], true);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let usage=host.gatewayOperation(&armillaryHost::Caller::LocalOwner, "usage/query",json!({"fromUnixMs":0,"untilUnixMs":9007199254740991u64,"limit":2,"instanceId":"accountA"})).await.unwrap();
    assert_eq!(usage["items"].as_array().unwrap().len(), 1);
    assert!(!usage.to_string().contains(key));
    assert!(
        host.sessions(&armillaryHost::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    host.stop().await;
    server.abort();
}

#[tokio::test]
async fn managementPreservesConditionalWritesAndCannotEditExecutionFacts() {
    let (_dir, host) = fixture().await;
    let input = json!({"operationId":"publish-policy","expectedRevision":0,"configuration":{"kind":"policies","value":{
        "id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":30000,"maxQueued":32}}});
    let first = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "configurations/publish",
            input.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "configurations/publish",
            input.clone()
        )
        .await
        .unwrap(),
        first
    );
    let mut changed = input;
    changed["configuration"]["value"]["maxQueued"] = json!(1);
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "configurations/publish",
            changed
        )
        .await
        .unwrap_err()
        .code,
        "gateway.operationConflict"
    );
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "attempts/settle",
            json!({})
        )
        .await
        .unwrap_err()
        .code,
        "gateway.operationNotFound"
    );
    let page = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "configurations/list",
            json!({"kind":"policies","limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(page["items"], json!([first]));
    host.stop().await;
    assert_eq!(
        host.gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "configurations/publish",
            json!({"operationId":"stopped","expectedRevision":0,"configuration":first})
        )
        .await
        .unwrap_err()
        .code,
        "server.stopping"
    );
}

/// Longest wait for a probe that another task already claimed to reach the backend.
const PROBE_HEADER_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

#[tokio::test]
async fn managedCredentialsRotateActualNativeHeadersWithoutEnteringTheCatalogOrLedger() {
    use axum::{Router, http::HeaderMap, routing::get};
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let headers = seen.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/models",
                get(move |headerMap: HeaderMap| {
                    headers
                        .lock()
                        .unwrap()
                        .push(headerMap["authorization"].to_str().unwrap().to_owned());
                    async { axum::Json(json!({"data":[]})) }
                }),
            ),
        )
        .await
        .unwrap();
    });
    let (_dir, host) = fixture().await;
    let reference = "managed:rotation-test";
    let old = "old-native-key-private";
    let new = "new-native-key-private";
    let first =
        json!({"secretRef":reference,"expectedRevision":0,"operationId":"create","value":old});
    let receipt = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "credentials/write",
            first.clone(),
        )
        .await
        .unwrap();
    assert_eq!(receipt["appliedRevision"], 1);
    assert_eq!(receipt["status"]["writable"], true);
    for (id, key) in [("first", old), ("second", new)] {
        if id == "second" {
            host.gatewayOperation(&armillaryHost::Caller::LocalOwner, "credentials/write", json!({"secretRef":reference,"expectedRevision":1,"operationId":"rotate","value":new})).await.unwrap();
            let replay = host
                .gatewayOperation(
                    &armillaryHost::Caller::LocalOwner,
                    "credentials/write",
                    first.clone(),
                )
                .await
                .unwrap();
            assert_eq!(replay["appliedRevision"], 1);
            assert_eq!(replay["status"]["revision"], 2);
        }
        let mut value = instance(id, &endpoint);
        value["secretRef"] = json!(reference);
        catalog(&host, "instances", value).await;
        host.gatewayOperation(&armillaryHost::Caller::LocalOwner, "configurations/publish", json!({"operationId":id,"expectedRevision":0,"configuration":{"kind":"instancePolicies","value":{
            "id":id,"revision":1,"instance":{"id":id,"revision":1},"enabled":true,"probe":{"enabled":true,"intervalSeconds":60}
        }}})).await.unwrap();
        let query = json!({"instance":{"id":id,"revision":1}});
        let status = host
            .gatewayOperation(
                &armillaryHost::Caller::LocalOwner,
                "instances/status",
                query.clone(),
            )
            .await
            .unwrap();
        assert_eq!(status["ready"], true);
        // The scheduled scan and this request enter the same interval gate; whichever claims it sends the probe.
        if let Err(error) = host
            .gatewayOperation(&armillaryHost::Caller::LocalOwner, "instances/probe", query)
            .await
        {
            assert_eq!(error.code, "gateway.probeInterval");
        }
        let expected = format!("Bearer {key}");
        tokio::time::timeout(PROBE_HEADER_WAIT, async {
            while seen.lock().unwrap().last() != Some(&expected) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the probe carried the current credential");
    }
    for (operation, input) in [
        ("catalog/list", json!({"kind":"instances","limit":10})),
        (
            "usage/query",
            json!({"fromUnixMs":0,"untilUnixMs":9007199254740991u64,"limit":10}),
        ),
        ("credentials/status", json!({"secretRef":reference})),
    ] {
        let output = host
            .gatewayOperation(&armillaryHost::Caller::LocalOwner, operation, input)
            .await
            .unwrap()
            .to_string();
        assert!(!output.contains(old) && !output.contains(new));
    }
    let error = host
        .gatewayOperation(
            &armillaryHost::Caller::LocalOwner,
            "credentials/write",
            json!({"secretRef":reference,"operationId":"invalid","value":new,"extra":old}),
        )
        .await
        .unwrap_err();
    assert!(!format!("{error:?}").contains(old));
    assert!(!format!("{error:?}").contains(new));
    host.stop().await;
    server.abort();
}
