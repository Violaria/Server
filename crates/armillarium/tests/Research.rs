use Armillarium::{Config, Service};
use serde_json::{Value, json};

/// Issues a key of an owner principal holding every scope and grant.
async fn ownerKey(service: &Armillarium::Service) -> String {
    let access = serde_json::json!({"scopes": ArmillaryProtocol::Scopes,
        "grants": {"models": {"kind": "all"}, "recipes": {"kind": "all"}, "workspaces": {"kind": "all"}}});
    let owner = ArmillaryHost::Caller::LocalOwner;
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

#[tokio::test]
async fn researchCatalogAndPublicationRequireAuthenticationAndHideMachineEgress() {
    let root = tempfile::tempdir().unwrap();
    let mut config = Config::initial().unwrap();
    config.host.dataDir = root.path().join("data");
    config.browserKeyFile = root.path().join("browser.key");
    config.host.researchEgress = serde_json::from_value(json!({"proxy":{"mode":"requiredProxy","proxyEndpoint":"http://127.0.0.1:9999","resolver":{"kind":"tcp","endpoint":"127.0.0.1:6053"}}})).unwrap();
    let service = Service::new(config).await.unwrap();
    let token = ownerKey(&service).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = service.router().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let path = format!("{url}/api/v2/research/capabilities");
    assert_eq!(client.get(&path).send().await.unwrap().status(), 401);
    let response = client
        .get(&path)
        .bearer_auth(token.trim())
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let value: Value = response.json().await.unwrap();
    ArmillaryProtocol::ValidateDocument("ResearchCapabilities", &value).unwrap();
    assert_eq!(value, json!(service.host.researchCapabilities()));
    assert_eq!(value["egressRefs"], json!(["proxy"]));
    assert!(!value.to_string().contains("127.0.0.1"));
    let scope = json!({"id":"web","revision":1,"publicWeb":true,"allowedOrigins":[],"allowedPorts":[443],"egressRef":"proxy","maxRedirects":3,"timeoutMs":1000,"maxWireBytes":4096,"maxDecodedBytes":8192,"maxTextBytes":1024});
    let path = format!("{url}/api/v2/config/researchScopes");
    assert_eq!(
        client
            .post(&path)
            .json(&scope)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let response = client
        .post(&path)
        .bearer_auth(token.trim())
        .header("Armillary-Protocol", "2.0")
        .header("If-Match", "0")
        .json(&scope)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "{:?}", response.status());
    assert_eq!(response.json::<Value>().await.unwrap(), scope);
    service.host.stop().await;
    server.abort();
}
