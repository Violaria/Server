use Armillarium::{Config, Service};
use serde_json::{Value, json};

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
async fn ResearchCatalogAndPublicationRequireAuthenticationAndHideMachineEgress() {
    let Root = tempfile::tempdir().unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Host.DataDir = Root.path().join("data");
    Config.BrowserKeyFile = Root.path().join("browser.key");
    Config.Host.ResearchEgress = serde_json::from_value(json!({"proxy":{"Mode":"requiredProxy","ProxyEndpoint":"http://127.0.0.1:9999","Resolver":{"Kind":"tcp","Endpoint":"127.0.0.1:6053"}}})).unwrap();
    let Service = Service::New(Config).await.unwrap();
    let Token = OwnerKey(&Service).await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder().no_proxy().build().unwrap();
    let Path = format!("{Url}/Api/V3/Research/Capabilities");
    assert_eq!(Client.get(&Path).send().await.unwrap().status(), 401);
    let Response = Client
        .get(&Path)
        .bearer_auth(Token.trim())
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Value: Value = Response.json().await.unwrap();
    ArmillaryProtocol::ValidateDocument("ResearchCapabilities", &Value).unwrap();
    assert_eq!(Value, json!(Service.Host.ResearchCapabilities()));
    assert_eq!(Value["EgressRefs"], json!(["proxy"]));
    assert!(!Value.to_string().contains("127.0.0.1"));
    let Scope = json!({"Id":"web","Revision":1,"PublicWeb":true,"AllowedOrigins":[],"AllowedPorts":[443],"EgressRef":"proxy","MaxRedirects":3,"TimeoutMs":1000,"MaxWireBytes":4096,"MaxDecodedBytes":8192,"MaxTextBytes":1024});
    let Path = format!("{Url}/Api/V3/Config/ResearchScopes");
    assert_eq!(
        Client
            .post(&Path)
            .json(&Scope)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let Response = Client
        .post(&Path)
        .bearer_auth(Token.trim())
        .header("Armillary-Protocol", "3.0")
        .header("If-Match", "0")
        .json(&Scope)
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success(), "{:?}", Response.status());
    assert_eq!(Response.json::<Value>().await.unwrap(), Scope);
    Service.Host.Stop().await;
    Server.abort();
}
