use Armillarium::{Config, Service};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use std::{
    os::unix::fs::PermissionsExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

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
async fn McpRoutesAuthenticateRedactAndProbeOnlyConfiguredServers() {
    let Root = tempfile::tempdir().unwrap();
    let Calls = Arc::new(AtomicUsize::new(0));
    async fn Peer(
        State(Calls): State<Arc<AtomicUsize>>,
        Headers: HeaderMap,
        Json(Body): Json<Value>,
    ) -> axum::response::Response {
        assert_eq!(Headers["Authorization"], "Bearer PRIVATE_MCP_TOKEN");
        Calls.fetch_add(1, Ordering::SeqCst);
        let Result = match Body["Method"].as_str().unwrap() {
            "initialize" => {
                json!({"ProtocolVersion":"2025-11-25","Capabilities":{"Tools":{}},"ServerInfo":{"Name":"test","Version":"1"}})
            }
            "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
            "tools/list" => json!({"Tools":[{"Name":"remote","InputSchema":{"type":"object"}}]}),
            Method => panic!("Probe must not invoke {Method}"),
        };
        Json(json!({"jsonrpc":"2.0","id":Body["Id"],"result":Result})).into_response()
    }
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}/mcp", Listener.local_addr().unwrap());
    let Router = Router::new()
        .route("/Mcp", post(Peer))
        .with_state(Calls.clone());
    let Peer = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Secret = Root.path().join("mcp-token");
    std::fs::write(&Secret, "Bearer PRIVATE_MCP_TOKEN").unwrap();
    std::fs::set_permissions(&Secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Host.DataDir = Root.path().join("data");
    Config.BrowserKeyFile = Root.path().join("browser.key");
    Config
        .Host
        .Workspaces
        .insert("work".into(), Root.path().to_owned());
    Config.Host.Secrets.insert("mcp-token".into(), Secret);
    Config.Host.McpServers=serde_json::from_value(json!([{"Id":"configured","ProtocolVersion":"2025-11-25","Transport":{"Kind":"StreamableHttp","Endpoint":Endpoint,"headerSecrets":{"Authorization":"mcp-token"}},"Workspaces":["work"],"TimeoutSeconds":2,"MaxConnections":2,"Tools":[]}])).unwrap();
    let Service = Service::New(Config).await.unwrap();
    let Token = OwnerKey(&Service).await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder().no_proxy().build().unwrap();
    assert_eq!(
        Client
            .get(format!("{Url}/Api/V3/Mcp"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(Calls.load(Ordering::SeqCst), 0);
    let List: Value = Client
        .get(format!("{Url}/Api/V3/Mcp"))
        .bearer_auth(Token.trim())
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ArmillaryProtocol::ValidateDocument("McpConnectionList", &List).unwrap();
    let Public = List.to_string();
    assert!(!Public.contains("PRIVATE_MCP_TOKEN"));
    assert!(!Public.contains(&Endpoint));
    assert!(!Public.contains(Root.path().to_str().unwrap()));
    assert_eq!(Calls.load(Ordering::SeqCst), 0);
    let Missing = Client
        .post(format!("{Url}/Api/V3/Mcp/Arbitrary/Probe"))
        .bearer_auth(Token.trim())
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap();
    assert_eq!(Missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(Calls.load(Ordering::SeqCst), 0);
    let Discovery: Value = Client
        .post(format!("{Url}/Api/V3/Mcp/Configured/Probe"))
        .bearer_auth(Token.trim())
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ArmillaryProtocol::ValidateDocument("McpDiscovery", &Discovery).unwrap();
    assert_eq!(Discovery["Tools"][0]["Name"], "remote");
    assert_eq!(Calls.load(Ordering::SeqCst), 3);
    assert!(
        Service
            .Sessions(&ArmillaryServerCore::Caller::LocalOwner,)
            .await
            .unwrap()
            .is_empty()
    );
    Service.Stop().await;
    Server.abort();
    Peer.abort();
}
