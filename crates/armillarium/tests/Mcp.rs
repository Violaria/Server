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
async fn mcpRoutesAuthenticateRedactAndProbeOnlyConfiguredServers() {
    let root = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    async fn peer(
        State(calls): State<Arc<AtomicUsize>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> axum::response::Response {
        assert_eq!(headers["authorization"], "Bearer PRIVATE_MCP_TOKEN");
        calls.fetch_add(1, Ordering::SeqCst);
        let result = match body["method"].as_str().unwrap() {
            "initialize" => {
                json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"test","version":"1"}})
            }
            "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
            "tools/list" => json!({"tools":[{"name":"remote","inputSchema":{"type":"object"}}]}),
            method => panic!("Probe must not invoke {method}"),
        };
        Json(json!({"jsonrpc":"2.0","id":body["id"],"result":result})).into_response()
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/mcp", post(peer))
        .with_state(calls.clone());
    let peer = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let secret = root.path().join("mcp-token");
    std::fs::write(&secret, "Bearer PRIVATE_MCP_TOKEN").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut config = Config::initial().unwrap();
    config.host.dataDir = root.path().join("data");
    config.browserKeyFile = root.path().join("browser.key");
    config
        .host
        .workspaces
        .insert("work".into(), root.path().to_owned());
    config.host.secrets.insert("mcp-token".into(), secret);
    config.host.mcpServers=serde_json::from_value(json!([{"id":"configured","protocolVersion":"2025-11-25","transport":{"kind":"streamableHttp","endpoint":endpoint,"headerSecrets":{"Authorization":"mcp-token"}},"workspaces":["work"],"timeoutSeconds":2,"maxConnections":2,"tools":[]}])).unwrap();
    let service = Service::new(config).await.unwrap();
    let token = ownerKey(&service).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = service.router().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    assert_eq!(
        client
            .get(format!("{url}/api/v2/mcp"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let list: Value = client
        .get(format!("{url}/api/v2/mcp"))
        .bearer_auth(token.trim())
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ArmillaryProtocol::ValidateDocument("McpConnectionList", &list).unwrap();
    let public = list.to_string();
    assert!(!public.contains("PRIVATE_MCP_TOKEN"));
    assert!(!public.contains(&endpoint));
    assert!(!public.contains(root.path().to_str().unwrap()));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let missing = client
        .post(format!("{url}/api/v2/mcp/arbitrary/probe"))
        .bearer_auth(token.trim())
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let discovery: Value = client
        .post(format!("{url}/api/v2/mcp/configured/probe"))
        .bearer_auth(token.trim())
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ArmillaryProtocol::ValidateDocument("McpDiscovery", &discovery).unwrap();
    assert_eq!(discovery["tools"][0]["name"], "remote");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert!(
        service
            .sessions(&ArmillaryHost::Caller::LocalOwner,)
            .await
            .unwrap()
            .is_empty()
    );
    service.stop().await;
    server.abort();
    peer.abort();
}
