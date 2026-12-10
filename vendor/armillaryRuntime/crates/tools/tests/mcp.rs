use armillaryCore::{Control, SessionContext, digest};
use armillaryProtocol::{SideEffect, ToolCall};
use armillaryTools::{
    Executable,
    mcp::{Mcp, McpBinding, McpConfig, McpTransport},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
fn context(session: &str) -> SessionContext {
    SessionContext{worktreeId: None,modelTools: Default::default(), gatewaySelection: None,modelControls: None,
sessionId:session.into(),runId:format!("run-{session}"),workspaceId:"a".into(),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
        "recipe":{"id":"recipe","revision":1,"modelBinding":{"id":"model","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"model","revision":1,"instance":{"id":"instance","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
        "instance":{"id":"instance","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
    })).unwrap()}
}
fn descriptor() -> Value {
    json!({"name":"echo","description":"untrusted remote description","inputSchema":{"type":"object","properties":{"message":{"type":"string","x-mcp-header":"query"},"mode":{"type":"string"}},"required":["message"],"additionalProperties":false},"outputSchema":{"type":"object","required":["pid","message"],"properties":{"pid":{"type":"integer"},"message":{"type":"string"}}}})
}
fn config(root: &std::path::Path, mode: &str, revision: &str) -> McpConfig {
    let code = include_bytes!("fixtures/mcp.py");
    std::fs::write(root.join("mcp.py"), code).unwrap();
    let path = PathBuf::from("/usr/bin/python3").canonicalize().unwrap();
    McpConfig {
        id: "local".into(),
        protocolVersion: revision.into(),
        transport: McpTransport::Stdio {
            program: Executable {
                sha256: digest(&std::fs::read(&path).unwrap()),
                path,
            },
            directory: root.to_owned(),
            arguments: vec!["-u".into(), "mcp.py".into(), mode.into()],
            files: BTreeMap::from([("mcp.py".into(), digest(code))]),
            environment: BTreeMap::new(),
            secretEnvironment: BTreeMap::new(),
        },
        workspaces: vec!["a".into()],
        timeoutSeconds: 1,
        maxConnections: 2,
        resources: false,
        tools: vec![McpBinding {
            name: "local.echo".into(),
            description: "Operator-owned echo".into(),
            descriptor: descriptor(),
            sideEffect: SideEffect::None,
        }],
    }
}
fn call(mode: &str) -> ToolCall {
    ToolCall {
        id: "call".into(),
        name: "local.echo".into(),
        arguments: json!({"message":"hello","mode":mode}),
    }
}
fn calls(root: &std::path::Path) -> usize {
    std::fs::read_to_string(root.join("calls"))
        .unwrap_or_default()
        .lines()
        .count()
}
#[tokio::test]
async fn sessionReuseIsolationProbePaginationAndCleanup() {
    let root = tempfile::tempdir().unwrap();
    let mcp = Mcp::new(
        vec![config(root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    let discovery = mcp.probe("local").await.unwrap();
    assert_eq!(discovery.tools.len(), 2);
    assert_eq!(discovery.tools[0].descriptor, descriptor());
    assert_eq!(mcp.list().items[0].activeConnections, 0);
    let first = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
    let pid = first.content["structuredContent"]["pid"].as_u64().unwrap();
    let again = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
    assert_eq!(again.content["structuredContent"]["pid"], pid);
    let other = mcp.invoke(&context("two"), &call("normal")).await.unwrap();
    assert_ne!(other.content["structuredContent"]["pid"], pid);
    assert_eq!(mcp.probe("local").await.unwrap_err().code, "mcp.capacity");
    mcp.closeSession("one").await;
    for _ in 0..50 {
        if !PathBuf::from(format!("/proc/{pid}")).exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!PathBuf::from(format!("/proc/{pid}")).exists());
    assert_eq!(mcp.list().items[0].activeConnections, 1);
    mcp.shutdown().await;
    assert_eq!(mcp.list().items[0].activeConnections, 0);
}
#[tokio::test]
async fn modernStdioMetadataDiscoveryAndNoContinuation() {
    let root = tempfile::tempdir().unwrap();
    let mcp = Mcp::new(
        vec![config(root.path(), "normal", "2026-07-28")],
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        mcp.probe("local").await.unwrap().serverInfo.unwrap().name,
        "fixture"
    );
    assert!(
        !mcp.invoke(&context("one"), &call("normal"))
            .await
            .unwrap()
            .isError
    );
    assert_eq!(
        mcp.invoke(&context("one"), &call("continuation"))
            .await
            .unwrap_err()
            .code,
        "mcp.protocol"
    );
    mcp.shutdown().await;
}
#[tokio::test]
async fn pinnedContractDriftAfterPreparationPreventsDispatch() {
    let root = tempfile::tempdir().unwrap();
    let mcp = Mcp::new(
        vec![config(root.path(), "drift", "2025-03-26")],
        BTreeMap::new(),
    )
    .unwrap();
    mcp.prepare(&context("one"), &call("normal")).await.unwrap();
    let result = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
    assert!(result.isError);
    assert_eq!(result.content["error"]["code"], "mcp.contractChanged");
    assert_eq!(calls(root.path()), 0);
    mcp.shutdown().await;
}
#[tokio::test]
async fn protocolAndSizeFailuresReleaseCapacityWithoutDispatch() {
    for (mode, code) in [
        ("version", "mcp.protocol"),
        ("cursor", "mcp.protocol"),
        ("oversize", "mcp.limit"),
        ("malformed", "mcp.protocol"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mcp = Mcp::new(
            vec![config(root.path(), mode, "2024-11-05")],
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(mcp.probe("local").await.unwrap_err().code, code);
        assert_eq!(mcp.list().items[0].activeConnections, 0);
        assert_eq!(calls(root.path()), 0);
    }
}
#[tokio::test]
async fn confirmedRemoteErrorsAndUncertainEffectsAreDistinctWithoutReplay() {
    let root = tempfile::tempdir().unwrap();
    let mut mcpConfig = config(root.path(), "normal", "2025-06-18");
    mcpConfig.tools[0].sideEffect = SideEffect::Reconcile;
    let mcp = Mcp::new(vec![mcpConfig], BTreeMap::new()).unwrap();
    let mut sessionContext = context("one");
    assert_eq!(
        mcp.validateFor(&sessionContext, &call("normal"))
            .unwrap_err()
            .code,
        "tool.approvalRequired"
    );
    sessionContext
        .snapshot
        .recipe
        .permissions
        .requireApproval
        .push("local.echo".into());
    let result = mcp.invoke(&sessionContext, &call("error")).await.unwrap();
    assert!(result.isError);
    assert!(result.content["content"].is_array());
    for (mode, code) in [
        ("crash", "mcp.transport"),
        ("slow", "mcp.timeout"),
        ("rpc-error", "mcp.remoteError"),
        ("bad-output", "mcp.protocol"),
        ("bad-content", "mcp.protocol"),
    ] {
        let before = calls(root.path());
        let error = mcp.invoke(&sessionContext, &call(mode)).await.unwrap_err();
        assert_eq!(error.code, code);
        assert!(!error.message.contains("NEVER_EXPOSE_SECRET"));
        assert_eq!(calls(root.path()), before + 1);
        assert_eq!(mcp.list().items[0].activeConnections, 0);
    }
    assert!(
        !mcp.invoke(&sessionContext, &call("normal"))
            .await
            .unwrap()
            .isError
    );
    mcp.shutdown().await;
}
#[tokio::test]
async fn cancellationClosesProcessAndNextOperationCanReconnect() {
    let root = tempfile::tempdir().unwrap();
    let mcp = Mcp::new(
        vec![config(root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    let sessionContext = context("one");
    let request = call("slow");
    let invocation = mcp.invoke(&sessionContext, &request);
    let cancel = async {
        while calls(root.path()) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sessionContext.control.cancel.cancel();
    };
    let (result, ()) = tokio::join!(invocation, cancel);
    assert!(result.is_err());
    assert_eq!(calls(root.path()), 1);
    assert!(
        !mcp.invoke(&context("one"), &call("normal"))
            .await
            .unwrap()
            .isError
    );
    assert_eq!(calls(root.path()), 2);
    mcp.shutdown().await;
}
#[tokio::test]
async fn workspaceSchemaFilePinsAndRedactedSecretObservation() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let mut mcpConfig = config(root.path(), "normal", "2025-11-25");
    let secret = root.path().join("secret");
    std::fs::write(&secret, "PRIVATE_VALUE\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    if let McpTransport::Stdio {
        secretEnvironment, ..
    } = &mut mcpConfig.transport
    {
        secretEnvironment.insert("TEST_TOKEN".into(), "test".into());
    }
    let mcp = Mcp::new(vec![mcpConfig], BTreeMap::from([("test".into(), secret)])).unwrap();
    let view = serde_json::to_string(&mcp.list()).unwrap();
    assert!(!view.contains("PRIVATE_VALUE"));
    assert!(!view.contains(root.path().to_str().unwrap()));
    assert!(!view.contains("TEST_TOKEN"));
    let mut sessionContext = context("one");
    sessionContext.workspaceId = "forbidden".into();
    assert_eq!(
        mcp.validateFor(&sessionContext, &call("normal"))
            .unwrap_err()
            .code,
        "workspace.notAuthorized"
    );
    let mut invalid = call("normal");
    invalid.arguments["message"] = json!(42);
    assert!(mcp.validate(&invalid).is_err());
    assert_eq!(calls(root.path()), 0);
    let result = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
    assert_eq!(
        result.content["structuredContent"]["secret"],
        "PRIVATE_VALUE"
    );
    assert_eq!(result.content["structuredContent"]["leaked"], false);
    std::fs::write(root.path().join("mcp.py"), "changed").unwrap();
    let result = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
    assert_eq!(result.content["error"]["code"], "mcp.contractChanged");
    assert_eq!(calls(root.path()), 1);
    mcp.shutdown().await;
}
async fn httpConfig(
    root: &std::path::Path,
    mode: &str,
    revision: &str,
    path: &str,
) -> (McpConfig, tokio::process::Child) {
    use tokio::io::AsyncBufReadExt;
    let mut mcpConfig = config(root, "normal", revision);
    std::fs::write(
        root.join("mcp_http.py"),
        include_bytes!("fixtures/mcp_http.py"),
    )
    .unwrap();
    let mut child = tokio::process::Command::new("/usr/bin/python3")
        .args(["-u", "mcp_http.py", mode])
        .current_dir(root)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap());
    let mut port = String::new();
    tokio::time::timeout(Duration::from_secs(3), output.read_line(&mut port))
        .await
        .unwrap()
        .unwrap();
    let endpoint = format!("http://127.0.0.1:{}{path}", port.trim());
    mcpConfig.transport = McpTransport::StreamableHttp {
        endpoint,
        headerSecrets: BTreeMap::new(),
        enterprise: None,
    };
    (mcpConfig, child)
}
fn requests(root: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(root.join("requests"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
#[tokio::test]
async fn httpLegacySessionsModernHeadersAndSseResponseStreams() {
    for (revision, path) in [
        ("2025-11-25", "/mcp"),
        ("2026-07-28", "/mcp"),
        ("2026-07-28", "/stream"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (mcpConfig, mut peer) = httpConfig(root.path(), "normal", revision, path).await;
        let mcp = Mcp::new(vec![mcpConfig], BTreeMap::new()).unwrap();
        let mut request = call("normal");
        request.arguments["message"] = json!(" 星月 ");
        let response = mcp.invoke(&context("one"), &request).await.unwrap();
        assert!(!response.isError, "{}", response.content);
        assert_eq!(response.content["structuredContent"]["message"], " 星月 ");
        let log = requests(root.path());
        assert_eq!(
            log.iter()
                .filter(|entry| entry["body"]["method"] == "tools/call")
                .count(),
            1
        );
        if revision == "2026-07-28" {
            assert!(
                !log.iter()
                    .any(|entry| entry["body"]["method"] == "initialize")
            );
        }
        mcp.shutdown().await;
        if revision == "2025-11-25" {
            for _ in 0..50 {
                if requests(root.path())
                    .iter()
                    .any(|root| root["method"] == "DELETE")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                requests(root.path())
                    .iter()
                    .any(|root| root["method"] == "DELETE")
            );
        }
        peer.kill().await.unwrap();
        peer.wait().await.unwrap();
    }
}
#[tokio::test]
async fn httpAuthRedirectIdsAndNotificationsFailClosed() {
    for (mode, path, revision, code) in [
        ("auth", "/mcp", "2025-11-25", "mcp.transport"),
        ("redirect", "/mcp", "2025-11-25", "mcp.transport"),
        ("wrong-id", "/mcp", "2026-07-28", "mcp.protocol"),
        ("notifications", "/mcp", "2026-07-28", "mcp.limit"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (mcpConfig, mut peer) = httpConfig(root.path(), mode, revision, path).await;
        let mcp = Mcp::new(vec![mcpConfig], BTreeMap::new()).unwrap();
        let error = mcp.probe("local").await.unwrap_err();
        assert_eq!(error.code, code, "{mode}");
        assert!(!error.message.contains("CREDENTIAL"));
        assert_eq!(calls(root.path()), 0);
        assert_eq!(mcp.list().items[0].activeConnections, 0);
        peer.kill().await.unwrap();
        peer.wait().await.unwrap();
    }
}
#[test]
fn onlyStdioAndStreamableHttpTransportsAreConfigurable() {
    let transport = |kind: &str| {
        serde_json::from_value::<McpTransport>(
            json!({"kind":kind,"endpoint":"http://localhost/mcp"}),
        )
    };
    assert!(transport("streamableHttp").is_ok());
    assert!(transport("sse").is_err());
}
#[test]
fn configurationRejectsImplicitVersionsCredentialUrlsAndHeaderOverrides() {
    let root = tempfile::tempdir().unwrap();
    let mcpConfig = config(root.path(), "normal", "latest");
    assert!(Mcp::new(vec![mcpConfig], BTreeMap::new()).is_err());
    for endpoint in [
        "file:///etc/passwd",
        "http://user:password@localhost/mcp",
        "https://localhost/mcp?token=secret",
        "https://localhost/mcp#fragment",
    ] {
        let mut mcpConfig = config(root.path(), "normal", "2025-11-25");
        mcpConfig.transport = McpTransport::StreamableHttp {
            endpoint: endpoint.into(),
            headerSecrets: BTreeMap::new(),
            enterprise: None,
        };
        assert!(Mcp::new(vec![mcpConfig], BTreeMap::new()).is_err());
    }
    for header in [
        "Host",
        "mcp-session-id",
        "Mcp-Param-test",
        "Cookie",
        "Content-Length",
    ] {
        let mut mcpConfig = config(root.path(), "normal", "2025-11-25");
        mcpConfig.transport = McpTransport::StreamableHttp {
            endpoint: "http://localhost/mcp".into(),
            headerSecrets: BTreeMap::from([(header.into(), "token".into())]),
            enterprise: None,
        };
        assert!(
            Mcp::new(
                vec![mcpConfig],
                BTreeMap::from([("token".into(), root.path().join("token"))])
            )
            .is_err()
        );
    }
}
#[tokio::test]
async fn resourcesOfOfferingServersAreListedAndRead() {
    let root = tempfile::tempdir().unwrap();
    for revision in ["2025-11-25", "2026-07-28"] {
        let mut offering = config(root.path(), "normal", revision);
        offering.resources = true;
        let mcp = Mcp::new(vec![offering], BTreeMap::new()).unwrap();
        let ask = |name: &str, arguments: Value| ToolCall {
            id: "call".into(),
            name: name.into(),
            arguments,
        };
        let listed = mcp
            .invoke(&context("one"), &ask("ListMcpResources", json!({})))
            .await
            .unwrap();
        assert_eq!(
            listed.content["content"],
            json!([{"uri":"note://one","name":"one","server":"local"},{"uri":"note://two","name":"two","server":"local"}])
        );
        let read = ask(
            "ReadMcpResource",
            json!({"server":"local","uri":"note://two"}),
        );
        let found = mcp.invoke(&context("one"), &read).await.unwrap();
        assert_eq!(found.content["content"][0]["text"], "text of note://two");
        assert!(mcp.preview(&context("one"), &read).unwrap().is_none());
        // A server of another workspace is not named.
        let mut elsewhere = context("two");
        elsewhere.workspaceId = "b".into();
        assert!(mcp.invoke(&elsewhere, &read).await.unwrap().isError);
        let none = mcp
            .invoke(&elsewhere, &ask("ListMcpResources", json!({})))
            .await
            .unwrap();
        assert_eq!(none.content["content"], json!([]));
        mcp.shutdown().await;
    }
    let mcp = Mcp::new(
        vec![config(root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    assert!(!mcp.contains("ListMcpResources"));
}
#[tokio::test]
async fn enterpriseIdentityIsExchangedForAnAccessToken() {
    use armillaryTools::mcp::{EnterpriseIdentity, OauthClient};
    use std::os::unix::fs::PermissionsExt;
    for (mode, signs) in [("enterprise", true), ("wrong-issuer", false)] {
        let root = tempfile::tempdir().unwrap();
        let (mut mcpConfig, _peer) = httpConfig(root.path(), mode, "2025-11-25", "/mcp").await;
        let McpTransport::StreamableHttp {
            endpoint,
            enterprise,
            ..
        } = &mut mcpConfig.transport
        else {
            unreachable!()
        };
        let origin = endpoint.trim_end_matches("/mcp").to_owned();
        *enterprise = Some(EnterpriseIdentity {
            provider: OauthClient {
                issuer: format!("{origin}/idp"),
                clientId: "desk".into(),
                clientSecret: None,
            },
            idToken: "identity".into(),
            authorization: OauthClient {
                issuer: format!("{origin}/as"),
                clientId: "host:1".into(),
                clientSecret: Some("password".into()),
            },
            scope: Some("tools read".into()),
        });
        let mut secrets = BTreeMap::new();
        for (name, value) in [("identity", "identity"), ("password", "pass word")] {
            let path = root.path().join(name);
            std::fs::write(&path, value).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            secrets.insert(name.to_owned(), path);
        }
        let mcp = Mcp::new(vec![mcpConfig], secrets).unwrap();
        let result = mcp.invoke(&context("one"), &call("normal")).await.unwrap();
        assert_eq!(!result.isError, signs, "{}", result.content);
        if !signs {
            assert!(result.content.to_string().contains("mcp.identity"));
        }
        mcp.shutdown().await;
    }
}
