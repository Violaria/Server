use ArmillaryCore::{Control, Digest, SessionContext};
use ArmillaryProtocol::{SideEffect, ToolCall};
use ArmillaryTools::{
    Executable,
    Mcp::{Mcp, McpBinding, McpConfig, McpTransport},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
fn Context(Session: &str) -> SessionContext {
    SessionContext{WorktreeId: None,ModelTools: Default::default(), GatewaySelection: None,ModelControls: None,
SessionId:Session.into(),RunId:format!("run-{Session}"),WorkspaceId:"a".into(),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
        "Recipe":{"Id":"Recipe","Revision":1,"ModelBinding":{"Id":"Model","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"Model","Revision":1,"Instance":{"Id":"Instance","Revision":1},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
        "Instance":{"Id":"Instance","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
    })).unwrap()}
}
fn Descriptor() -> Value {
    json!({"Name":"echo","Description":"untrusted remote description","InputSchema":{"type":"object","properties":{"Message":{"type":"string","x-mcp-header":"query"},"Mode":{"type":"string"}},"required":["Message"],"additionalProperties":false},"OutputSchema":{"type":"object","required":["pid","Message"],"properties":{"pid":{"type":"integer"},"Message":{"type":"string"}}}})
}
fn Config(Root: &std::path::Path, Mode: &str, Revision: &str) -> McpConfig {
    let Code = include_bytes!("fixtures/mcp.py");
    std::fs::write(Root.join("mcp.py"), Code).unwrap();
    let Path = PathBuf::from("/usr/bin/python3").canonicalize().unwrap();
    McpConfig {
        Id: "local".into(),
        ProtocolVersion: Revision.into(),
        Transport: McpTransport::Stdio {
            Program: Executable {
                Sha256: Digest(&std::fs::read(&Path).unwrap()),
                Path,
            },
            Directory: Root.to_owned(),
            Arguments: vec!["-u".into(), "mcp.py".into(), Mode.into()],
            Files: BTreeMap::from([("mcp.py".into(), Digest(Code))]),
            Environment: BTreeMap::new(),
            SecretEnvironment: BTreeMap::new(),
        },
        Workspaces: vec!["a".into()],
        TimeoutSeconds: 1,
        MaxConnections: 2,
        Resources: false,
        Tools: vec![McpBinding {
            Name: "Local.Echo".into(),
            Description: "Operator-owned echo".into(),
            Descriptor: Descriptor(),
            SideEffect: SideEffect::None,
        }],
    }
}
fn Call(Mode: &str) -> ToolCall {
    ToolCall {
        Id: "Call".into(),
        Name: "Local.Echo".into(),
        Arguments: json!({"Message":"hello","Mode":Mode}),
    }
}
fn Calls(Root: &std::path::Path) -> usize {
    std::fs::read_to_string(Root.join("calls"))
        .unwrap_or_default()
        .lines()
        .count()
}
#[tokio::test]
async fn SessionReuseIsolationProbePaginationAndCleanup() {
    let Root = tempfile::tempdir().unwrap();
    let Mcp = Mcp::New(
        vec![Config(Root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    let Discovery = Mcp.Probe("local").await.unwrap();
    assert_eq!(Discovery.Tools.len(), 2);
    assert_eq!(Discovery.Tools[0].Descriptor, Descriptor());
    assert_eq!(Mcp.List().Items[0].ActiveConnections, 0);
    let First = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
    let Pid = First.Content["structuredContent"]["pid"].as_u64().unwrap();
    let Again = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
    assert_eq!(Again.Content["structuredContent"]["pid"], Pid);
    let Other = Mcp.Invoke(&Context("two"), &Call("normal")).await.unwrap();
    assert_ne!(Other.Content["structuredContent"]["pid"], Pid);
    assert_eq!(Mcp.Probe("local").await.unwrap_err().Code, "Mcp.Capacity");
    Mcp.CloseSession("one").await;
    for _ in 0..50 {
        if !PathBuf::from(format!("/proc/{Pid}")).exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!PathBuf::from(format!("/proc/{Pid}")).exists());
    assert_eq!(Mcp.List().Items[0].ActiveConnections, 1);
    Mcp.Shutdown().await;
    assert_eq!(Mcp.List().Items[0].ActiveConnections, 0);
}
#[tokio::test]
async fn ModernStdioMetadataDiscoveryAndNoContinuation() {
    let Root = tempfile::tempdir().unwrap();
    let Mcp = Mcp::New(
        vec![Config(Root.path(), "normal", "2026-07-28")],
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        Mcp.Probe("local").await.unwrap().ServerInfo.unwrap().Name,
        "Fixture"
    );
    assert!(
        !Mcp.Invoke(&Context("one"), &Call("normal"))
            .await
            .unwrap()
            .IsError
    );
    assert_eq!(
        Mcp.Invoke(&Context("one"), &Call("Continuation"))
            .await
            .unwrap_err()
            .Code,
        "Mcp.Protocol"
    );
    Mcp.Shutdown().await;
}
#[tokio::test]
async fn PinnedContractDriftAfterPreparationPreventsDispatch() {
    let Root = tempfile::tempdir().unwrap();
    let Mcp = Mcp::New(
        vec![Config(Root.path(), "drift", "2025-03-26")],
        BTreeMap::new(),
    )
    .unwrap();
    Mcp.Prepare(&Context("one"), &Call("normal")).await.unwrap();
    let Result = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
    assert!(Result.IsError);
    assert_eq!(Result.Content["Error"]["Code"], "Mcp.ContractChanged");
    assert_eq!(Calls(Root.path()), 0);
    Mcp.Shutdown().await;
}
#[tokio::test]
async fn ProtocolAndSizeFailuresReleaseCapacityWithoutDispatch() {
    for (Mode, Code) in [
        ("version", "Mcp.Protocol"),
        ("cursor", "Mcp.Protocol"),
        ("oversize", "Mcp.Limit"),
        ("malformed", "Mcp.Protocol"),
    ] {
        let Root = tempfile::tempdir().unwrap();
        let Mcp = Mcp::New(
            vec![Config(Root.path(), Mode, "2024-11-05")],
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(Mcp.Probe("local").await.unwrap_err().Code, Code);
        assert_eq!(Mcp.List().Items[0].ActiveConnections, 0);
        assert_eq!(Calls(Root.path()), 0);
    }
}
#[tokio::test]
async fn ConfirmedRemoteErrorsAndUncertainEffectsAreDistinctWithoutReplay() {
    let Root = tempfile::tempdir().unwrap();
    let mut McpConfig = Config(Root.path(), "normal", "2025-06-18");
    McpConfig.Tools[0].SideEffect = SideEffect::Reconcile;
    let Mcp = Mcp::New(vec![McpConfig], BTreeMap::new()).unwrap();
    let mut SessionContext = Context("one");
    assert_eq!(
        Mcp.ValidateFor(&SessionContext, &Call("normal"))
            .unwrap_err()
            .Code,
        "Tool.ApprovalRequired"
    );
    SessionContext
        .Snapshot
        .Recipe
        .Permissions
        .RequireApproval
        .push("Local.Echo".into());
    let Result = Mcp.Invoke(&SessionContext, &Call("Error")).await.unwrap();
    assert!(Result.IsError);
    assert!(Result.Content["Content"].is_array());
    for (Mode, Code) in [
        ("crash", "Mcp.Transport"),
        ("slow", "Mcp.Timeout"),
        ("rpc-error", "Mcp.RemoteError"),
        ("bad-output", "Mcp.Protocol"),
        ("bad-content", "Mcp.Protocol"),
    ] {
        let Before = Calls(Root.path());
        let Error = Mcp.Invoke(&SessionContext, &Call(Mode)).await.unwrap_err();
        assert_eq!(Error.Code, Code);
        assert!(!Error.Message.contains("NEVER_EXPOSE_SECRET"));
        assert_eq!(Calls(Root.path()), Before + 1);
        assert_eq!(Mcp.List().Items[0].ActiveConnections, 0);
    }
    assert!(
        !Mcp.Invoke(&SessionContext, &Call("normal"))
            .await
            .unwrap()
            .IsError
    );
    Mcp.Shutdown().await;
}
#[tokio::test]
async fn CancellationClosesProcessAndNextOperationCanReconnect() {
    let Root = tempfile::tempdir().unwrap();
    let Mcp = Mcp::New(
        vec![Config(Root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    let SessionContext = Context("one");
    let Request = Call("slow");
    let Invocation = Mcp.Invoke(&SessionContext, &Request);
    let Cancel = async {
        while Calls(Root.path()) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        SessionContext.Control.Cancel.cancel();
    };
    let (Result, ()) = tokio::join!(Invocation, Cancel);
    assert!(Result.is_err());
    assert_eq!(Calls(Root.path()), 1);
    assert!(
        !Mcp.Invoke(&Context("one"), &Call("normal"))
            .await
            .unwrap()
            .IsError
    );
    assert_eq!(Calls(Root.path()), 2);
    Mcp.Shutdown().await;
}
#[tokio::test]
async fn WorkspaceSchemaFilePinsAndRedactedSecretObservation() {
    use std::os::unix::fs::PermissionsExt;
    let Root = tempfile::tempdir().unwrap();
    let mut McpConfig = Config(Root.path(), "normal", "2025-11-25");
    let Secret = Root.path().join("secret");
    std::fs::write(&Secret, "PRIVATE_VALUE\n").unwrap();
    std::fs::set_permissions(&Secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    if let McpTransport::Stdio {
        SecretEnvironment, ..
    } = &mut McpConfig.Transport
    {
        SecretEnvironment.insert("TEST_TOKEN".into(), "test".into());
    }
    let Mcp = Mcp::New(vec![McpConfig], BTreeMap::from([("test".into(), Secret)])).unwrap();
    let View = serde_json::to_string(&Mcp.List()).unwrap();
    assert!(!View.contains("PRIVATE_VALUE"));
    assert!(!View.contains(Root.path().to_str().unwrap()));
    assert!(!View.contains("TEST_TOKEN"));
    let mut SessionContext = Context("one");
    SessionContext.WorkspaceId = "Forbidden".into();
    assert_eq!(
        Mcp.ValidateFor(&SessionContext, &Call("normal"))
            .unwrap_err()
            .Code,
        "Workspace.NotAuthorized"
    );
    let mut Invalid = Call("normal");
    Invalid.Arguments["Message"] = json!(42);
    assert!(Mcp.Validate(&Invalid).is_err());
    assert_eq!(Calls(Root.path()), 0);
    let Result = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
    assert_eq!(
        Result.Content["structuredContent"]["Secret"],
        "PRIVATE_VALUE"
    );
    assert_eq!(Result.Content["structuredContent"]["leaked"], false);
    std::fs::write(Root.path().join("mcp.py"), "changed").unwrap();
    let Result = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
    assert_eq!(Result.Content["Error"]["Code"], "Mcp.ContractChanged");
    assert_eq!(Calls(Root.path()), 1);
    Mcp.Shutdown().await;
}
async fn HttpConfig(
    Root: &std::path::Path,
    Mode: &str,
    Revision: &str,
    Path: &str,
) -> (McpConfig, tokio::process::Child) {
    use tokio::io::AsyncBufReadExt;
    let mut McpConfig = Config(Root, "normal", Revision);
    std::fs::write(
        Root.join("mcp_http.py"),
        include_bytes!("fixtures/mcp_http.py"),
    )
    .unwrap();
    let mut Child = tokio::process::Command::new("/usr/bin/python3")
        .args(["-u", "mcp_http.py", Mode])
        .current_dir(Root)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut Output = tokio::io::BufReader::new(Child.stdout.take().unwrap());
    let mut Port = String::new();
    tokio::time::timeout(Duration::from_secs(3), Output.read_line(&mut Port))
        .await
        .unwrap()
        .unwrap();
    let Endpoint = format!("http://127.0.0.1:{}{Path}", Port.trim());
    McpConfig.Transport = McpTransport::StreamableHttp {
        Endpoint,
        HeaderSecrets: BTreeMap::new(),
        Enterprise: None,
    };
    (McpConfig, Child)
}
fn Requests(Root: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(Root.join("requests"))
        .unwrap_or_default()
        .lines()
        .map(|Line| serde_json::from_str(Line).unwrap())
        .collect()
}
#[tokio::test]
async fn HttpLegacySessionsModernHeadersAndSseResponseStreams() {
    for (Revision, Path) in [
        ("2025-11-25", "/mcp"),
        ("2026-07-28", "/mcp"),
        ("2026-07-28", "/stream"),
    ] {
        let Root = tempfile::tempdir().unwrap();
        let (McpConfig, mut Peer) = HttpConfig(Root.path(), "normal", Revision, Path).await;
        let Mcp = Mcp::New(vec![McpConfig], BTreeMap::new()).unwrap();
        let mut Request = Call("normal");
        Request.Arguments["Message"] = json!(" 星月 ");
        let Response = Mcp.Invoke(&Context("one"), &Request).await.unwrap();
        assert!(!Response.IsError, "{}", Response.Content);
        assert_eq!(Response.Content["structuredContent"]["Message"], " 星月 ");
        let Log = Requests(Root.path());
        assert_eq!(
            Log.iter()
                .filter(|Entry| Entry["Body"]["Method"] == "tools/call")
                .count(),
            1
        );
        if Revision == "2026-07-28" {
            assert!(
                !Log.iter()
                    .any(|Entry| Entry["Body"]["Method"] == "initialize")
            );
        }
        Mcp.Shutdown().await;
        if Revision == "2025-11-25" {
            for _ in 0..50 {
                if Requests(Root.path())
                    .iter()
                    .any(|Root| Root["Method"] == "DELETE")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                Requests(Root.path())
                    .iter()
                    .any(|Root| Root["Method"] == "DELETE")
            );
        }
        Peer.kill().await.unwrap();
        Peer.wait().await.unwrap();
    }
}
#[tokio::test]
async fn HttpAuthRedirectIdsAndNotificationsFailClosed() {
    for (Mode, Path, Revision, Code) in [
        ("auth", "/mcp", "2025-11-25", "Mcp.Transport"),
        ("redirect", "/mcp", "2025-11-25", "Mcp.Transport"),
        ("wrong-id", "/mcp", "2026-07-28", "Mcp.Protocol"),
        ("notifications", "/mcp", "2026-07-28", "Mcp.Limit"),
    ] {
        let Root = tempfile::tempdir().unwrap();
        let (McpConfig, mut Peer) = HttpConfig(Root.path(), Mode, Revision, Path).await;
        let Mcp = Mcp::New(vec![McpConfig], BTreeMap::new()).unwrap();
        let Error = Mcp.Probe("local").await.unwrap_err();
        assert_eq!(Error.Code, Code, "{Mode}");
        assert!(!Error.Message.contains("CREDENTIAL"));
        assert_eq!(Calls(Root.path()), 0);
        assert_eq!(Mcp.List().Items[0].ActiveConnections, 0);
        Peer.kill().await.unwrap();
        Peer.wait().await.unwrap();
    }
}
#[test]
fn OnlyStdioAndStreamableHttpTransportsAreConfigurable() {
    let Transport = |Kind: &str| {
        serde_json::from_value::<McpTransport>(
            json!({"Kind":Kind,"Endpoint":"http://localhost/mcp"}),
        )
    };
    assert!(Transport("StreamableHttp").is_ok());
    assert!(Transport("sse").is_err());
}
#[test]
fn ConfigurationRejectsImplicitVersionsCredentialUrlsAndHeaderOverrides() {
    let Root = tempfile::tempdir().unwrap();
    let McpConfig = Config(Root.path(), "normal", "latest");
    assert!(Mcp::New(vec![McpConfig], BTreeMap::new()).is_err());
    for Endpoint in [
        "file:///etc/passwd",
        "http://user:password@localhost/mcp",
        "https://localhost/mcp?token=secret",
        "https://localhost/mcp#fragment",
    ] {
        let mut McpConfig = Config(Root.path(), "normal", "2025-11-25");
        McpConfig.Transport = McpTransport::StreamableHttp {
            Endpoint: Endpoint.into(),
            HeaderSecrets: BTreeMap::new(),
            Enterprise: None,
        };
        assert!(Mcp::New(vec![McpConfig], BTreeMap::new()).is_err());
    }
    for Header in [
        "Host",
        "mcp-session-id",
        "Mcp-Param-test",
        "Cookie",
        "Content-Length",
    ] {
        let mut McpConfig = Config(Root.path(), "normal", "2025-11-25");
        McpConfig.Transport = McpTransport::StreamableHttp {
            Endpoint: "http://localhost/mcp".into(),
            HeaderSecrets: BTreeMap::from([(Header.into(), "Token".into())]),
            Enterprise: None,
        };
        assert!(
            Mcp::New(
                vec![McpConfig],
                BTreeMap::from([("Token".into(), Root.path().join("token"))])
            )
            .is_err()
        );
    }
}
#[tokio::test]
async fn ResourcesOfOfferingServersAreListedAndRead() {
    let Root = tempfile::tempdir().unwrap();
    for Revision in ["2025-11-25", "2026-07-28"] {
        let mut Offering = Config(Root.path(), "normal", Revision);
        Offering.Resources = true;
        let Mcp = Mcp::New(vec![Offering], BTreeMap::new()).unwrap();
        let Ask = |Name: &str, Arguments: Value| ToolCall {
            Id: "Call".into(),
            Name: Name.into(),
            Arguments,
        };
        let Listed = Mcp
            .Invoke(&Context("one"), &Ask("ListMcpResources", json!({})))
            .await
            .unwrap();
        assert_eq!(
            Listed.Content["Content"],
            json!([{"Uri":"note://one","Name":"one","Server":"local"},{"Uri":"note://two","Name":"two","Server":"local"}])
        );
        let Read = Ask(
            "ReadMcpResource",
            json!({"Server":"local","Uri":"note://two"}),
        );
        let Found = Mcp.Invoke(&Context("one"), &Read).await.unwrap();
        assert_eq!(Found.Content["Content"][0]["Text"], "text of note://two");
        assert!(Mcp.Preview(&Context("one"), &Read).unwrap().is_none());
        // A server of another workspace is not named.
        let mut Elsewhere = Context("two");
        Elsewhere.WorkspaceId = "b".into();
        assert!(Mcp.Invoke(&Elsewhere, &Read).await.unwrap().IsError);
        let Empty = Mcp
            .Invoke(&Elsewhere, &Ask("ListMcpResources", json!({})))
            .await
            .unwrap();
        assert_eq!(Empty.Content["Content"], json!([]));
        Mcp.Shutdown().await;
    }
    let Mcp = Mcp::New(
        vec![Config(Root.path(), "normal", "2025-11-25")],
        BTreeMap::new(),
    )
    .unwrap();
    assert!(!Mcp.Contains("ListMcpResources"));
}
#[tokio::test]
async fn EnterpriseIdentityIsExchangedForAnAccessToken() {
    use ArmillaryTools::Mcp::{EnterpriseIdentity, OauthClient};
    use std::os::unix::fs::PermissionsExt;
    for (Mode, Signs) in [("enterprise", true), ("wrong-issuer", false)] {
        let Root = tempfile::tempdir().unwrap();
        let (mut McpConfig, _Peer) = HttpConfig(Root.path(), Mode, "2025-11-25", "/mcp").await;
        let McpTransport::StreamableHttp {
            Endpoint,
            Enterprise,
            ..
        } = &mut McpConfig.Transport
        else {
            unreachable!()
        };
        let Origin = Endpoint.trim_end_matches("/mcp").to_owned();
        *Enterprise = Some(EnterpriseIdentity {
            Provider: OauthClient {
                Issuer: format!("{Origin}/idp"),
                ClientId: "desk".into(),
                ClientSecret: None,
            },
            IdToken: "identity".into(),
            Authorization: OauthClient {
                Issuer: format!("{Origin}/as"),
                ClientId: "host:1".into(),
                ClientSecret: Some("password".into()),
            },
            Scope: Some("tools read".into()),
        });
        let mut Secrets = BTreeMap::new();
        for (Name, Value) in [("identity", "identity"), ("password", "pass word")] {
            let Path = Root.path().join(Name);
            std::fs::write(&Path, Value).unwrap();
            std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o600)).unwrap();
            Secrets.insert(Name.to_owned(), Path);
        }
        let Mcp = Mcp::New(vec![McpConfig], Secrets).unwrap();
        let Result = Mcp.Invoke(&Context("one"), &Call("normal")).await.unwrap();
        assert_eq!(!Result.IsError, Signs, "{}", Result.Content);
        if !Signs {
            assert!(Result.Content.to_string().contains("Mcp.Identity"));
        }
        Mcp.Shutdown().await;
    }
}
