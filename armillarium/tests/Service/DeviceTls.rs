use super::*;
#[path = "EndpointOperations.rs"]
mod Operations;
use Armillarium::DeviceEndpoint::{SigningIdentity, Transport};
use aws_lc_rs::signature::{ED25519, ML_DSA_65, UnparsedPublicKey};
use axum::body::{Body, to_bytes};
use hyper::{Request, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::{net::SocketAddr, os::unix::fs::PermissionsExt, path::Path};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        self, ClientConfig, RootCertStore,
        crypto::aws_lc_rs::{default_provider, kx_group},
        pki_types::{CertificateDer, pem::PemObject},
    },
};

fn Certificate(Directory: &Path) {
    let Output = std::process::Command::new("openssl")
        .current_dir(Directory)
        .args([
            "req",
            "-x509",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            "device.key",
            "-out",
            "chain.pem",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-days",
            "1",
        ])
        .output()
        .unwrap();
    assert!(Output.status.success());
    std::fs::set_permissions(
        Directory.join("device.key"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
}

fn Settings(Directory: &Path, Address: SocketAddr) -> Config {
    let mut Config = Config::Initial().unwrap();
    Config.Bind = "127.0.0.1:0".parse().unwrap();
    Config.Host.DataDir = Directory.join("storage");
    Config.BrowserKeyFile = Directory.join("browser.key");
    Config.DeviceEndpoint = Some(DeviceEndpointConfig {
        Bind: Address.to_string(),
        CertificateChain: Directory.join("device/chain.pem").display().to_string(),
        PrivateKeyRef: "device.key".into(),
        IdentityRef: "host.keys".into(),
        PairingSeconds: 60,
        AllowWebSocket: None,
        PairingAttemptsPerMinute: 5,
    });
    Config
}

async fn Socket() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

#[test]
fn IdentityRequiresExplicitProvisioningAndRotation() {
    let Root = tempfile::tempdir().unwrap();
    let Dir = Root.path();
    std::fs::set_permissions(Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let Path = Dir.join("host.keys");
    assert!(SigningIdentity::Load(&Path).is_err());
    assert!(SigningIdentity::Rotate(&Path).is_err());
    SigningIdentity::Create(&Path).unwrap();
    assert!(SigningIdentity::Create(&Path).is_err());
    Certificate(Dir);
    let Host = ArmillaryServerPorts::Id();
    let Load = || {
        Transport::Load(
            &Host,
            &Dir.join("chain.pem"),
            &Dir.join("device.key"),
            &Path,
        )
    };
    let Original = Load().unwrap().Trust(true);
    assert_eq!(Original, Load().unwrap().Trust(true));
    SigningIdentity::Rotate(&Path).unwrap();
    let Fresh = Load().unwrap().Trust(true);
    assert_ne!(Original.Ed25519, Fresh.Ed25519);
    assert_ne!(Original.MlDsa65, Fresh.MlDsa65);
    assert_eq!(Original.SpkiSha256, Fresh.SpkiSha256);
    std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Load().is_err());
    std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut Bytes = zeroize::Zeroizing::new(std::fs::read(&Path).unwrap());
    *Bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&Path, &*Bytes).unwrap();
    assert!(Load().is_err());
    assert!(SigningIdentity::Rotate(&Path).is_err());
}

#[tokio::test]
async fn FailedStartupReleasesManagement() {
    let Root = tempfile::tempdir().unwrap();
    let Dir = Root.path().join("device");
    std::fs::create_dir(&Dir).unwrap();
    std::fs::set_permissions(&Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    Certificate(&Dir);
    let Occupied = Socket().await;
    for Case in ["Missing", "Conflict", "Occupied", "Mismatch"] {
        let Management = Socket().await;
        let Address = Management.local_addr().unwrap();
        let Bind = if Case == "Conflict" {
            Address
        } else {
            Occupied.local_addr().unwrap()
        };
        let Config = Settings(Root.path(), Bind);
        if Case == "Conflict" {
            SigningIdentity::Create(&Dir.join("host.keys")).unwrap();
        }
        if Case == "Mismatch" {
            std::fs::rename(Dir.join("chain.pem"), Dir.join("original.pem")).unwrap();
            Certificate(&Dir);
            std::fs::rename(Dir.join("original.pem"), Dir.join("chain.pem")).unwrap();
            assert!(
                Transport::Load(
                    &ArmillaryServerPorts::Id(),
                    &Dir.join("chain.pem"),
                    &Dir.join("device.key"),
                    &Dir.join("host.keys")
                )
                .is_err()
            );
        }
        let Service = Service::New(Config).await.unwrap();
        assert!(
            Armillarium::Prepare(Service, Management).await.is_err(),
            "{Case}"
        );
        TcpListener::bind(Address).await.unwrap();
    }
}

fn Client(Directory: &Path, Classic: bool, Alpn: &[u8]) -> TlsConnector {
    let mut Roots = RootCertStore::empty();
    Roots
        .add(CertificateDer::from_pem_file(Directory.join("chain.pem")).unwrap())
        .unwrap();
    let mut Provider = default_provider();
    Provider.kx_groups = if Classic {
        vec![kx_group::X25519]
    } else {
        vec![kx_group::X25519MLKEM768]
    };
    let mut Config = ClientConfig::builder_with_provider(Provider.into())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(Roots)
        .with_no_client_auth();
    Config.alpn_protocols = vec![Alpn.to_vec()];
    TlsConnector::from(Arc::new(Config))
}

type Http = http1::SendRequest<Body>;
async fn Open(Connector: &TlsConnector, Address: SocketAddr) -> (Http, [u8; 32]) {
    let Stream = Connector
        .connect(
            "localhost".try_into().unwrap(),
            TcpStream::connect(Address).await.unwrap(),
        )
        .await
        .unwrap();
    ProtocolStream(Stream).await
}

async fn ProtocolStream<I>(Stream: tokio_rustls::client::TlsStream<I>) -> (Http, [u8; 32])
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let Tls = &Stream.get_ref().1;
    assert_eq!(Tls.handshake_kind(), Some(rustls::HandshakeKind::Full));
    let Binding = Tls
        .export_keying_material([0; 32], DeviceTransportBindingLabel.as_bytes(), Some(&[]))
        .unwrap();
    let (Http, Drive) = http1::handshake(TokioIo::new(Stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = Drive.with_upgrades().await;
    });
    (Http, Binding)
}

fn Post(Path: &str, Value: Value) -> Request<Body> {
    Request::post(Path)
        .header(header::HOST, "localhost")
        .header(ProtocolHeader, CurrentProtocolVersion)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(Value.to_string()))
        .unwrap()
}

async fn Hello(Http: &mut Http, Trust: &DeviceEndpointTrust, Binding: &[u8; 32]) {
    let Request =
        json!({"Version":CurrentProtocolVersion,"Challenge":hex::encode([7;32]),"Capabilities":0});
    let Hello: DeviceHello = serde_json::from_value(Request.clone()).unwrap();
    let Response = Http
        .send_request(Post("/Api/V3/DeviceEndpoint/Hello", Request))
        .await
        .unwrap();
    let Bytes = to_bytes(
        Body::new(Response.into_body()),
        LimitDeviceHelloProofBytes as usize,
    )
    .await
    .unwrap();
    let Proof = DeviceHelloProof::Decode(&Bytes).unwrap();
    assert_eq!(Proof.Host.HostId, Trust.HostId);
    let Input = Hello.SigningInput(&Proof.Host, Binding).unwrap();
    UnparsedPublicKey::new(&ED25519, hex::decode(&Trust.Ed25519).unwrap())
        .verify(&Input, &hex::decode(Proof.Ed25519).unwrap())
        .unwrap();
    UnparsedPublicKey::new(&ML_DSA_65, hex::decode(&Trust.MlDsa65).unwrap())
        .verify(&Input, &hex::decode(Proof.MlDsa65).unwrap())
        .unwrap();
}

async fn DenyManagement(Http: &mut Http, Operator: &str) {
    let mut Cases = vec![
        ("GET", "/".to_owned()),
        ("GET", "/index.html".into()),
        ("HEAD", "/Api/V3/Devices/id/Calls".into()),
        ("GET", "/Api/V3/Devices/id%2fother/Calls".into()),
        ("GET", "/Api/V3/DeviceEndpoint/Carrier".into()),
    ];
    for Route in HttpRoutes {
        if DeviceRoutes
            .iter()
            .any(|Entry| Entry.Http.Operation == Route.Operation)
        {
            continue;
        }
        let Path = Route
            .Path
            .split('/')
            .map(|Part| if Part.starts_with('{') { "id" } else { Part })
            .collect::<Vec<_>>()
            .join("/");
        Cases.push((Route.Method, Path));
    }
    for (Method, Path) in Cases {
        let Request = Request::builder()
            .method(Method.to_ascii_uppercase().as_str())
            .uri(&Path)
            .header(header::HOST, "localhost")
            .header(ProtocolHeader, CurrentProtocolVersion)
            .header("X-Forwarded-For", "127.0.0.1")
            .header(header::AUTHORIZATION, format!("Bearer {Operator}"))
            .body(Body::empty())
            .unwrap();
        let Response = Http.send_request(Request).await.unwrap();
        assert_eq!(Response.status(), StatusCode::NOT_FOUND, "{Method} {Path}");
        assert!(!Response.headers().contains_key(header::LOCATION));
        to_bytes(Body::new(Response.into_body()), 65536)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn IndependentListenerBindsEachHelloAndOnlyAllowsItsOwnMember() {
    let Root = tempfile::tempdir().unwrap();
    let Dir = Root.path().join("device");
    std::fs::create_dir(&Dir).unwrap();
    std::fs::set_permissions(&Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    SigningIdentity::Create(&Dir.join("host.keys")).unwrap();
    Certificate(&Dir);
    let Management = Socket().await;
    let Control = Management.local_addr().unwrap();
    let Address = Socket().await.local_addr().unwrap();
    let Service = Service::New(Settings(Root.path(), Address)).await.unwrap();
    let Operator = OwnerKey(&Service).await;
    let Trust = Transport::Load(
        &Service.Host.HostId,
        &Dir.join("chain.pem"),
        &Dir.join("device.key"),
        &Dir.join("host.keys"),
    )
    .unwrap()
    .Trust(true);
    let Prepared = Armillarium::Prepare(Service.clone(), Management)
        .await
        .unwrap();
    let Stop = tokio_util::sync::CancellationToken::new();
    assert!(SigningIdentity::Rotate(&Dir.join("host.keys")).is_err());
    let Running = tokio::spawn(Prepared.Run(Stop.clone().cancelled_owned()));
    let Grant: DevicePairingIssued = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{Control}/Api/V3/DevicePairings"))
        .bearer_auth(&Operator)
        .header(ProtocolHeader, CurrentProtocolVersion)
        .json(&json!({"Purpose":"New"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    for Bad in [
        Client(&Dir, true, DeviceTransportAlpn.as_bytes()),
        Client(&Dir, false, b"http/1.1"),
    ] {
        assert!(
            Bad.connect(
                "localhost".try_into().unwrap(),
                TcpStream::connect(Address).await.unwrap()
            )
            .await
            .is_err()
        );
    }
    let Connector = Client(&Dir, false, DeviceTransportAlpn.as_bytes());
    let (mut Early, _) = Open(&Connector, Address).await;
    assert!(
        Early
            .send_request(Post("/Api/V3/Devices", json!({})))
            .await
            .is_err()
    );
    let (mut Http, Binding) = Open(&Connector, Address).await;
    Hello(&mut Http, &Trust, &Binding).await;
    DenyManagement(&mut Http, &Operator).await;
    let mut Join = Post(
        "/Api/V3/Devices",
        json!({"Name":"router","Platform":"Linux","Capabilities":{"Platform":"Linux","Gpus":[],"Programs":[],"ShellAccess":true}}),
    );
    Join.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {}", Grant.Credential).parse().unwrap(),
    );
    let Response = Http.send_request(Join).await.unwrap();
    assert_eq!(Response.status(), StatusCode::OK);
    let Joined: DeviceJoined = serde_json::from_slice(
        &to_bytes(Body::new(Response.into_body()), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let (mut Next, Other) = Open(&Connector, Address).await;
    assert!(Binding != Other);
    Hello(&mut Next, &Trust, &Other).await;
    let Lease = |Key: &str| {
        let mut Request = Post(
            &format!("/Api/V3/Devices/{}/Lease", Joined.Device.Id),
            json!({"Platform":"Linux"}),
        );
        Request.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {Key}").parse().unwrap(),
        );
        Request
    };
    for (Key, Expected) in [
        (&Operator, StatusCode::UNAUTHORIZED),
        (Joined.Credential.as_ref().unwrap(), StatusCode::OK),
    ] {
        let Response = Next.send_request(Lease(Key)).await.unwrap();
        assert_eq!(Response.status(), Expected);
        to_bytes(Body::new(Response.into_body()), 65536)
            .await
            .unwrap();
    }
    let Key = Joined.Credential.as_ref().unwrap();
    let Calls = Request::get(format!(
        "/Api/V3/Devices/{}/Calls?Host=router",
        Joined.Device.Id
    ))
    .header(header::HOST, "localhost")
    .header(ProtocolHeader, CurrentProtocolVersion)
    .header(header::AUTHORIZATION, format!("Bearer {Key}"))
    .body(Body::empty())
    .unwrap();
    let mut Stream = Http.send_request(Calls).await.unwrap();
    assert_eq!(Stream.status(), StatusCode::OK);
    let Monitor = reqwest::Client::builder().no_proxy().build().unwrap();
    let Connections = || {
        Monitor
            .get(format!("http://{Control}/Api/V3/DeviceConnections"))
            .header(ProtocolHeader, CurrentProtocolVersion)
            .bearer_auth(&Operator)
            .send()
    };
    let Report = Connections()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        Report["Items"],
        json!([{"DeviceId":Joined.Device.Id,"Carrier":"Tcp","ProofSent":true,"TlsVersion":"1.3","KeyExchange":"X25519MLKEM768"}])
    );
    Operations::OpenFolderAndAnswerShell(&mut Next, &mut Stream, &Joined, &Operator, Control).await;
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!(
            "http://{Control}/Api/V3/Devices/{}/Revoke",
            Joined.Device.Id
        ))
        .bearer_auth(&Operator)
        .header(ProtocolHeader, CurrentProtocolVersion)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        to_bytes(Body::new(Stream.into_body()), 65536),
    )
    .await
    .unwrap()
    .unwrap();
    let Report = Connections()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(Report["Items"], json!([]));
    let Denied = Next.send_request(Lease(Key)).await.unwrap();
    assert_eq!(Denied.status(), StatusCode::UNAUTHORIZED);
    to_bytes(Body::new(Denied.into_body()), 65536)
        .await
        .unwrap();
    assert!(
        Next.send_request(Post("/Api/V3/DeviceEndpoint/Hello", json!({})))
            .await
            .is_err()
    );
    Stop.cancel();
    Running.await.unwrap().unwrap();
    TcpListener::bind(Address).await.unwrap();
    TcpListener::bind(Control).await.unwrap();
}

#[tokio::test]
async fn OperatorExportsOnlyTheExistingHostPublicIdentity() {
    let Root = tempfile::tempdir().unwrap();
    let Config = Settings(Root.path(), Socket().await.local_addr().unwrap());
    let Path = Root.path().join("server.json");
    std::fs::write(&Path, serde_json::to_vec(&Config).unwrap()).unwrap();
    let Run = |Args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_armillarium"))
            .arg("device-identity")
            .arg("--config")
            .arg(&Path)
            .args(Args)
            .output()
            .unwrap()
    };
    let Created = Run(&["create"]);
    assert!(Created.status.success());
    assert!(Created.stdout.is_empty());
    assert!(!Run(&["create"]).status.success());
    let Dir = Root.path().join("device");
    Certificate(&Dir);
    assert!(!Run(&["show"]).status.success());
    let Service = Service::New(Config).await.unwrap();
    let Show = |Args: &[&str]| {
        let Output = Run(Args);
        assert!(Output.status.success());
        serde_json::from_slice::<DeviceEndpointTrust>(&Output.stdout).unwrap()
    };
    let Original = Show(&["show", "--pin"]);
    assert_eq!(Original.HostId, Service.Host.HostId);
    assert!(Original.SpkiSha256.is_some());
    assert!(Show(&["show"]).SpkiSha256.is_none());
    Service.Stop().await;
    assert!(Run(&["rotate"]).status.success());
    let Changed = Show(&["show", "--pin"]);
    assert_eq!(Original.HostId, Changed.HostId);
    assert_ne!(Original.Ed25519, Changed.Ed25519);
    assert_ne!(Original.MlDsa65, Changed.MlDsa65);
    assert_eq!(Original.SpkiSha256, Changed.SpkiSha256);
}

#[tokio::test]
async fn WebSocketAcceptsOnlyAnUncredentialedCarrierAndNeverPlainHttp() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        client_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    let Root = tempfile::tempdir().unwrap();
    let Dir = Root.path().join("device");
    std::fs::create_dir(&Dir).unwrap();
    std::fs::set_permissions(&Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    SigningIdentity::Create(&Dir.join("host.keys")).unwrap();
    Certificate(&Dir);
    let Address = Socket().await.local_addr().unwrap();
    let mut Config = Settings(Root.path(), Address);
    Config.DeviceEndpoint.as_mut().unwrap().AllowWebSocket = Some(true);
    let Service = Service::New(Config).await.unwrap();
    let Prepared = Armillarium::Prepare(Service.clone(), Socket().await)
        .await
        .unwrap();
    let Stop = tokio_util::sync::CancellationToken::new();
    let Running = tokio::spawn(Prepared.Run(Stop.clone().cancelled_owned()));
    let Connector = Client(&Dir, true, b"http/1.1");
    let Connect = || async {
        Connector
            .connect(
                "localhost".try_into().unwrap(),
                TcpStream::connect(Address).await.unwrap(),
            )
            .await
            .unwrap()
    };
    let Upgrade = || {
        let mut Request = "wss://localhost/Api/V3/DeviceEndpoint/Carrier"
            .into_client_request()
            .unwrap();
        Request.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            DeviceTransportWebSocketProtocol.parse().unwrap(),
        );
        Request
    };
    for Variant in [
        "Path",
        "Query",
        "Origin",
        "Authorization",
        "Cookie",
        "Sec-WebSocket-Extensions",
        "Sec-WebSocket-Protocol",
    ] {
        let mut Request = Upgrade();
        match Variant {
            "Path" => *Request.uri_mut() = "wss://localhost/Api/V3/Devices".parse().unwrap(),
            "Query" => {
                *Request.uri_mut() = "wss://localhost/Api/V3/DeviceEndpoint/Carrier?target=other"
                    .parse()
                    .unwrap()
            }
            Name => {
                Request.headers_mut().insert(
                    header::HeaderName::from_bytes(Name.as_bytes()).unwrap(),
                    "invalid".parse().unwrap(),
                );
            }
        }
        assert!(
            client_async(Request, Connect().await).await.is_err(),
            "{Variant}"
        );
    }
    for Data in [
        Message::text("test"),
        Message::binary(vec![0; LimitDeviceCarrierFrameBytes as usize + 1]),
        Message::binary(b"GET / HTTP/1.1\r\n\r\n".to_vec()),
    ] {
        let (mut Socket, Response) = client_async(Upgrade(), Connect().await).await.unwrap();
        assert_eq!(Response.status(), StatusCode::SWITCHING_PROTOCOLS);
        Socket.send(Data).await.unwrap();
        let Reply = tokio::time::timeout(Duration::from_secs(2), Socket.next())
            .await
            .unwrap();
        assert!(!matches!(
            Reply,
            Some(Ok(Message::Binary(_) | Message::Text(_)))
        ));
    }
    let (mut Active, _) = client_async(Upgrade(), Connect().await).await.unwrap();
    Stop.cancel();
    tokio::time::timeout(Duration::from_secs(3), Running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!matches!(
        tokio::time::timeout(Duration::from_secs(1), Active.next())
            .await
            .unwrap(),
        Some(Ok(Message::Binary(_)))
    ));
    TcpListener::bind(Address).await.unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn SandboxGuestReceivesOnlyItsApprovedPairingOnce() {
    use Armillarium::SandboxGuest::{Guest, Pairing};
    use ArmillaryServerPorts::{Digest, Sandboxes::DevicePorts};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixStream,
    };
    let Root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(Root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let Dir = Root.path().join("device");
    std::fs::create_dir(&Dir).unwrap();
    std::fs::set_permissions(&Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    SigningIdentity::Create(&Dir.join("host.keys")).unwrap();
    Certificate(&Dir);
    let Service = Service::New(Settings(Root.path(), Socket().await.local_addr().unwrap()))
        .await
        .unwrap();
    let Secret = OwnerKey(&Service).await;
    let Issuer = Service.Identity.Authenticate(&Secret).await.unwrap().0;
    let Target = ArmillaryServerCore::ReserveGuest(
        "manager".into(),
        "vm".into(),
        1,
        "owner".into(),
        "a".repeat(64),
        "/work",
    )
    .unwrap();
    let Entry:SandboxAssignment=serde_json::from_value(json!({"SandboxId":"example","Identity":Target,
        "Template":{"Id":"base","Cpus":1,"MemoryMiB":512,"DiskGiB":1,"NetworkProfile":"Isolated","Digest":Target.TemplateDigest}})).unwrap();
    let Hash = Digest(&serde_json::to_vec(&(&Entry, SandboxAction::Start)).unwrap());
    for Valid in [false, true] {
        let Intent:SandboxIntent=serde_json::from_value(json!({
            "InstanceId":"vm","ApprovalId":"approved","ApprovalExpiresAtUnixMs":4102444800000_u64,
            "Operation":{"Id":if Valid {"new"}else{"other"},"SandboxId":"example","ExpectedGeneration":1,
            "Action":"Start","State":"Approved","ParametersDigest":Hash,"PrincipalId":"operator"}})).unwrap();
        let (Sender, Receiver) = tokio::sync::oneshot::channel();
        let Pairing = Pairing {
            Issuer: Issuer.clone(),
            Target: DevicePairingIssue {
                Purpose: DevicePairingPurpose::New,
                Rejoin: None,
            },
            Delivered: Sender,
        };
        let Guest =
            Guest::Bind(Service.clone(), Root.path(), &Entry, &Intent, Some(Pairing)).unwrap();
        assert!(Guest::Bind(Service.clone(), Root.path(), &Entry, &Intent, None).is_err());
        let Ports = DevicePorts::Directory(Root.path(), &Entry, &Intent).unwrap();
        let mut Pair = UnixStream::connect(Ports.join("pair")).await.unwrap();
        let _Requests = UnixStream::connect(Ports.join("requests")).await.unwrap();
        let _Calls = UnixStream::connect(Ports.join("calls")).await.unwrap();
        let Running = tokio::spawn(Guest.Run());
        let Request = if Valid {
            r#"{"Purpose":"New"}"#
        } else {
            r#"{"Purpose":"Rejoin","Rejoin":"other"}"#
        };
        Pair.write_all(format!("{Request}\n").as_bytes())
            .await
            .unwrap();
        let Delivered = tokio::time::timeout(Duration::from_secs(3), Receiver)
            .await
            .unwrap();
        assert!(!Ports.exists());
        if Valid {
            let mut Lines = BufReader::new(Pair).lines();
            let Value: DevicePairingIssued =
                serde_json::from_str(&Lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(Value.PairingId, Delivered.unwrap());
            assert_eq!(Value.HostId, Service.HostId);
            assert_eq!(Value.Target.Purpose, DevicePairingPurpose::New);
            assert!(Lines.next_line().await.unwrap().is_none());
            Running.abort();
        } else {
            assert!(Delivered.is_err());
            assert!(Running.await.unwrap().is_err());
        }
    }
}
