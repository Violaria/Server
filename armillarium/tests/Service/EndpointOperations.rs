use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn Authorized(mut Request: Request<Body>, Key: &str) -> Request<Body> {
    Request.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {Key}").parse().unwrap(),
    );
    Request
}

async fn Exchange(
    Http: &mut Http,
    Request: Request<Body>,
    Key: &str,
    Expected: StatusCode,
) -> Value {
    let Response = Http.send_request(Authorized(Request, Key)).await.unwrap();
    assert_eq!(Response.status(), Expected);
    let Data = axum::body::to_bytes(Body::new(Response.into_body()), 65536)
        .await
        .unwrap();
    serde_json::from_slice(&Data).unwrap()
}

fn Get(Path: &str) -> Request<Body> {
    Request::get(Path)
        .header(header::HOST, "localhost")
        .header(ProtocolHeader, CurrentProtocolVersion)
        .body(Body::empty())
        .unwrap()
}

fn Management(
    Control: SocketAddr,
    Method: Method,
    Path: &str,
    Key: &str,
) -> reqwest::RequestBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .request(Method, format!("http://{Control}/Api/V3/Devices{Path}"))
        .header(ProtocolHeader, CurrentProtocolVersion)
        .bearer_auth(Key)
}

async fn NextCall(Stream: &mut hyper::Response<hyper::body::Incoming>) -> DeviceCall {
    use hyper::body::Body as _;
    let mut Bytes = Vec::new();
    loop {
        let Frame = std::future::poll_fn(|Cx| std::pin::Pin::new(Stream.body_mut()).poll_frame(Cx))
            .await
            .unwrap()
            .unwrap();
        Bytes.extend_from_slice(Frame.data_ref().unwrap());
        let Some(End) = Bytes.windows(2).position(|Window| Window == b"\n\n") else {
            continue;
        };
        let Event = String::from_utf8(Bytes.drain(..End + 2).collect()).unwrap();
        if let Some(Data) = Event.lines().find_map(|Line| Line.strip_prefix("data:")) {
            return serde_json::from_str(Data.trim()).unwrap();
        }
    }
}

pub(super) async fn OpenFolderAndAnswerShell(
    Http: &mut Http,
    Stream: &mut hyper::Response<hyper::body::Incoming>,
    Joined: &DeviceJoined,
    Operator: &str,
    Control: SocketAddr,
) {
    let Id = &Joined.Device.Id;
    let Key = Joined.Credential.as_ref().unwrap();
    let Path = format!("/Api/V3/Devices/{Id}");
    let Duplicate = Management(
        Control,
        Method::GET,
        &format!("/{Id}/Calls?Host=second"),
        Key,
    )
    .timeout(Duration::from_secs(3))
    .send()
    .await
    .unwrap();
    assert_eq!(Duplicate.status(), StatusCode::CONFLICT);
    assert_eq!(
        Duplicate.json::<Value>().await.unwrap()["Error"]["Code"],
        "Device.Duplicate"
    );
    let Folder = Post(&format!("{Path}/Folders"), json!({"Path":"/srv/project"}));
    let Registered = Exchange(Http, Folder, Key, StatusCode::OK).await;
    assert_eq!(Registered["DeviceId"], Id.as_str());
    assert_eq!(Registered["Path"], "/srv/project");
    let Size = json!({"Rows":24,"Columns":80});
    let Start = json!({"Size":Size});
    Exchange(
        Http,
        Post(&format!("{Path}/Shells"), Start.clone()),
        Key,
        StatusCode::NOT_FOUND,
    )
    .await;
    let Open = Management(Control, Method::POST, &format!("/{Id}/Shells"), Operator).json(&Start);
    let Request = tokio::spawn(Open.send());
    let Frame = tokio::time::timeout(Duration::from_secs(5), NextCall(Stream))
        .await
        .unwrap();
    assert_eq!(Frame.Kind, DeviceCallKind::Shell);
    let Call = Frame.Call.unwrap();
    assert_eq!(Call.Arguments["Operation"]["Kind"], "Open");
    let Reply = json!({"Shell":{"Id":Call.Id,"State":"Running","Program":"/bin/sh","Cwd":"/srv",
         "Size":Size,"FirstCursor":"0","NextCursor":"0","Data":"","Gap":false,"Applied":0,"StartedAt":"2026-12-12T12:00:00Z"}});
    let Target = format!("{Path}/Calls/{}/Reply", Frame.Id);
    Exchange(
        Http,
        Post(&Target, Reply.clone()),
        Operator,
        StatusCode::UNAUTHORIZED,
    )
    .await;
    Exchange(Http, Post(&Target, Reply.clone()), Key, StatusCode::OK).await;
    let Response = Request
        .await
        .unwrap()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<DeviceShellView>()
        .await
        .unwrap();
    assert_eq!(Response.Id, Call.Id);
    let Repeated = Exchange(Http, Post(&Target, Reply), Key, StatusCode::CONFLICT).await;
    assert_eq!(Repeated["Error"]["Code"], "Device.CallEnded");
}

async fn OverWebSocket(Dir: &Path, Address: SocketAddr) -> (Http, [u8; 32]) {
    use tokio_tungstenite::{
        client_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    let Outer = Client(Dir, true, b"http/1.1")
        .connect(
            "localhost".try_into().unwrap(),
            TcpStream::connect(Address).await.unwrap(),
        )
        .await
        .unwrap();
    let mut Upgrade = "wss://localhost/Api/V3/DeviceEndpoint/Carrier"
        .into_client_request()
        .unwrap();
    Upgrade.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        DeviceTransportWebSocketProtocol.parse().unwrap(),
    );
    let (mut Socket, _) = client_async(Upgrade, Outer).await.unwrap();
    let (Transport, mut Peer) = tokio::io::duplex(65536);
    tokio::spawn(async move {
        let mut Data = vec![0; 16384];
        loop {
            tokio::select! {
                Message=Socket.next()=>match Message{
                    Some(Ok(Message::Binary(Bytes)))=>{if Peer.write_all(&Bytes).await.is_err(){break;}},
                    _=>break,
                },
                Sent=Peer.read(&mut Data)=>{
                    let Ok(Length)=Sent else{break;};
                    if Length==0 || Socket.send(Message::binary(Data[..Length].to_vec())).await.is_err(){break;}
                }
            }
        }
    });
    let Inner = Client(Dir, false, DeviceTransportAlpn.as_bytes())
        .connect("localhost".try_into().unwrap(), Transport)
        .await
        .unwrap();
    ProtocolStream(Inner).await
}

async fn Enroll(Control: SocketAddr, Key: &str, Name: &str) -> DeviceJoined {
    Management(Control, Method::POST, "", Key)
        .json(&json!({"Name":Name,"Platform":"Linux"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn MakeTransfer(Service: &Service, From: &str, To: &str, Id: &str, Mode: TransferMode) {
    let Direct = Mode == TransferMode::Direct;
    let File = TransferFile {
        Path: "test".into(),
        Bytes: 4,
        Sha256: ArmillaryServerPorts::Digest(b"data"),
    };
    Service
        .Host
        .Store
        .CreateTransfer(
            &ArmillaryStore::TransferRecord {
                Id: Id.into(),
                SessionId: "session".into(),
                Principal: "owner".into(),
                SourceDevice: From.into(),
                TargetDevice: To.into(),
                SourcePath: "/src".into(),
                TargetPath: "/dst".into(),
                Manifest: TransferManifest {
                    Name: "test".into(),
                    Directory: true,
                    Files: vec![File],
                    Bytes: 4,
                },
                Mode,
                Endpoint: None,
                Ticket: Direct.then(|| "ticket".into()),
                Key: Direct.then(|| ArmillaryServerPorts::Digest(b"key")),
                Offer: None,
                State: TransferState::Running,
            },
            24,
        )
        .await
        .unwrap();
}

fn Chunk(Path: &str) -> Request<Body> {
    Request::put(Path)
        .header(header::HOST, "localhost")
        .header(ProtocolHeader, CurrentProtocolVersion)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(Body::from("data"))
        .unwrap()
}

#[tokio::test]
async fn BothListenersShareChunkReceiptsAndARevocableWebSocketBridge() {
    tokio::time::timeout(Duration::from_secs(20), MixedTransfer())
        .await
        .unwrap();
}

async fn MixedTransfer() {
    let Root = tempfile::tempdir().unwrap();
    let Dir = Root.path().join("device");
    std::fs::create_dir(&Dir).unwrap();
    std::fs::set_permissions(&Dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    SigningIdentity::Create(&Dir.join("host.keys")).unwrap();
    Certificate(&Dir);
    let ManagementSocket = Socket().await;
    let Control = ManagementSocket.local_addr().unwrap();
    let Address = Socket().await.local_addr().unwrap();
    let mut Config = Settings(Root.path(), Address);
    Config.DeviceEndpoint.as_mut().unwrap().AllowWebSocket = Some(true);
    let Service = Service::New(Config).await.unwrap();
    let Operator = OwnerKey(&Service).await;
    let Trust = Transport::Load(
        &Service.Host.HostId,
        &Dir.join("chain.pem"),
        &Dir.join("device.key"),
        &Dir.join("host.keys"),
    )
    .unwrap()
    .Trust(true);
    let Prepared = Armillarium::Prepare(Service.clone(), ManagementSocket)
        .await
        .unwrap();
    let Stop = tokio_util::sync::CancellationToken::new();
    let Running = tokio::spawn(Prepared.Run(Stop.clone().cancelled_owned()));
    let A = Enroll(Control, &Operator, "source").await;
    let B = Enroll(Control, &Operator, "target").await;
    let From = &A.Device.Id;
    let To = &B.Device.Id;
    let Source = A.Credential.as_ref().unwrap();
    let Target = B.Credential.as_ref().unwrap();
    MakeTransfer(&Service, From, To, "chunks", TransferMode::Relay).await;
    MakeTransfer(&Service, From, To, "pair", TransferMode::Direct).await;
    let (mut Http, Binding) = OverWebSocket(&Dir, Address).await;
    Hello(&mut Http, &Trust, &Binding).await;
    Exchange(
        &mut Http,
        Get(&format!("/Api/V3/Devices/{To}/Calls")),
        Source,
        StatusCode::NOT_FOUND,
    )
    .await;
    let SourcePath = format!("/Api/V3/Devices/{From}/Transfers/chunks/Chunks/0/0");
    let TargetPath = format!("/{To}/Transfers/chunks/Chunks/0/0");
    Exchange(&mut Http, Chunk(&SourcePath), Target, StatusCode::NOT_FOUND).await;
    Exchange(
        &mut Http,
        Chunk(&format!("/Api/V3/Devices{TargetPath}")),
        Target,
        StatusCode::NOT_FOUND,
    )
    .await;
    let Original = Exchange(&mut Http, Chunk(&SourcePath), Source, StatusCode::OK).await;
    let Bytes = Management(Control, Method::GET, &TargetPath, Target)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(Bytes.as_ref(), b"data");
    let Receipt = json!({"Bytes":4,"Sha256":ArmillaryServerPorts::Digest(&Bytes)});
    let Delivered = Management(Control, Method::POST, &TargetPath, Target)
        .json(&Receipt)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<TransferChunk>()
        .await
        .unwrap();
    assert_eq!(Delivered.State, TransferChunkState::Delivered);
    assert_eq!(Service.Host.Store.StagedTransferBytes().await.unwrap(), 0);
    drop(Http);
    let (mut Http, Binding) = OverWebSocket(&Dir, Address).await;
    Hello(&mut Http, &Trust, &Binding).await;
    let Transfers = format!("/Api/V3/Devices/{From}/Transfers");
    let Progress = Exchange(
        &mut Http,
        Get(&format!("{Transfers}/chunks")),
        Source,
        StatusCode::OK,
    )
    .await;
    assert_eq!(Progress["Chunks"][0]["State"], "Delivered");
    let Again = Exchange(&mut Http, Chunk(&SourcePath), Source, StatusCode::OK).await;
    assert_eq!(Again["Sha256"], Original["Sha256"]);
    assert_eq!(Again["State"], "Delivered");
    // A mixed-role report must not persist even its source-only fields.
    let Endpoint = "192.0.2.7:7100";
    let Mixed = json!({"Offer":{"Endpoints":[Endpoint]},"Endpoint":Endpoint,"Relay":true});
    Exchange(
        &mut Http,
        Post(&format!("{Transfers}/pair/Report"), Mixed),
        Source,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let Pair = Service.Store.Transfer("pair").await.unwrap().unwrap();
    assert!(Pair.Offer.is_none() && Pair.Endpoint.is_none());
    assert_eq!(Pair.Mode, TransferMode::Direct);
    let Bridge = format!("{Transfers}/pair/Bridge");
    let mut Invalid = Get(&Bridge);
    Invalid
        .headers_mut()
        .insert(header::UPGRADE, "armillary-bridge".parse().unwrap());
    Exchange(&mut Http, Invalid, Source, StatusCode::BAD_REQUEST).await;
    let mut Request = Get(&Bridge);
    Request
        .headers_mut()
        .insert(header::CONNECTION, "upgrade".parse().unwrap());
    Request
        .headers_mut()
        .insert(header::UPGRADE, "armillary-bridge".parse().unwrap());
    let Response = Http
        .send_request(Authorized(Request, Source))
        .await
        .unwrap();
    assert_eq!(Response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut Left = TokioIo::new(hyper::upgrade::on(Response).await.unwrap());
    let Response = Management(
        Control,
        Method::GET,
        &format!("/{To}/Transfers/pair/Bridge"),
        Target,
    )
    .header(header::CONNECTION, "upgrade")
    .header(header::UPGRADE, "armillary-bridge")
    .send()
    .await
    .unwrap();
    assert_eq!(Response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut Right = Response.upgrade().await.unwrap();
    assert_eq!(Left.read_u8().await.unwrap(), b'!');
    assert_eq!(Right.read_u8().await.unwrap(), b'!');
    Left.write_all(b"L").await.unwrap();
    Left.flush().await.unwrap();
    assert_eq!(Right.read_u8().await.unwrap(), b'L');
    Right.write_all(b"R").await.unwrap();
    Right.flush().await.unwrap();
    assert_eq!(Left.read_u8().await.unwrap(), b'R');
    assert_eq!(
        Service.Store.Transfer("pair").await.unwrap().unwrap().Mode,
        TransferMode::Bridge
    );
    Management(Control, Method::POST, &format!("/{To}/Revoke"), &Operator)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        assert!(Left.read_u8().await.is_err());
        assert!(Right.read_u8().await.is_err());
    })
    .await
    .unwrap();
    Stop.cancel();
    Running.await.unwrap().unwrap();
}
