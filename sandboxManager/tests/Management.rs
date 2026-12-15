use ArmillaryProtocol::{
    SandboxAction, SandboxAssignment, SandboxIntent, SandboxOperation, SandboxOperationState,
};
use ArmillarySandboxManager::{
    Backend, Client, Credentials, Manager, Outcome, ParametersDigest, Serve,
};
use ArmillaryServerPorts::{
    Digest,
    Sandboxes::{Control, Inventory},
};
use async_trait::async_trait;
use serde_json::json;
use std::{
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, time::Instant};

fn Now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn Target() -> SandboxAssignment {
    serde_json::from_value(json!({
        "SandboxId":"sandbox",
        "Identity":{"ManagerId":"manager","InstanceId":"vm","Generation":3,"PrincipalId":"guest","DeviceId":"device","KeyId":"guest-key","FolderId":"work","TemplateDigest":"a".repeat(64)},
        "Template":{"Id":"template","Digest":"a".repeat(64),"Cpus":1,"MemoryMiB":512,"DiskGiB":1,"NetworkProfile":"Isolated"}
    })).unwrap()
}

fn Intent(Id: &str) -> SandboxIntent {
    let Action = SandboxAction::Start;
    SandboxIntent {
        Retirement: None,
        InstanceId: "vm".into(),
        ApprovalId: format!("approval-{Id}"),
        ApprovalExpiresAtUnixMs: Now() + 60000,
        Operation: SandboxOperation {
            Id: Id.into(),
            SandboxId: "sandbox".into(),
            ExpectedGeneration: 3,
            PrincipalId: "operator".into(),
            ParametersDigest: ParametersDigest(&Target(), &Action).unwrap(),
            Action,
            State: SandboxOperationState::Approved,
        },
    }
}

struct Counter(AtomicUsize);
#[async_trait]
impl Backend for Counter {
    fn Running(&self, _: &SandboxAssignment) -> bool {
        true
    }
    fn Supports(&self, Action: &SandboxAction) -> bool {
        *Action == SandboxAction::Start
    }
    async fn Apply(&self, _: &SandboxAssignment, Intent: &SandboxIntent, _: Instant) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
        if Intent.Operation.Id == "lost" {
            std::future::pending().await
        } else {
            Outcome::Succeeded
        }
    }
}

fn Openssl(Dir: &Path, Args: &[&str]) -> Vec<u8> {
    let Output = Command::new("openssl")
        .current_dir(Dir)
        .args(Args)
        .output()
        .unwrap();
    assert!(
        Output.status.success(),
        "{}",
        String::from_utf8_lossy(&Output.stderr)
    );
    Output.stdout
}

fn Issue(Dir: &Path) {
    Openssl(
        Dir,
        &[
            "req",
            "-new",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-x509",
            "-days",
            "1",
            "-subj",
            "/CN=Test",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        ],
    );
    for Name in ["control", "manager", "other"] {
        Openssl(
            Dir,
            &[
                "req",
                "-new",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-subj",
                &format!("/CN={Name}"),
                "-keyout",
                &format!("{Name}.key"),
                "-out",
                "request",
            ],
        );
        let Role = if Name == "manager" {
            "serverAuth"
        } else {
            "clientAuth"
        };
        std::fs::write(
            Dir.join("extensions"),
            format!(
                "subjectAltName=DNS:localhost\nextendedKeyUsage={Role}\nbasicConstraints=CA:FALSE\n"
            ),
        )
        .unwrap();
        Openssl(
            Dir,
            &[
                "x509",
                "-req",
                "-in",
                "request",
                "-days",
                "1",
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-extfile",
                "extensions",
                "-out",
                &format!("{Name}.pem"),
            ],
        );
    }
}

fn Keys(Dir: &Path, Local: &str, Peer: &str) -> Credentials {
    let Der = Openssl(
        Dir,
        &["x509", "-in", &format!("{Peer}.pem"), "-outform", "DER"],
    );
    Credentials {
        Authority: Dir.join("ca.pem"),
        Certificate: Dir.join(format!("{Local}.pem")),
        PrivateKey: Dir.join(format!("{Local}.key")),
        PeerSha256: Digest(&Der),
    }
}

async fn Launch(
    Dir: &Path,
    Driver: Option<Arc<dyn Backend>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let Manager = Manager::Open(
        "manager".into(),
        vec![Target()],
        &Dir.join("journal"),
        Driver,
    )
    .await
    .unwrap();
    let Server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Address = Server.local_addr().unwrap();
    let Keys = Keys(Dir, "manager", "control");
    (
        Address,
        tokio::spawn(async move { Serve(Server, Keys, Arc::new(Manager)).await.unwrap() }),
    )
}

fn Connect(Dir: &Path, Address: SocketAddr) -> Client {
    Client::New(
        Address,
        "localhost".into(),
        "manager".into(),
        Keys(Dir, "control", "manager"),
        Duration::from_secs(5),
    )
    .unwrap()
}

#[tokio::test]
async fn DedicatedCertificatesAreRequiredInBothDirections() {
    let Dir = tempfile::tempdir().unwrap();
    let Path = Dir.path();
    Issue(Path);
    let (Address, Server) = Launch(Path, None).await;
    let Good = Connect(Path, Address);
    let Checked = Good.Inspect("manager", "vm").await.unwrap();
    assert_eq!(Checked.Identity, Target().Identity);
    assert_eq!(Checked.SandboxId, "sandbox");
    assert!(!Checked.ReadyForProbe);
    assert_eq!(Good.List().await.unwrap(), [Target().Identity]);
    assert_eq!(
        Good.Dispatch(&Intent("op")).await.unwrap_err().Code,
        "Sandbox.Unsupported"
    );
    assert_eq!(
        Good.Receipt("op").await.unwrap_err().Code,
        "Sandbox.NotFound"
    );
    for (Local, Peer, Name) in [
        ("other", "manager", "localhost"),
        ("control", "other", "localhost"),
        ("control", "manager", "unrelated.invalid"),
    ] {
        let Client = Client::New(
            Address,
            Name.into(),
            "manager".into(),
            Keys(Path, Local, Peer),
            Duration::from_secs(5),
        )
        .unwrap();
        assert!(Client.List().await.is_err());
    }
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut Guest = tokio::net::TcpStream::connect(Address).await.unwrap();
    Guest
        .write_all(b"GET /Api/V3/Devices HTTP/1.1\r\n\r\n")
        .await
        .unwrap();
    let mut Reply = Vec::new();
    let _Closed = Guest.read_to_end(&mut Reply).await;
    assert!(!Reply.windows(6).any(|Bytes| Bytes == b"device"));
    assert_eq!(Good.List().await.unwrap().len(), 1);
    Server.abort();
}

#[tokio::test]
async fn OneDispatchSurvivesConcurrencyAndManagerRestart() {
    let Tmp = tempfile::tempdir().unwrap();
    let Dir = Tmp.path();
    Issue(Dir);
    let Driver = Arc::new(Counter(AtomicUsize::new(0)));
    let (Address, Server) = Launch(Dir, Some(Driver.clone())).await;
    let Client = Connect(Dir, Address);
    let Op = Intent("op");
    let (First, Second) = tokio::join!(Client.Dispatch(&Op), Client.Dispatch(&Op));
    let Outcomes = [First.unwrap().Outcome, Second.unwrap().Outcome];
    assert!(Outcomes.iter().any(|State| State == "Succeeded"));
    assert_eq!(Driver.0.load(Ordering::SeqCst), 1);
    Server.abort();
    let _Stopped = Server.await;
    let (Address, Restart) = Launch(Dir, Some(Driver.clone())).await;
    let After = Connect(Dir, Address);
    assert_eq!(After.Receipt("op").await.unwrap().Outcome, "Succeeded");
    assert_eq!(
        After.Dispatch(&Op).await.unwrap(),
        After.Receipt("op").await.unwrap()
    );
    let mut Changed = Op.clone();
    Changed.Operation.PrincipalId = "other".into();
    assert_eq!(
        After.Dispatch(&Changed).await.unwrap_err().Code,
        "Sandbox.OperationConflict"
    );
    let mut Reused = Intent("different");
    Reused.ApprovalId = Op.ApprovalId;
    assert_eq!(
        After.Dispatch(&Reused).await.unwrap_err().Code,
        "Sandbox.OperationConflict"
    );
    let mut Old = Intent("stale");
    Old.Operation.ExpectedGeneration = 2;
    assert_eq!(
        After.Dispatch(&Old).await.unwrap_err().Code,
        "Sandbox.StaleGeneration"
    );
    let mut Expired = Intent("expired");
    Expired.ApprovalExpiresAtUnixMs = Now() - 1;
    assert_eq!(
        After.Dispatch(&Expired).await.unwrap_err().Code,
        "Sandbox.ApprovalExpired"
    );
    assert_eq!(Driver.0.load(Ordering::SeqCst), 1);
    Restart.abort();
}

#[tokio::test]
async fn TimeoutKeepsAnUnknownReceiptAndBlocksCompetingOperations() {
    let Tmp = tempfile::tempdir().unwrap();
    let Dir = Tmp.path();
    Issue(Dir);
    let Driver = Arc::new(Counter(AtomicUsize::new(0)));
    let (Address, Server) = Launch(Dir, Some(Driver.clone())).await;
    let Client = Connect(Dir, Address);
    assert!(Client.Inspect("manager", "vm").await.unwrap().ReadyForProbe);
    let mut Op = Intent("lost");
    Op.ApprovalExpiresAtUnixMs = Now() + 1500;
    assert_eq!(Client.Dispatch(&Op).await.unwrap().Outcome, "Unknown");
    Server.abort();
    let _Stopped = Server.await;
    let (Address, Restart) = Launch(Dir, Some(Driver.clone())).await;
    let After = Connect(Dir, Address);
    assert_eq!(After.Dispatch(&Op).await.unwrap().Outcome, "Unknown");
    assert!(!After.Inspect("manager", "vm").await.unwrap().ReadyForProbe);
    assert_eq!(
        After.Dispatch(&Intent("next")).await.unwrap_err().Code,
        "Sandbox.Busy"
    );
    assert_eq!(Driver.0.load(Ordering::SeqCst), 1);
    Restart.abort();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn RelayCarriesTheApprovedStartAndANewerAttachmentReplacesTheOlder() {
    use ArmillaryProtocol::SandboxRelayPort;
    use ArmillarySandboxManager::RelayClient;
    use ArmillaryServerPorts::Sandboxes::DevicePorts;
    use std::os::unix::fs::PermissionsExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixStream,
    };
    let Directory = tempfile::tempdir().unwrap();
    let Dir = Directory.path().canonicalize().unwrap();
    Issue(&Dir);
    let Root = Dir.join("ports");
    std::fs::create_dir(&Root).unwrap();
    std::fs::set_permissions(&Root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let Manager = Manager::Open(
        "manager".into(),
        vec![Target()],
        &Dir.join("journal"),
        Some(Arc::new(Counter(AtomicUsize::new(0)))),
    )
    .await
    .unwrap()
    .WithRelay(Root.clone())
    .unwrap();
    let Server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Address = Server.local_addr().unwrap();
    let ServerKeys = Keys(&Dir, "manager", "control");
    tokio::spawn(async move { Serve(Server, ServerKeys, Arc::new(Manager)).await.unwrap() });
    let Relay = RelayClient::New(
        Address,
        "localhost".into(),
        "manager".into(),
        Keys(&Dir, "control", "manager"),
    )
    .unwrap();
    let Expired = SandboxIntent {
        ApprovalExpiresAtUnixMs: Now() - 1,
        ..Intent("expired")
    };
    assert_eq!(
        Relay
            .Attach(&Expired, SandboxRelayPort::Requests)
            .await
            .unwrap_err()
            .Code,
        "Sandbox.ApprovalExpired"
    );
    let Start = Intent("start");
    let mut Host = Relay
        .Attach(&Start, SandboxRelayPort::Requests)
        .await
        .unwrap();
    let Receipt = Connect(&Dir, Address).Dispatch(&Start).await.unwrap();
    assert_eq!(Receipt.Outcome, "Succeeded");
    let Socket = DevicePorts::Directory(&Root, &Target(), &Start)
        .unwrap()
        .join("requests");
    let mut Guest = UnixStream::connect(&Socket).await.unwrap();
    Guest.write_all(b"hello").await.unwrap();
    let mut Bytes = [0; 5];
    Host.read_exact(&mut Bytes).await.unwrap();
    assert_eq!(&Bytes, b"hello");
    Host.write_all(b"world").await.unwrap();
    Host.flush().await.unwrap();
    Guest.read_exact(&mut Bytes).await.unwrap();
    assert_eq!(&Bytes, b"world");
    // After dispatch the start is still in effect: a Host may attach again.
    let mut Again = Relay
        .Attach(&Start, SandboxRelayPort::Requests)
        .await
        .unwrap();
    assert_eq!(Guest.read(&mut Bytes).await.unwrap(), 0);
    let mut Reopened = UnixStream::connect(&Socket).await.unwrap();
    Reopened.write_all(b"again").await.unwrap();
    Again.read_exact(&mut Bytes).await.unwrap();
    assert_eq!(&Bytes, b"again");
}
