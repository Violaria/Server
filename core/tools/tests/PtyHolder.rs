use ArmillaryProtocol::{
    PtyCancel, PtyIdentity, PtyInput, PtyOperation, PtyRead, PtyReply, PtyResize, PtySize,
    PtyState, PtyView, ToolCall,
};
use ArmillaryServerPorts::Digest;
use ArmillaryTools::{
    Executable, ExecutionConfig,
    Pty::{PtyClient, PtyLaunchConfig},
    Workspace,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Holder {
    Child: Child,
    Root: tempfile::TempDir,
    Directory: PathBuf,
    Identity: PtyIdentity,
}

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.Child.kill();
        let _ = self.Child.wait();
    }
}

fn Executable(Path: &str) -> Executable {
    Executable {
        Path: Path.into(),
        Sha256: Digest(&std::fs::read(Path).unwrap()),
    }
}

fn Config(Root: &Path, Script: &str, Seconds: u64, Output: u64) -> PtyLaunchConfig {
    ConfigIn(Workspace::Open(Root).unwrap(), Script, Seconds, Output)
}

fn ConfigIn(Workspace: Workspace, Script: &str, Seconds: u64, Output: u64) -> PtyLaunchConfig {
    PtyLaunchConfig::Prepare(
        Workspace,
        "work".into(),
        "Session".into(),
        "Job".into(),
        ExecutionConfig {
            Driver: "Bubblewrap".into(),
            Launcher: Executable("/usr/bin/bwrap"),
            Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
            Description: "Execute the approved terminal command".into(),
            TimeoutSeconds: Seconds,
            OutputLimitBytes: Output,
        },
        ToolCall {
            Id: "Launch".into(),
            Name: "Exec".into(),
            Arguments: json!({"Program":"bash","Arguments":["-c",Script]}),
        },
        PtySize {
            Rows: 24,
            Columns: 80,
        },
    )
    .unwrap()
}

fn Spawn(Directory: &Path, Config: &PtyLaunchConfig) -> Child {
    let mut Child = Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
        .arg("--directory")
        .arg(Directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    Child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(Config).unwrap())
        .unwrap();
    Child
}

impl Holder {
    async fn Start(Script: &str, Seconds: u64, Output: u64) -> Self {
        let Root = tempfile::tempdir().unwrap();
        let Workspace = Root.path().join("work");
        std::fs::create_dir(&Workspace).unwrap();
        let Config = Config(&Workspace, Script, Seconds, Output);
        Self::StartWith(Root, Config).await
    }

    async fn StartWith(Root: tempfile::TempDir, Config: PtyLaunchConfig) -> Self {
        let Directory = Root.path().join("holder");
        let mut Child = Spawn(&Directory, &Config);
        let Identity = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(
                    Child.try_wait().unwrap().is_none(),
                    "holder exited during startup"
                );
                if let Ok(Bytes) = std::fs::read(Directory.join("identity.json"))
                    && let Ok(Identity) = serde_json::from_slice::<PtyIdentity>(&Bytes)
                    && PtyClient::New(&Directory, Identity.clone())
                        .Request(Read("0", 0))
                        .await
                        .is_ok()
                {
                    break Identity;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        Self {
            Child,
            Root,
            Directory,
            Identity,
        }
    }

    fn Client(&self) -> PtyClient {
        PtyClient::New(&self.Directory, self.Identity.clone())
    }

    async fn Until(&self, Predicate: impl Fn(&PtyView) -> bool) -> PtyView {
        tokio::time::timeout(Duration::from_secs(6), async {
            let mut After = "0".to_owned();
            loop {
                let Latest = self.Client().Request(Read(&After, 1000)).await.unwrap();
                After = Latest.NextCursor;
                let View = self.Client().Request(Read("0", 0)).await.unwrap();
                if Predicate(&View) {
                    return View;
                }
                assert_eq!(
                    View.State,
                    PtyState::Running,
                    "terminal ended unexpectedly: {View:?}"
                );
            }
        })
        .await
        .unwrap()
    }
}

fn Read(After: &str, WaitMilliseconds: u64) -> PtyOperation {
    PtyOperation::Read(PtyRead {
        Kind: "Read".into(),
        After: After.into(),
        WaitMilliseconds,
    })
}

fn Input(Sequence: &str, Bytes: &[u8]) -> PtyOperation {
    PtyOperation::Input(PtyInput {
        Kind: "Input".into(),
        Sequence: Sequence.into(),
        Data: STANDARD.encode(Bytes),
    })
}

fn Text(View: &PtyView) -> String {
    String::from_utf8(STANDARD.decode(&View.Data).unwrap()).unwrap()
}

#[tokio::test]
async fn TerminalReconnectResizeAndLatestInputReceiptPreserveOneProcess() {
    let Holder = Holder::Start("stty -echo; printf '%s' $$ > pid; printf READY; read -r line; stty size; printf '%s' \"$line\" >> received; printf 'VALUE:%s' \"$line\"", 10, 4096).await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    let Original = std::fs::read(Holder.Root.path().join("work").join("pid")).unwrap();
    let Client = Holder.Client();
    Client
        .Request(PtyOperation::Resize(PtyResize {
            Kind: "Resize".into(),
            Sequence: "1".into(),
            Size: PtySize {
                Rows: 41,
                Columns: 97,
            },
        }))
        .await
        .unwrap();
    drop(Client);
    let Request = Input("2", "星月\n".as_bytes());
    let Receipt = Holder.Client().Request(Request.clone()).await.unwrap();
    let Complete = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(Complete.ExitCode, Some(0), "{Complete:?}");
    assert!(Text(&Complete).contains("41 97"), "{}", Text(&Complete));
    assert!(Text(&Complete).contains("VALUE:星月"));
    assert_eq!(Holder.Client().Request(Request).await.unwrap(), Receipt);
    assert_eq!(
        Holder
            .Client()
            .Request(Input("2", b"changed\n"))
            .await
            .unwrap_err()
            .Code,
        "Pty.Sequence"
    );
    assert_eq!(
        Holder
            .Client()
            .Request(Input("1", b"old\n"))
            .await
            .unwrap_err()
            .Code,
        "Pty.Sequence"
    );
    assert_eq!(
        std::fs::read(Holder.Root.path().join("work").join("pid")).unwrap(),
        Original
    );
    assert_eq!(
        std::fs::read_to_string(Holder.Root.path().join("work").join("received")).unwrap(),
        "星月"
    );
    for (Path, Mode) in [
        (Holder.Directory.clone(), 0o700),
        (Holder.Directory.join("identity.json"), 0o600),
        (Holder.Directory.join("holder.sock"), 0o600),
    ] {
        assert_eq!(
            std::fs::metadata(Path).unwrap().permissions().mode() & 0o777,
            Mode
        );
    }
}

#[tokio::test]
async fn OutputKeepsRawBytesAndReportsEvictionWithoutAnObserver() {
    let Holder = Holder::Start("printf '%4096s' x; printf '\\377END'; exit 7", 5, 32).await;
    let View = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(View.State, PtyState::Exited);
    assert_eq!(View.ExitCode, Some(7));
    let Bytes = STANDARD.decode(&View.Data).unwrap();
    assert_eq!(Bytes.len(), 32);
    assert!(Bytes.ends_with(b"\xffEND"));
    assert!(View.Gap);
    assert_eq!(View.FirstCursor, "4068");
    assert_eq!(View.NextCursor, "4100");
    assert_eq!(
        Holder
            .Client()
            .Request(Read("4101", 0))
            .await
            .unwrap_err()
            .Code,
        "Pty.Cursor"
    );
}

#[tokio::test]
async fn InvalidRequestsHaveNoTerminalEffects() {
    let Holder = Holder::Start(
        "stty -echo; printf READY; read -r line; printf '%s' \"$line\" > received",
        10,
        4096,
    )
    .await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    let mut Identity = Holder.Identity.clone();
    Identity.InstanceId = "stale".into();
    assert_eq!(
        PtyClient::New(&Holder.Directory, Identity)
            .Request(Input("1", b"wrong\n"))
            .await
            .unwrap_err()
            .Code,
        "Pty.Identity"
    );
    assert_eq!(
        Holder
            .Client()
            .Request(Input("2", b"skipped\n"))
            .await
            .unwrap_err()
            .Code,
        "Pty.Sequence"
    );
    let Bytes = serde_json::to_vec(&json!({"Identity":Holder.Identity,"Operation":{"Kind":"Input","Sequence":"1","Data":"eAo=","extra":true}})).unwrap();
    let mut Stream = tokio::net::UnixStream::connect(Holder.Directory.join("holder.sock"))
        .await
        .unwrap();
    Stream.write_u32(Bytes.len() as u32).await.unwrap();
    Stream.write_all(&Bytes).await.unwrap();
    let Size = Stream.read_u32().await.unwrap();
    let mut Reply = vec![0; Size as usize];
    Stream.read_exact(&mut Reply).await.unwrap();
    let Reply: PtyReply = serde_json::from_slice(&Reply).unwrap();
    assert!(matches!(Reply, PtyReply::Error(Error) if Error.Code == "Pty.Request"));
    Holder
        .Client()
        .Request(Input("1", b"correct\n"))
        .await
        .unwrap();
    Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(
        std::fs::read_to_string(Holder.Root.path().join("work").join("received")).unwrap(),
        "correct"
    );
}

#[tokio::test]
async fn DeadlineTerminatesUnattendedSandboxDescendants() {
    let Holder = Holder::Start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        1,
        4096,
    )
    .await;
    let View = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(View.State, PtyState::TimedOut);
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(!Holder.Root.path().join("work").join("escaped").exists());
}

#[tokio::test]
async fn CancellationTerminatesDescendantsAndRetainsAReceipt() {
    let Holder = Holder::Start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        10,
        4096,
    )
    .await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    let Request = PtyOperation::Cancel(PtyCancel {
        Kind: "Cancel".into(),
        Sequence: "1".into(),
    });
    let Receipt = Holder.Client().Request(Request.clone()).await.unwrap();
    assert!(Receipt.CancelRequested);
    let View = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(View.State, PtyState::Cancelled);
    assert_eq!(Holder.Client().Request(Request).await.unwrap(), Receipt);
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(!Holder.Root.path().join("work").join("escaped").exists());
}

#[tokio::test]
async fn HolderDeathDoesNotLeaveSandboxChildren() {
    let mut Holder = Holder::Start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        10,
        4096,
    )
    .await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    Holder.Child.kill().unwrap();
    Holder.Child.wait().unwrap();
    assert!(Holder.Client().Request(Input("1", b"x\n")).await.is_err());
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(!Holder.Root.path().join("work").join("escaped").exists());
}

#[test]
fn ChangedPreparationAndExistingEndpointsFailBeforeDispatch() {
    let Root = tempfile::tempdir().unwrap();
    let Workspace = Root.path().join("work");
    std::fs::create_dir(&Workspace).unwrap();
    let mut Config = Config(&Workspace, "touch effect", 2, 4096);
    Config.Call.Arguments["Arguments"] = json!(["-c", "touch changed"]);
    let Child = Spawn(&Root.path().join("holder"), &Config);
    let Output = Child.wait_with_output().unwrap();
    assert!(!Output.status.success());
    assert!(
        String::from_utf8(Output.stderr)
            .unwrap()
            .contains("Pty.PreviewChanged")
    );
    assert!(!Workspace.join("effect").exists());
    assert!(!Workspace.join("changed").exists());
    let Sentinel = Root.path().join("sentinel");
    std::fs::write(&Sentinel, "keep").unwrap();
    let Output = Spawn(Root.path(), &Config).wait_with_output().unwrap();
    assert!(!Output.status.success());
    assert_eq!(std::fs::read_to_string(Sentinel).unwrap(), "keep");
}

#[tokio::test]
async fn OversizedAndTruncatedFramesAreRejectedBeforeInput() {
    let Holder = Holder::Start(
        "stty -echo; printf READY; read -r line; printf '%s' \"$line\" > received",
        10,
        4096,
    )
    .await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    for (Size, Body, Code) in [
        (
            ArmillaryProtocol::LimitPtyFrameBytes as u32 + 1,
            &b""[..],
            "Pty.Frame",
        ),
        (10, &b"{"[..], "Pty.Transport"),
    ] {
        let mut Stream = tokio::net::UnixStream::connect(Holder.Directory.join("holder.sock"))
            .await
            .unwrap();
        Stream.write_u32(Size).await.unwrap();
        Stream.write_all(Body).await.unwrap();
        Stream.shutdown().await.unwrap();
        let Size = Stream.read_u32().await.unwrap();
        assert!(Size < 256);
        let mut Response = vec![0; Size as usize];
        Stream.read_exact(&mut Response).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&Response).unwrap()["Code"],
            Code
        );
    }
    Holder
        .Client()
        .Request(Input("1", b"accepted\n"))
        .await
        .unwrap();
    Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(
        std::fs::read_to_string(Holder.Root.path().join("work/received")).unwrap(),
        "accepted"
    );
}

#[tokio::test]
async fn PartialInputTimeoutIsUnknownAndCannotBeReplayed() {
    let Holder = Holder::Start("stty raw -echo; printf READY; sleep 20", 20, 4096).await;
    Holder.Until(|View| Text(View).contains("READY")).await;
    let mut Uncertain = None;
    for Sequence in 1..=32 {
        let Request = Input(&Sequence.to_string(), &[b'x'; 4096]);
        match Holder.Client().Request(Request.clone()).await {
            Ok(_) => {}
            // The transport timeout can precede the stored uncertain receipt.
            Err(Error) if Error.Code == "Pty.Timeout" || Error.Code == "Pty.InputUnknown" => {
                Uncertain = Some(Request);
                break;
            }
            Err(Error) => panic!("unexpected input failure: {Error:?}"),
        }
    }
    let Request =
        Uncertain.expect("unread raw terminal input must eventually fill the kernel buffer");
    let View = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(View.State, PtyState::Failed);
    assert_eq!(View.FaultCode.as_deref(), Some("Pty.InputUnknown"));
    assert_eq!(
        Holder.Client().Request(Request).await.unwrap_err().Code,
        "Pty.InputUnknown"
    );
    let Sequence = (View.AppliedSequence.parse::<u64>().unwrap() + 1).to_string();
    assert_eq!(
        Holder
            .Client()
            .Request(Input(&Sequence, b"again"))
            .await
            .unwrap_err()
            .Code,
        "Pty.Ended"
    );
}

#[tokio::test]
async fn ClosingTerminalDescriptorsDoesNotHideTheDeadline() {
    let Holder = Holder::Start("printf READY; exec 0<&- 1>&- 2>&-; sleep 10", 1, 4096).await;
    let View = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(View.State, PtyState::TimedOut);
}

#[test]
fn HolderEndpointCannotBePlacedInsideTheCommandWorkspace() {
    let Root = tempfile::tempdir().unwrap();
    let Config = Config(Root.path(), "touch effect", 2, 4096);
    let Output = Spawn(&Root.path().join("holder"), &Config)
        .wait_with_output()
        .unwrap();
    assert!(!Output.status.success());
    assert!(
        String::from_utf8(Output.stderr)
            .unwrap()
            .contains("Pty.Endpoint")
    );
    assert!(!Root.path().join("holder").exists());
    assert!(!Root.path().join("effect").exists());
}

#[tokio::test]
async fn OwnerStopPreservesTheLastInputReceipt() {
    let Holder = Holder::Start("read -r value; printf '%s' \"$value\"; sleep 20", 10, 4096).await;
    let Request = Input("1", b"once\n");
    let Receipt = Holder.Client().Request(Request.clone()).await.unwrap();
    let Stop = PtyOperation::Stop(ArmillaryProtocol::PtyStop {
        Kind: "Stop".into(),
    });
    Holder.Client().Request(Stop.clone()).await.unwrap();
    Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(Holder.Client().Request(Request).await.unwrap(), Receipt);
    assert_eq!(
        Holder.Client().Request(Stop).await.unwrap().AppliedSequence,
        "1"
    );
}

#[tokio::test]
async fn ExpiredLaunchTicketDoesNotDispatchACommand() {
    let Root = tempfile::tempdir().unwrap();
    let Workspace = Root.path().join("work");
    std::fs::create_dir(&Workspace).unwrap();
    let mut Config = Config(&Workspace, "touch effect", 5, 4096);
    Config.Ticket().unwrap();
    Config.Ticket.as_mut().unwrap().ExpiresAt = 1;
    let Identity = Config.Ticket.as_ref().unwrap().Identity.clone();
    let Directory = Root.path().join("holder");
    let mut Child = Spawn(&Directory, &Config);
    let Client = PtyClient::New(&Directory, Identity);
    let View = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(View) = Client.Request(Read("0", 0)).await
                && View.State != PtyState::Running
            {
                break View;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(View.FaultCode.as_deref(), Some("Pty.Expired"));
    assert!(!Workspace.join("effect").exists());
    Child.kill().unwrap();
    Child.wait().unwrap();
}

#[test]
fn LaunchTicketRejectsUnknownFieldsBeforeTypedDecode() {
    let Root = tempfile::tempdir().unwrap();
    let mut Config = Config(Root.path(), "true", 5, 4096);
    Config.Ticket().unwrap();
    let mut Value = json!(Config);
    Value["Ticket"]["Identity"]["extra"] = json!(true);
    assert!(PtyLaunchConfig::Decode(&serde_json::to_vec(&Value).unwrap()).is_err());
}

#[tokio::test]
async fn HolderEndpointWorksBeyondTheSocketAddressLimitAndRefusesAReplacedDirectory() {
    let Base = tempfile::tempdir().unwrap();
    let Deep = Base.path().join("d".repeat(120));
    std::fs::create_dir(&Deep).unwrap();
    let Directory = Deep.join("holder");
    assert!(Directory.join("holder.sock").as_os_str().len() > 108);
    let Workspace = Base.path().join("work");
    std::fs::create_dir(&Workspace).unwrap();
    let Config = Config(
        &Workspace,
        "read -r line; printf 'got:%s\\n' \"$line\"",
        10,
        4096,
    );
    let mut Child = Spawn(&Directory, &Config);
    let (Identity, View) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Bytes) = std::fs::read(Directory.join("identity.json"))
                && let Ok(Identity) = serde_json::from_slice::<PtyIdentity>(&Bytes)
                && let Ok(View) = PtyClient::New(&Directory, Identity.clone())
                    .Request(Read("0", 0))
                    .await
            {
                break (Identity, View);
            }
            assert!(Child.try_wait().unwrap().is_none(), "holder exited");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(View.State, PtyState::Running);
    let Client = PtyClient::New(&Directory, Identity.clone());
    Client.Request(Input("1", b"long\n")).await.unwrap();
    // The same path now names another private directory: never reach the holder through it.
    let Moved = Deep.join("moved");
    std::fs::rename(&Directory, &Moved).unwrap();
    std::fs::DirBuilder::new().create(&Directory).unwrap();
    std::fs::set_permissions(&Directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        Client.Request(Read("0", 0)).await.unwrap_err().Code,
        "Pty.Transport"
    );
    std::fs::remove_dir(&Directory).unwrap();
    std::os::unix::fs::symlink(&Moved, &Directory).unwrap();
    assert_eq!(
        Client.Request(Read("0", 0)).await.unwrap_err().Code,
        "Pty.Endpoint"
    );
    let Moved = PtyClient::New(&Moved, Identity);
    let Finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let View = Moved.Request(Read("0", 0)).await.unwrap();
            if View.State != PtyState::Running {
                break View;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(Text(&Finished).contains("got:long"));
    let _ = Child.kill();
    let _ = Child.wait();
}

struct Supervisor(Child);

impl Drop for Supervisor {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn Supervise(Root: &Path) -> Supervisor {
    // The guard reaps the supervisor on every path, including a failed wait.
    let SupervisorValue = Supervisor(
        Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
            .arg("supervise")
            .arg("--root")
            .arg(Root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let Socket = Root.join("supervisor.sock");
    for _ in 0..250 {
        if std::os::unix::net::UnixStream::connect(&Socket).is_ok() {
            return SupervisorValue;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("supervisor did not listen");
}

async fn SpawnReply(Root: &Path, Request: &serde_json::Value) -> serde_json::Value {
    let mut Stream = tokio::net::UnixStream::connect(Root.join("supervisor.sock"))
        .await
        .unwrap();
    let Bytes = serde_json::to_vec(Request).unwrap();
    Stream.write_u32(Bytes.len() as u32).await.unwrap();
    Stream.write_all(&Bytes).await.unwrap();
    let Size = Stream.read_u32().await.unwrap() as usize;
    let mut Reply = vec![0; Size];
    Stream.read_exact(&mut Reply).await.unwrap();
    serde_json::from_slice(&Reply).unwrap()
}

#[tokio::test]
async fn SupervisorStartsOnlyItsOwnHolderForTheNamedJob() {
    let Base = tempfile::tempdir().unwrap();
    let Root = Base.path().join("terminals");
    let Workspace = Base.path().join("work");
    std::fs::create_dir(&Workspace).unwrap();
    let _Supervisor = Supervise(&Root);
    assert_eq!(
        std::fs::metadata(&Root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(Root.join("supervisor.sock"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let Own = Digest(&std::fs::read(env!("CARGO_BIN_EXE_armillaryPty")).unwrap());
    let Config = Config(&Workspace, "printf 'supervised\\n'; read -r line", 10, 4096);
    let Launch = serde_json::to_value(&Config).unwrap();
    let Request = |Sha: &str, Name: &str| json!({"Version":"1","HolderSha256":Sha,"Name":Name,"Launch":Launch.clone()});
    let Refusals = [
        (Request(&"0".repeat(64), "Job"), "Pty.HolderChanged"),
        (Request(&Own, "other"), "Pty.Identity"),
        (Request(&Own, "../job"), "Pty.Request"),
        (
            json!({"Version":"1","HolderSha256":Own,"Name":"Job","Launch":{"JobId":"Job"}}),
            "Pty.Config",
        ),
    ];
    for (Body, Code) in Refusals {
        assert_eq!(
            SpawnReply(&Root, &Body).await,
            json!({"Kind":"Error","Code":Code}),
            "{Body}"
        );
        assert!(!Root.join("Job").exists());
        assert!(!Root.join("other").exists());
    }
    assert_eq!(
        SpawnReply(&Root, &Request(&Own, "Job")).await,
        json!({"Kind":"Ready"})
    );
    let Identity: PtyIdentity =
        serde_json::from_slice(&std::fs::read(Root.join("Job/identity.json")).unwrap()).unwrap();
    let Client = PtyClient::New(&Root.join("Job"), Identity);
    let View = Client.Request(Read("0", 0)).await.unwrap();
    assert_eq!(View.State, PtyState::Running);
    // A second launch of the same Job never replaces the live holder.
    assert_eq!(
        SpawnReply(&Root, &Request(&Own, "Job")).await,
        json!({"Kind":"Error","Code":"Pty.Spawn"})
    );
    Client.Request(Input("1", b"done\n")).await.unwrap();
    let Finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let View = Client.Request(Read("0", 0)).await.unwrap();
            if View.State != PtyState::Running {
                break View;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Finished.ExitCode, Some(0));
    assert!(Text(&Finished).contains("supervised"));
}

#[test]
fn SupervisorReplacesAStaleSocketButNotALiveSupervisor() {
    let Base = tempfile::tempdir().unwrap();
    let Root = Base.path().join("terminals");
    let First = Supervise(&Root);
    let Second = Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
        .arg("supervise")
        .arg("--root")
        .arg(&Root)
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(!Second.status.success());
    assert!(
        String::from_utf8(Second.stderr)
            .unwrap()
            .contains("Pty.Endpoint")
    );
    drop(First);
    assert!(Root.join("supervisor.sock").exists());
    let _Restarted = Supervise(&Root);
}

#[tokio::test]
async fn AWorktreeTerminalReopensTheSameDirectoryAndBindsTheBaseGitDirectory() {
    let Root = tempfile::tempdir().unwrap();
    let Base = Root.path().canonicalize().unwrap().join("repo");
    std::fs::create_dir(&Base).unwrap();
    let Git = |Directory: &Path, Arguments: &[&str]| {
        let Status = Command::new("/usr/bin/git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.org"])
            .args(Arguments)
            .current_dir(Directory)
            .status()
            .unwrap();
        assert!(Status.success());
    };
    Git(&Base, &["init", "-q", "-b", "main"]);
    std::fs::write(Base.join("a.txt"), "a").unwrap();
    Git(&Base, &["add", "a.txt"]);
    Git(&Base, &["commit", "-q", "-m", "init"]);
    let Path = Base.parent().unwrap().join("tree");
    Git(
        &Base,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "armillary/t",
            Path.to_str().unwrap(),
        ],
    );
    let Identity = Workspace::Open(&Path).unwrap().Identity().unwrap();
    let Workspace = Workspace::OpenWorktree(
        &Path,
        Identity,
        ArmillaryTools::GitDirectory::Identify(&Base).unwrap(),
    )
    .unwrap();
    let Config = ConfigIn(
        Workspace,
        "git rev-parse --abbrev-ref HEAD; echo n > n.txt; git add n.txt && git -c user.name=m -c user.email=m@x commit -q -m n && echo COMMITTED",
        10,
        4096,
    );
    assert!(Config.Worktree.is_some());
    let Holder = Holder::StartWith(Root, Config).await;
    let Complete = Holder.Until(|View| View.State != PtyState::Running).await;
    assert_eq!(Complete.ExitCode, Some(0), "{}", Text(&Complete));
    assert!(
        Text(&Complete).contains("armillary/t"),
        "{}",
        Text(&Complete)
    );
    assert!(Text(&Complete).contains("COMMITTED"), "{}", Text(&Complete));
}
