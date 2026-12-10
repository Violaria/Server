use armillaryCore::digest;
use armillaryProtocol::{
    PtyCancel, PtyIdentity, PtyInput, PtyOperation, PtyRead, PtyReply, PtyResize, PtySize,
    PtyState, PtyView, ToolCall,
};
use armillaryTools::{
    Executable, ExecutionConfig, Workspace,
    pty::{PtyClient, PtyLaunchConfig},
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
    child: Child,
    root: tempfile::TempDir,
    directory: PathBuf,
    identity: PtyIdentity,
}

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn executable(path: &str) -> Executable {
    Executable {
        path: path.into(),
        sha256: digest(&std::fs::read(path).unwrap()),
    }
}

fn config(root: &Path, script: &str, seconds: u64, output: u64) -> PtyLaunchConfig {
    configIn(Workspace::open(root).unwrap(), script, seconds, output)
}

fn configIn(workspace: Workspace, script: &str, seconds: u64, output: u64) -> PtyLaunchConfig {
    PtyLaunchConfig::prepare(
        workspace,
        "work".into(),
        "session".into(),
        "job".into(),
        ExecutionConfig {
            driver: "bubblewrap".into(),
            launcher: executable("/usr/bin/bwrap"),
            programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
            description: "Execute the approved terminal command".into(),
            timeoutSeconds: seconds,
            outputLimitBytes: output,
        },
        ToolCall {
            id: "launch".into(),
            name: "Exec".into(),
            arguments: json!({"program":"bash","arguments":["-c",script]}),
        },
        PtySize {
            rows: 24,
            columns: 80,
        },
    )
    .unwrap()
}

fn spawn(directory: &Path, config: &PtyLaunchConfig) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
        .arg("--directory")
        .arg(directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(config).unwrap())
        .unwrap();
    child
}

impl Holder {
    async fn start(script: &str, seconds: u64, output: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("work");
        std::fs::create_dir(&workspace).unwrap();
        let config = config(&workspace, script, seconds, output);
        Self::startWith(root, config).await
    }

    async fn startWith(root: tempfile::TempDir, config: PtyLaunchConfig) -> Self {
        let directory = root.path().join("holder");
        let mut child = spawn(&directory, &config);
        let identity = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "holder exited during startup"
                );
                if let Ok(bytes) = std::fs::read(directory.join("identity.json"))
                    && let Ok(identity) = serde_json::from_slice::<PtyIdentity>(&bytes)
                    && PtyClient::new(&directory, identity.clone())
                        .request(read("0", 0))
                        .await
                        .is_ok()
                {
                    break identity;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        Self {
            child,
            root,
            directory,
            identity,
        }
    }

    fn client(&self) -> PtyClient {
        PtyClient::new(&self.directory, self.identity.clone())
    }

    async fn until(&self, predicate: impl Fn(&PtyView) -> bool) -> PtyView {
        tokio::time::timeout(Duration::from_secs(6), async {
            let mut after = "0".to_owned();
            loop {
                let latest = self.client().request(read(&after, 1000)).await.unwrap();
                after = latest.nextCursor;
                let view = self.client().request(read("0", 0)).await.unwrap();
                if predicate(&view) {
                    return view;
                }
                assert_eq!(
                    view.state,
                    PtyState::Running,
                    "terminal ended unexpectedly: {view:?}"
                );
            }
        })
        .await
        .unwrap()
    }
}

fn read(after: &str, waitMilliseconds: u64) -> PtyOperation {
    PtyOperation::Read(PtyRead {
        kind: "read".into(),
        after: after.into(),
        waitMilliseconds,
    })
}

fn input(sequence: &str, bytes: &[u8]) -> PtyOperation {
    PtyOperation::Input(PtyInput {
        kind: "input".into(),
        sequence: sequence.into(),
        data: STANDARD.encode(bytes),
    })
}

fn text(view: &PtyView) -> String {
    String::from_utf8(STANDARD.decode(&view.data).unwrap()).unwrap()
}

#[tokio::test]
async fn terminalReconnectResizeAndLatestInputReceiptPreserveOneProcess() {
    let holder = Holder::start("stty -echo; printf '%s' $$ > pid; printf READY; read -r line; stty size; printf '%s' \"$line\" >> received; printf 'VALUE:%s' \"$line\"", 10, 4096).await;
    holder.until(|view| text(view).contains("READY")).await;
    let original = std::fs::read(holder.root.path().join("work").join("pid")).unwrap();
    let client = holder.client();
    client
        .request(PtyOperation::Resize(PtyResize {
            kind: "resize".into(),
            sequence: "1".into(),
            size: PtySize {
                rows: 41,
                columns: 97,
            },
        }))
        .await
        .unwrap();
    drop(client);
    let request = input("2", "星月\n".as_bytes());
    let receipt = holder.client().request(request.clone()).await.unwrap();
    let complete = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(complete.exitCode, Some(0), "{complete:?}");
    assert!(text(&complete).contains("41 97"), "{}", text(&complete));
    assert!(text(&complete).contains("VALUE:星月"));
    assert_eq!(holder.client().request(request).await.unwrap(), receipt);
    assert_eq!(
        holder
            .client()
            .request(input("2", b"changed\n"))
            .await
            .unwrap_err()
            .code,
        "pty.sequence"
    );
    assert_eq!(
        holder
            .client()
            .request(input("1", b"old\n"))
            .await
            .unwrap_err()
            .code,
        "pty.sequence"
    );
    assert_eq!(
        std::fs::read(holder.root.path().join("work").join("pid")).unwrap(),
        original
    );
    assert_eq!(
        std::fs::read_to_string(holder.root.path().join("work").join("received")).unwrap(),
        "星月"
    );
    for (path, mode) in [
        (holder.directory.clone(), 0o700),
        (holder.directory.join("identity.json"), 0o600),
        (holder.directory.join("holder.sock"), 0o600),
    ] {
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            mode
        );
    }
}

#[tokio::test]
async fn outputKeepsRawBytesAndReportsEvictionWithoutAnObserver() {
    let holder = Holder::start("printf '%4096s' x; printf '\\377END'; exit 7", 5, 32).await;
    let view = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(view.state, PtyState::Exited);
    assert_eq!(view.exitCode, Some(7));
    let bytes = STANDARD.decode(&view.data).unwrap();
    assert_eq!(bytes.len(), 32);
    assert!(bytes.ends_with(b"\xffEND"));
    assert!(view.gap);
    assert_eq!(view.firstCursor, "4068");
    assert_eq!(view.nextCursor, "4100");
    assert_eq!(
        holder
            .client()
            .request(read("4101", 0))
            .await
            .unwrap_err()
            .code,
        "pty.cursor"
    );
}

#[tokio::test]
async fn invalidRequestsHaveNoTerminalEffects() {
    let holder = Holder::start(
        "stty -echo; printf READY; read -r line; printf '%s' \"$line\" > received",
        10,
        4096,
    )
    .await;
    holder.until(|view| text(view).contains("READY")).await;
    let mut identity = holder.identity.clone();
    identity.instanceId = "stale".into();
    assert_eq!(
        PtyClient::new(&holder.directory, identity)
            .request(input("1", b"wrong\n"))
            .await
            .unwrap_err()
            .code,
        "pty.identity"
    );
    assert_eq!(
        holder
            .client()
            .request(input("2", b"skipped\n"))
            .await
            .unwrap_err()
            .code,
        "pty.sequence"
    );
    let bytes = serde_json::to_vec(&json!({"identity":holder.identity,"operation":{"kind":"input","sequence":"1","data":"eAo=","extra":true}})).unwrap();
    let mut stream = tokio::net::UnixStream::connect(holder.directory.join("holder.sock"))
        .await
        .unwrap();
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    let size = stream.read_u32().await.unwrap();
    let mut reply = vec![0; size as usize];
    stream.read_exact(&mut reply).await.unwrap();
    let reply: PtyReply = serde_json::from_slice(&reply).unwrap();
    assert!(matches!(reply, PtyReply::Error(error) if error.code == "pty.request"));
    holder
        .client()
        .request(input("1", b"correct\n"))
        .await
        .unwrap();
    holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(
        std::fs::read_to_string(holder.root.path().join("work").join("received")).unwrap(),
        "correct"
    );
}

#[tokio::test]
async fn deadlineTerminatesUnattendedSandboxDescendants() {
    let holder = Holder::start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        1,
        4096,
    )
    .await;
    let view = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(view.state, PtyState::TimedOut);
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(!holder.root.path().join("work").join("escaped").exists());
}

#[tokio::test]
async fn cancellationTerminatesDescendantsAndRetainsAReceipt() {
    let holder = Holder::start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        10,
        4096,
    )
    .await;
    holder.until(|view| text(view).contains("READY")).await;
    let request = PtyOperation::Cancel(PtyCancel {
        kind: "cancel".into(),
        sequence: "1".into(),
    });
    let receipt = holder.client().request(request.clone()).await.unwrap();
    assert!(receipt.cancelRequested);
    let view = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(view.state, PtyState::Cancelled);
    assert_eq!(holder.client().request(request).await.unwrap(), receipt);
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(!holder.root.path().join("work").join("escaped").exists());
}

#[tokio::test]
async fn holderDeathDoesNotLeaveSandboxChildren() {
    let mut holder = Holder::start(
        "(sleep 2; printf leaked > escaped) & printf READY; sleep 10",
        10,
        4096,
    )
    .await;
    holder.until(|view| text(view).contains("READY")).await;
    holder.child.kill().unwrap();
    holder.child.wait().unwrap();
    assert!(holder.client().request(input("1", b"x\n")).await.is_err());
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(!holder.root.path().join("work").join("escaped").exists());
}

#[test]
fn changedPreparationAndExistingEndpointsFailBeforeDispatch() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let mut config = config(&workspace, "touch effect", 2, 4096);
    config.call.arguments["arguments"] = json!(["-c", "touch changed"]);
    let child = spawn(&root.path().join("holder"), &config);
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("pty.previewChanged")
    );
    assert!(!workspace.join("effect").exists());
    assert!(!workspace.join("changed").exists());
    let sentinel = root.path().join("sentinel");
    std::fs::write(&sentinel, "keep").unwrap();
    let output = spawn(root.path(), &config).wait_with_output().unwrap();
    assert!(!output.status.success());
    assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "keep");
}

#[tokio::test]
async fn oversizedAndTruncatedFramesAreRejectedBeforeInput() {
    let holder = Holder::start(
        "stty -echo; printf READY; read -r line; printf '%s' \"$line\" > received",
        10,
        4096,
    )
    .await;
    holder.until(|view| text(view).contains("READY")).await;
    for (size, body, code) in [
        (
            armillaryProtocol::LIMIT_PTY_FRAME_BYTES as u32 + 1,
            &b""[..],
            "pty.frame",
        ),
        (10, &b"{"[..], "pty.transport"),
    ] {
        let mut stream = tokio::net::UnixStream::connect(holder.directory.join("holder.sock"))
            .await
            .unwrap();
        stream.write_u32(size).await.unwrap();
        stream.write_all(body).await.unwrap();
        stream.shutdown().await.unwrap();
        let size = stream.read_u32().await.unwrap();
        assert!(size < 256);
        let mut response = vec![0; size as usize];
        stream.read_exact(&mut response).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response).unwrap()["code"],
            code
        );
    }
    holder
        .client()
        .request(input("1", b"accepted\n"))
        .await
        .unwrap();
    holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(
        std::fs::read_to_string(holder.root.path().join("work/received")).unwrap(),
        "accepted"
    );
}

#[tokio::test]
async fn partialInputTimeoutIsUnknownAndCannotBeReplayed() {
    let holder = Holder::start("stty raw -echo; printf READY; sleep 20", 20, 4096).await;
    holder.until(|view| text(view).contains("READY")).await;
    let mut uncertain = None;
    for sequence in 1..=32 {
        let request = input(&sequence.to_string(), &[b'x'; 4096]);
        match holder.client().request(request.clone()).await {
            Ok(_) => {}
            // The transport timeout can precede the stored uncertain receipt.
            Err(error) if error.code == "pty.timeout" || error.code == "pty.inputUnknown" => {
                uncertain = Some(request);
                break;
            }
            Err(error) => panic!("unexpected input failure: {error:?}"),
        }
    }
    let request =
        uncertain.expect("unread raw terminal input must eventually fill the kernel buffer");
    let view = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(view.state, PtyState::Failed);
    assert_eq!(view.faultCode.as_deref(), Some("pty.inputUnknown"));
    assert_eq!(
        holder.client().request(request).await.unwrap_err().code,
        "pty.inputUnknown"
    );
    let sequence = (view.appliedSequence.parse::<u64>().unwrap() + 1).to_string();
    assert_eq!(
        holder
            .client()
            .request(input(&sequence, b"again"))
            .await
            .unwrap_err()
            .code,
        "pty.ended"
    );
}

#[tokio::test]
async fn closingTerminalDescriptorsDoesNotHideTheDeadline() {
    let holder = Holder::start("printf READY; exec 0<&- 1>&- 2>&-; sleep 10", 1, 4096).await;
    let view = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(view.state, PtyState::TimedOut);
}

#[test]
fn holderEndpointCannotBePlacedInsideTheCommandWorkspace() {
    let root = tempfile::tempdir().unwrap();
    let config = config(root.path(), "touch effect", 2, 4096);
    let output = spawn(&root.path().join("holder"), &config)
        .wait_with_output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("pty.endpoint")
    );
    assert!(!root.path().join("holder").exists());
    assert!(!root.path().join("effect").exists());
}

#[tokio::test]
async fn ownerStopPreservesTheLastInputReceipt() {
    let holder = Holder::start("read -r value; printf '%s' \"$value\"; sleep 20", 10, 4096).await;
    let request = input("1", b"once\n");
    let receipt = holder.client().request(request.clone()).await.unwrap();
    let stop = PtyOperation::Stop(armillaryProtocol::PtyStop {
        kind: "stop".into(),
    });
    holder.client().request(stop.clone()).await.unwrap();
    holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(holder.client().request(request).await.unwrap(), receipt);
    assert_eq!(
        holder.client().request(stop).await.unwrap().appliedSequence,
        "1"
    );
}

#[tokio::test]
async fn expiredLaunchTicketDoesNotDispatchACommand() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let mut config = config(&workspace, "touch effect", 5, 4096);
    config.ticket().unwrap();
    config.ticket.as_mut().unwrap().expiresAt = 1;
    let identity = config.ticket.as_ref().unwrap().identity.clone();
    let directory = root.path().join("holder");
    let mut child = spawn(&directory, &config);
    let client = PtyClient::new(&directory, identity);
    let view = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(view) = client.request(read("0", 0)).await
                && view.state != PtyState::Running
            {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(view.faultCode.as_deref(), Some("pty.expired"));
    assert!(!workspace.join("effect").exists());
    child.kill().unwrap();
    child.wait().unwrap();
}

#[test]
fn launchTicketRejectsUnknownFieldsBeforeTypedDecode() {
    let root = tempfile::tempdir().unwrap();
    let mut config = config(root.path(), "true", 5, 4096);
    config.ticket().unwrap();
    let mut value = json!(config);
    value["ticket"]["identity"]["extra"] = json!(true);
    assert!(PtyLaunchConfig::decode(&serde_json::to_vec(&value).unwrap()).is_err());
}

#[tokio::test]
async fn holderEndpointWorksBeyondTheSocketAddressLimitAndRefusesAReplacedDirectory() {
    let base = tempfile::tempdir().unwrap();
    let deep = base.path().join("d".repeat(120));
    std::fs::create_dir(&deep).unwrap();
    let directory = deep.join("holder");
    assert!(directory.join("holder.sock").as_os_str().len() > 108);
    let workspace = base.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let config = config(
        &workspace,
        "read -r line; printf 'got:%s\\n' \"$line\"",
        10,
        4096,
    );
    let mut child = spawn(&directory, &config);
    let (identity, view) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(bytes) = std::fs::read(directory.join("identity.json"))
                && let Ok(identity) = serde_json::from_slice::<PtyIdentity>(&bytes)
                && let Ok(view) = PtyClient::new(&directory, identity.clone())
                    .request(read("0", 0))
                    .await
            {
                break (identity, view);
            }
            assert!(child.try_wait().unwrap().is_none(), "holder exited");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(view.state, PtyState::Running);
    let client = PtyClient::new(&directory, identity.clone());
    client.request(input("1", b"long\n")).await.unwrap();
    // The same path now names another private directory: never reach the holder through it.
    let moved = deep.join("moved");
    std::fs::rename(&directory, &moved).unwrap();
    std::fs::DirBuilder::new().create(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        client.request(read("0", 0)).await.unwrap_err().code,
        "pty.transport"
    );
    std::fs::remove_dir(&directory).unwrap();
    std::os::unix::fs::symlink(&moved, &directory).unwrap();
    assert_eq!(
        client.request(read("0", 0)).await.unwrap_err().code,
        "pty.endpoint"
    );
    let moved = PtyClient::new(&moved, identity);
    let finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = moved.request(read("0", 0)).await.unwrap();
            if view.state != PtyState::Running {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(text(&finished).contains("got:long"));
    let _ = child.kill();
    let _ = child.wait();
}

struct Supervisor(Child);

impl Drop for Supervisor {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn supervise(root: &Path) -> Supervisor {
    // The guard reaps the supervisor on every path, including a failed wait.
    let supervisor = Supervisor(
        Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
            .arg("supervise")
            .arg("--root")
            .arg(root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let socket = root.join("supervisor.sock");
    for _ in 0..250 {
        if std::os::unix::net::UnixStream::connect(&socket).is_ok() {
            return supervisor;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("supervisor did not listen");
}

async fn spawnReply(root: &Path, request: &serde_json::Value) -> serde_json::Value {
    let mut stream = tokio::net::UnixStream::connect(root.join("supervisor.sock"))
        .await
        .unwrap();
    let bytes = serde_json::to_vec(request).unwrap();
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    let size = stream.read_u32().await.unwrap() as usize;
    let mut reply = vec![0; size];
    stream.read_exact(&mut reply).await.unwrap();
    serde_json::from_slice(&reply).unwrap()
}

#[tokio::test]
async fn supervisorStartsOnlyItsOwnHolderForTheNamedJob() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("terminals");
    let workspace = base.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let _supervisor = supervise(&root);
    assert_eq!(
        std::fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(root.join("supervisor.sock"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let own = digest(&std::fs::read(env!("CARGO_BIN_EXE_armillaryPty")).unwrap());
    let config = config(&workspace, "printf 'supervised\\n'; read -r line", 10, 4096);
    let launch = serde_json::to_value(&config).unwrap();
    let request = |sha: &str, name: &str| json!({"version":"1","holderSha256":sha,"name":name,"launch":launch.clone()});
    let refusals = [
        (request(&"0".repeat(64), "job"), "pty.holderChanged"),
        (request(&own, "other"), "pty.identity"),
        (request(&own, "../job"), "pty.request"),
        (
            json!({"version":"1","holderSha256":own,"name":"job","launch":{"jobId":"job"}}),
            "pty.config",
        ),
    ];
    for (body, code) in refusals {
        assert_eq!(
            spawnReply(&root, &body).await,
            json!({"kind":"error","code":code}),
            "{body}"
        );
        assert!(!root.join("job").exists());
        assert!(!root.join("other").exists());
    }
    assert_eq!(
        spawnReply(&root, &request(&own, "job")).await,
        json!({"kind":"ready"})
    );
    let identity: PtyIdentity =
        serde_json::from_slice(&std::fs::read(root.join("job/identity.json")).unwrap()).unwrap();
    let client = PtyClient::new(&root.join("job"), identity);
    let view = client.request(read("0", 0)).await.unwrap();
    assert_eq!(view.state, PtyState::Running);
    // A second launch of the same Job never replaces the live holder.
    assert_eq!(
        spawnReply(&root, &request(&own, "job")).await,
        json!({"kind":"error","code":"pty.spawn"})
    );
    client.request(input("1", b"done\n")).await.unwrap();
    let finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = client.request(read("0", 0)).await.unwrap();
            if view.state != PtyState::Running {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished.exitCode, Some(0));
    assert!(text(&finished).contains("supervised"));
}

#[test]
fn supervisorReplacesAStaleSocketButNotALiveSupervisor() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("terminals");
    let first = supervise(&root);
    let second = Command::new(env!("CARGO_BIN_EXE_armillaryPty"))
        .arg("supervise")
        .arg("--root")
        .arg(&root)
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(!second.status.success());
    assert!(
        String::from_utf8(second.stderr)
            .unwrap()
            .contains("pty.endpoint")
    );
    drop(first);
    assert!(root.join("supervisor.sock").exists());
    let _restarted = supervise(&root);
}

#[tokio::test]
async fn aWorktreeTerminalReopensTheSameDirectoryAndBindsTheBaseGitDirectory() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().canonicalize().unwrap().join("repo");
    std::fs::create_dir(&base).unwrap();
    let git = |directory: &Path, arguments: &[&str]| {
        let status = Command::new("/usr/bin/git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.org"])
            .args(arguments)
            .current_dir(directory)
            .status()
            .unwrap();
        assert!(status.success());
    };
    git(&base, &["init", "-q", "-b", "main"]);
    std::fs::write(base.join("a.txt"), "a").unwrap();
    git(&base, &["add", "a.txt"]);
    git(&base, &["commit", "-q", "-m", "init"]);
    let path = base.parent().unwrap().join("tree");
    git(
        &base,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "armillary/t",
            path.to_str().unwrap(),
        ],
    );
    let identity = Workspace::open(&path).unwrap().identity().unwrap();
    let workspace = Workspace::openWorktree(
        &path,
        identity,
        armillaryTools::GitDirectory::identify(&base).unwrap(),
    )
    .unwrap();
    let config = configIn(
        workspace,
        "git rev-parse --abbrev-ref HEAD; echo n > n.txt; git add n.txt && git -c user.name=m -c user.email=m@x commit -q -m n && echo COMMITTED",
        10,
        4096,
    );
    assert!(config.worktree.is_some());
    let holder = Holder::startWith(root, config).await;
    let complete = holder.until(|view| view.state != PtyState::Running).await;
    assert_eq!(complete.exitCode, Some(0), "{}", text(&complete));
    assert!(
        text(&complete).contains("armillary/t"),
        "{}",
        text(&complete)
    );
    assert!(text(&complete).contains("COMMITTED"), "{}", text(&complete));
}
