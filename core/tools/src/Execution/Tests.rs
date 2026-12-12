use super::*;
use ArmillaryServerPorts::Control;
use std::sync::Arc;
fn Executable(Path: &str) -> Executable {
    Executable {
        Path: Path.into(),
        Sha256: Digest(&std::fs::read(Path).unwrap()),
    }
}
fn Config() -> ExecutionConfig {
    ExecutionConfig {
        Driver: "Bubblewrap".into(),
        Launcher: Executable("/usr/bin/bwrap"),
        Programs: BTreeMap::from([
            ("bash".into(), Executable("/usr/bin/bash")),
            ("python".into(), Executable("/usr/bin/python3")),
        ]),
        Description: "Execute approved commands in an isolated workspace".into(),
        TimeoutSeconds: 3,
        OutputLimitBytes: 4096,
    }
}
fn Context() -> SessionContext {
    SessionContext{WorktreeId: None,ModelTools: Default::default(), GatewaySelection: None,ModelControls: None,
SessionId:"s".into(),RunId:"r".into(),WorkspaceId:"work".into(),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
 "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Exec"],"RequireApproval":["Exec"]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":20}},
 "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
 "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
 })).unwrap()}
}
fn Call(Script: &str) -> ToolCall {
    ToolCall {
        Id: "cmd".into(),
        Name: "Exec".into(),
        Arguments: json!({"Program":"bash","Arguments":["-c",Script]}),
    }
}
async fn Run(
    Executor: &Execution,
    Workspace: &Workspace,
    Context: &SessionContext,
    Call: &ToolCall,
) -> ToolResult {
    let Preview = Executor.Prepare(Workspace, "work", Call).unwrap();
    Executor
        .Invoke(Workspace, Context, Call, &Preview)
        .await
        .unwrap()
}
#[tokio::test]
async fn WorkspaceMountUnicodeStatusAndNamespaceBoundaries() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Executor = Execution::New(Config(), &Default::default()).unwrap();
    let Context = Context();
    let Outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(Outside.path(), "host-only").unwrap();
    let Command = Call(&format!(
        "printf '星月 ē' > proof.txt; pwd; printf 'diagnostic' >&2; test ! -e '{}'",
        Outside.path().display()
    ));
    let Result = Run(&Executor, &Workspace, &Context, &Command).await;
    assert!(!Result.IsError, "{}", Result.Content);
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("proof.txt")).unwrap(),
        "星月 ē"
    );
    assert_eq!(Result.Content["Stdout"], "/workspace\n");
    assert_eq!(Result.Content["Stderr"], "diagnostic");
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result)).unwrap();
    let Listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let Port = Listener.local_addr().unwrap().port();
    let Command = ToolCall {
        Id: "net".into(),
        Name: "Exec".into(),
        Arguments: json!({"Program":"python","Arguments":["-c",format!("import socket\ns=socket.socket();s.settimeout(0.2)\ntry: s.connect(('127.0.0.1',{Port}))\nexcept OSError: print('isolated')\nelse: raise RuntimeError('host network reached')")]}),
    };
    let Result = Run(&Executor, &Workspace, &Context, &Command).await;
    assert!(!Result.IsError, "{}", Result.Content);
    assert_eq!(Result.Content["Stdout"], "isolated\n");
    let Result=Run(&Executor,&Workspace,&Context,&Call("test -z \"$CARGO_MANIFEST_DIR\"; test ! -e /home; test ! -e /opt/Armillarium; test ! -w /usr/bin/bash")).await;
    assert!(!Result.IsError, "{}", Result.Content);
}
#[tokio::test]
async fn OutputIsDrainedBoundedAndNonzeroExitKeepsReceipt() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut ExecutionConfig = Config();
    ExecutionConfig.OutputLimitBytes = 256;
    let Executor = Execution::New(ExecutionConfig, &Default::default()).unwrap();
    let Command = Call(
        "python3 -c 'import sys;sys.stdout.write(\"x\"*200000);sys.stderr.write(\"e\"*200000)'; exit 7",
    );
    let Result = Run(&Executor, &Workspace, &Context(), &Command).await;
    assert!(Result.IsError);
    assert_eq!(Result.Content["ExitCode"], 7);
    assert_eq!(Result.Content["Stdout"].as_str().unwrap().len(), 256);
    assert_eq!(Result.Content["Stderr"].as_str().unwrap().len(), 256);
    assert_eq!(Result.Content["StdoutTruncated"], true);
    assert_eq!(Result.Content["StderrTruncated"], true);
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result)).unwrap();
}
#[tokio::test]
async fn ChangedCwdProgramOrPreviewNeverDispatches() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(Dir.path().join("sub")).unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut Executor = Execution::New(Config(), &Default::default()).unwrap();
    let mut Command = Call("touch effect");
    Command.Arguments["Cwd"] = json!("sub");
    let Context = Context();
    let Preview = Executor.Prepare(&Workspace, "work", &Command).unwrap();
    std::fs::rename(Dir.path().join("sub"), Dir.path().join("old")).unwrap();
    std::fs::create_dir(Dir.path().join("sub")).unwrap();
    let Result = Executor
        .Invoke(&Workspace, &Context, &Command, &Preview)
        .await
        .unwrap();
    assert!(Result.IsError);
    assert!(Result.Receipt.is_none());
    assert!(!Dir.path().join("sub/effect").exists());
    let Preview = Executor.Prepare(&Workspace, "work", &Command).unwrap();
    Arc::get_mut(&mut Executor.0)
        .unwrap()
        .Config
        .Programs
        .get_mut("bash")
        .unwrap()
        .Sha256 = "0".repeat(64);
    let Result = Executor
        .Invoke(&Workspace, &Context, &Command, &Preview)
        .await
        .unwrap();
    assert_eq!(Result.Content["Error"]["Code"], "Exec.Changed");
    assert!(!Dir.path().join("sub/effect").exists());
    let Executor = Execution::New(Config(), &Default::default()).unwrap();
    Command.Arguments["Cwd"] = json!("../");
    assert!(Executor.Prepare(&Workspace, "work", &Command).is_err());
}
#[tokio::test]
async fn EscapedBinaryOutputStillFitsClientEventBudget() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut ExecutionConfig = Config();
    ExecutionConfig.OutputLimitBytes = 65_536;
    let Executor = Execution::New(ExecutionConfig, &Default::default()).unwrap();
    let Result = Run(&Executor, &Workspace, &Context(), &Call("python3 -c 'import sys;sys.stdout.buffer.write(bytes(65536));sys.stderr.buffer.write(bytes(65536))'")).await;
    assert!(!Result.IsError);
    assert_eq!(Result.Content["StdoutTruncated"], true);
    assert_eq!(Result.Content["StderrTruncated"], true);
    assert!(
        ArmillaryServerPorts::StableJson::ToVec(&Result)
            .unwrap()
            .len()
            < 900_000
    );
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result)).unwrap();
}
async fn Heartbeat(Workspace: &Workspace) -> u64 {
    std::fs::metadata(Workspace.Path.join("heartbeat"))
        .map(|Metadata| Metadata.len())
        .unwrap_or(0)
}
#[tokio::test]
async fn CancelAndTimeoutStopNewSessionDescendantsWithoutHarmingSibling() {
    for Cancel in [true, false] {
        let Dir = tempfile::tempdir().unwrap();
        let Workspace = Workspace::Open(Dir.path()).unwrap();
        let mut ExecutionConfig = Config();
        ExecutionConfig.TimeoutSeconds = 1;
        let Executor = Execution::New(ExecutionConfig, &Default::default()).unwrap();
        let SecondContext = Context();
        let Command =
            Call("setsid bash -c 'while true; do printf x >> heartbeat; sleep 0.03; done' & wait");
        let Preview = Executor.Prepare(&Workspace, "work", &Command).unwrap();
        let OwnedW = Workspace.clone();
        let OwnedC = SecondContext.clone();
        let Task =
            tokio::spawn(
                async move { Executor.Invoke(&OwnedW, &OwnedC, &Command, &Preview).await },
            );
        for _ in 0..100 {
            if Heartbeat(&Workspace).await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(Heartbeat(&Workspace).await > 0);
        let Sibling = tempfile::tempdir().unwrap();
        let SecondWorkspace = Workspace::Open(Sibling.path()).unwrap();
        let Result = Run(
            &Execution::New(Config(), &Default::default()).unwrap(),
            &SecondWorkspace,
            &Context(),
            &Call("printf sibling"),
        )
        .await;
        assert!(!Result.IsError);
        if Cancel {
            SecondContext.Control.Cancel.cancel();
        }
        let Result = Task.await.unwrap().unwrap();
        assert!(Result.IsError && Result.Receipt.is_some());
        assert_eq!(
            Result.Content["Error"]["Code"],
            if Cancel {
                "Run.Cancelled"
            } else {
                "Exec.Timeout"
            }
        );
        let Before = Heartbeat(&Workspace).await;
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(Heartbeat(&Workspace).await, Before);
    }
}
#[tokio::test]
async fn DroppingInvocationCleansUpNamespaceAndReleasesLease() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Executor = Execution::New(Config(), &Default::default()).unwrap();
    let Context = Context();
    let Command =
        Call("setsid bash -c 'while true; do printf x >> heartbeat; sleep 0.03; done' & wait");
    let Preview = Executor.Prepare(&Workspace, "work", &Command).unwrap();
    let Owned = Workspace.clone();
    let Task =
        tokio::spawn(async move { Executor.Invoke(&Owned, &Context, &Command, &Preview).await });
    for _ in 0..100 {
        if Heartbeat(&Workspace).await > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(Heartbeat(&Workspace).await > 0);
    Task.abort();
    let _ = Task.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let Before = Heartbeat(&Workspace).await;
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(Heartbeat(&Workspace).await, Before);
    assert!(Workspace.MutationLease().is_ok());
}

#[derive(Default)]
struct OutputLog(tokio::sync::Mutex<Vec<(String, bool)>>);
#[async_trait::async_trait]
impl JobOutput for OutputLog {
    async fn Append(&self, _: &str, Text: &str, Truncated: bool) -> Result<()> {
        self.0.lock().await.push((Text.into(), Truncated));
        Ok(())
    }
}
#[tokio::test]
async fn IncrementalOutputPreservesSplitUnicodeAndBoundsEscapedBytes() {
    use tokio::io::AsyncWriteExt;
    let (mut Writer, Reader) = tokio::io::duplex(32);
    let Output = Arc::new(OutputLog::default());
    let Sink = Output.clone();
    let Capture = tokio::spawn(CaptureOutput(Reader, 65536, Some(Sink), "Stdout"));
    Writer.write_all(&[0xe6]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(170)).await;
    assert!(Output.0.lock().await.is_empty());
    Writer.write_all(&[0x98, 0x9f, b'\n']).await.unwrap();
    tokio::time::sleep(Duration::from_millis(170)).await;
    assert_eq!(Output.0.lock().await[0].0, "星\n");
    Writer.write_all(&[0xff]).await.unwrap();
    drop(Writer);
    let (Text, Truncated) = Capture.await.unwrap().unwrap();
    assert_eq!(Text, "星\n�");
    assert!(!Truncated);
    assert_eq!(
        Output
            .0
            .lock()
            .await
            .iter()
            .map(|(Name, _)| Name.as_str())
            .collect::<String>(),
        Text
    );
    let Controls = vec![0u8; 65536];
    let (Text, Truncated) = super::Capture(&Controls[..], 65536).await.unwrap();
    assert!(Truncated);
    assert!(
        ArmillaryServerPorts::StableJson::ToString(&Text)
            .unwrap()
            .len()
            <= 196610
    );
}
#[tokio::test]
async fn SandboxBoundsTemporaryStorageMemoryProcessesAndDetachesStdin() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut ExecutionConfig = Config();
    ExecutionConfig.TimeoutSeconds = 20;
    let Executor = Execution::New(ExecutionConfig, &Default::default()).unwrap();
    let Context = Context();
    // Standard input is the sandbox's null device, not a closed or reused descriptor.
    let Result = Run(
        &Executor,
        &Workspace,
        &Context,
        &Call("readlink /proc/self/fd/0; cat; echo end"),
    )
    .await;
    assert!(!Result.IsError, "{}", Result.Content);
    assert_eq!(Result.Content["Stdout"], "/dev/null\nend\n");
    // /tmp accepts what fits its allowance and refuses the byte after it.
    let Result = Run(
        &Executor,
        &Workspace,
        &Context,
        &Call(&format!(
            "head -c 1048576 /dev/zero > /tmp/fits && ! head -c {} /dev/zero > /tmp/exceeds 2>/dev/null",
            SandboxTemporaryBytes
        )),
    )
    .await;
    assert!(!Result.IsError, "{}", Result.Content);
    let Allocate = |Bytes: u64| ToolCall {
        Id: "memory".into(),
        Name: "Exec".into(),
        Arguments: json!({"Program":"python","Arguments":["-c",format!("try:\n x=bytearray({Bytes})\n print('allocated')\nexcept MemoryError:\n print('refused')")]}),
    };
    let Result = Run(&Executor, &Workspace, &Context, &Allocate(1 << 20)).await;
    assert_eq!(
        Result.Content["Stdout"], "allocated\n",
        "{}",
        Result.Content
    );
    let Result = Run(
        &Executor,
        &Workspace,
        &Context,
        &Allocate(SandboxAddressSpaceBytes),
    )
    .await;
    assert_eq!(Result.Content["Stdout"], "refused\n", "{}", Result.Content);
    // The process count covers this sandbox only and cannot be exceeded.
    let Spawn = ToolCall {
        Id: "processes".into(),
        Name: "Exec".into(),
        Arguments: json!({"Program":"python","Arguments":["-c",format!("import subprocess\nkids=[]\ntry:\n for _ in range({Limit}+64): kids.append(subprocess.Popen(['/bin/sleep','5']))\nexcept OSError: pass\nprint('bounded' if 0 < len(kids) < {Limit} else len(kids))\nfor kid in kids: kid.kill()", Limit = SandboxProcesses)]}),
    };
    let Result = Run(&Executor, &Workspace, &Context, &Spawn).await;
    assert_eq!(Result.Content["Stdout"], "bounded\n", "{}", Result.Content);
}
#[test]
fn ExecutableDigestIsReusedUntilTheFileIdentityChanges() {
    use std::io::Write;
    let Checksums = Digests::default();
    let mut File = tempfile::NamedTempFile::new().unwrap();
    File.write_all(b"First").unwrap();
    let Path = File.path().to_path_buf();
    let Read = |Checksums: &Digests| Checksums.Of(&Path, File::open(&Path).unwrap()).unwrap();
    assert_eq!(Read(&Checksums), Digest(b"First"));
    // An entry for the same identity answers without reading the file again.
    let Key = Checksums.0.lock().unwrap()[&Path].0;
    Checksums
        .0
        .lock()
        .unwrap()
        .insert(Path.clone(), (Key, "cached".into()));
    assert_eq!(Read(&Checksums), "cached");
    // Same size, different content: the change time moves, so it is read again.
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(&Path, b"other").unwrap();
    assert_eq!(Read(&Checksums), Digest(b"other"));
}
#[tokio::test]
async fn ARunningCommandDoesNotBlockAnotherWorkspace() {
    use crate::{Tools, Workers};
    use ArmillaryServerPorts::ToolHost;
    struct Silent;
    #[async_trait::async_trait]
    impl ArmillaryServerPorts::EventSink for Silent {
        async fn Emit(&self, _: &str, _: serde_json::Value) -> Result<()> {
            Ok(())
        }
    }
    let (Busy, Idle) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(Idle.path().join("note"), "free").unwrap();
    let Tools = Arc::new(
        Tools::New(
            BTreeMap::from([
                ("work".into(), Workspace::Open(Busy.path()).unwrap()),
                ("other".into(), Workspace::Open(Idle.path()).unwrap()),
            ]),
            Workers::default(),
            "Read".into(),
        )
        .unwrap()
        .WithExecution(Some(Config()))
        .unwrap(),
    );
    let SecondContext = Context();
    let Command = Call("sleep 2");
    let Preview = Tools.Prepare(&SecondContext, &Command).await.unwrap();
    let Running = {
        let (Tools, Context, Command) = (Tools.clone(), SecondContext.clone(), Command.clone());
        tokio::spawn(async move {
            Tools
                .InvokePrepared(&Context, &Command, Preview.as_ref(), &Silent)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let Read = |Workspace: &str| {
        let mut Context = Context();
        Context.WorkspaceId = Workspace.into();
        let Tools = Tools.clone();
        async move {
            Tools
                .Invoke(
                    &Context,
                    &ToolCall {
                        Id: "Read".into(),
                        Name: "Read".into(),
                        Arguments: json!({"Path":"note"}),
                    },
                    &Silent,
                )
                .await
        }
    };
    let Other = tokio::time::timeout(Duration::from_millis(500), Read("other"))
        .await
        .expect("another workspace does not wait for the command")
        .unwrap();
    assert_eq!(Other.Content["Text"], "free");
    // The command's own workspace stays excluded until it ends.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), Read("work"))
            .await
            .is_err()
    );
    assert!(!Running.await.unwrap().unwrap().IsError);
}
#[tokio::test]
async fn SandboxHelpersArePartOfTheExecutorIdentityAndVerifiedBeforeDispatch() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut Executor = Execution::New(Config(), &Default::default()).unwrap();
    let Context = Context();
    let Command = Call("touch effect");
    for (Helper, Path) in Executor.Helpers.iter().zip([Limiter, Shell]) {
        assert_eq!(Helper.Path, Path::new(Path));
        assert_eq!(
            Helper.Sha256,
            Digest(&std::fs::read(Path::new(Path).canonicalize().unwrap()).unwrap())
        );
    }
    let Identity = |Helpers: &[Executable; 2]| {
        Digest(
            &ArmillaryServerPorts::StableJson::ToVec(
                &json!({"Implementation":"armillaryExec","Config":Config(),"Helpers":Helpers}),
            )
            .unwrap(),
        )
    };
    assert_eq!(
        Executor.Describe().ImplementationDigest,
        Identity(&Executor.Helpers)
    );
    let Preview = Executor.Prepare(&Workspace, "work", &Command).unwrap();
    // A helper that no longer matches its digest stops the command before spawn.
    Arc::get_mut(&mut Executor.0).unwrap().Helpers[0].Sha256 = "0".repeat(64);
    assert_ne!(
        Executor.Describe().ImplementationDigest,
        Identity(&Executor.Helpers)
    );
    let Result = Executor
        .Invoke(&Workspace, &Context, &Command, &Preview)
        .await
        .unwrap();
    assert_eq!(Result.Content["Error"]["Code"], "Exec.Changed");
    assert!(!Dir.path().join("effect").exists());
}
