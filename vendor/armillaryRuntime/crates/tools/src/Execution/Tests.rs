use super::*;
use ArmillaryCore::Control;
use std::sync::Arc;
fn executable(path: &str) -> Executable {
    Executable {
        path: path.into(),
        sha256: digest(&std::fs::read(path).unwrap()),
    }
}
fn config() -> ExecutionConfig {
    ExecutionConfig {
        driver: "bubblewrap".into(),
        launcher: executable("/usr/bin/bwrap"),
        programs: BTreeMap::from([
            ("bash".into(), executable("/usr/bin/bash")),
            ("python".into(), executable("/usr/bin/python3")),
        ]),
        description: "Execute approved commands in an isolated workspace".into(),
        timeoutSeconds: 3,
        outputLimitBytes: 4096,
    }
}
fn context() -> SessionContext {
    SessionContext{worktreeId: None,modelTools: Default::default(), gatewaySelection: None,modelControls: None,
sessionId:"s".into(),runId:"r".into(),workspaceId:"work".into(),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
 "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Exec"],"requireApproval":["Exec"]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":20}},
 "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
 "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
 })).unwrap()}
}
fn call(script: &str) -> ToolCall {
    ToolCall {
        id: "cmd".into(),
        name: "Exec".into(),
        arguments: json!({"program":"bash","arguments":["-c",script]}),
    }
}
async fn run(
    execution: &Execution,
    workspace: &Workspace,
    context: &SessionContext,
    call: &ToolCall,
) -> ToolResult {
    let preview = execution.prepare(workspace, "work", call).unwrap();
    execution
        .invoke(workspace, context, call, &preview)
        .await
        .unwrap()
}
#[tokio::test]
async fn workspaceMountUnicodeStatusAndNamespaceBoundaries() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let execution = Execution::new(config(), &Default::default()).unwrap();
    let context = context();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), "host-only").unwrap();
    let command = call(&format!(
        "printf '星月 ē' > proof.txt; pwd; printf 'diagnostic' >&2; test ! -e '{}'",
        outside.path().display()
    ));
    let result = run(&execution, &workspace, &context, &command).await;
    assert!(!result.isError, "{}", result.content);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("proof.txt")).unwrap(),
        "星月 ē"
    );
    assert_eq!(result.content["stdout"], "/workspace\n");
    assert_eq!(result.content["stderr"], "diagnostic");
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(result)).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let command = ToolCall {
        id: "net".into(),
        name: "Exec".into(),
        arguments: json!({"program":"python","arguments":["-c",format!("import socket\ns=socket.socket();s.settimeout(0.2)\ntry: s.connect(('127.0.0.1',{port}))\nexcept OSError: print('isolated')\nelse: raise RuntimeError('host network reached')")]}),
    };
    let result = run(&execution, &workspace, &context, &command).await;
    assert!(!result.isError, "{}", result.content);
    assert_eq!(result.content["stdout"], "isolated\n");
    let result=run(&execution,&workspace,&context,&call("test -z \"$CARGO_MANIFEST_DIR\"; test ! -e /home; test ! -e /opt/Armillarium; test ! -w /usr/bin/bash")).await;
    assert!(!result.isError, "{}", result.content);
}
#[tokio::test]
async fn outputIsDrainedBoundedAndNonzeroExitKeepsReceipt() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut executionConfig = config();
    executionConfig.outputLimitBytes = 256;
    let execution = Execution::new(executionConfig, &Default::default()).unwrap();
    let command = call(
        "python3 -c 'import sys;sys.stdout.write(\"x\"*200000);sys.stderr.write(\"e\"*200000)'; exit 7",
    );
    let result = run(&execution, &workspace, &context(), &command).await;
    assert!(result.isError);
    assert_eq!(result.content["exitCode"], 7);
    assert_eq!(result.content["stdout"].as_str().unwrap().len(), 256);
    assert_eq!(result.content["stderr"].as_str().unwrap().len(), 256);
    assert_eq!(result.content["stdoutTruncated"], true);
    assert_eq!(result.content["stderrTruncated"], true);
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(result)).unwrap();
}
#[tokio::test]
async fn changedCwdProgramOrPreviewNeverDispatches() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut execution = Execution::new(config(), &Default::default()).unwrap();
    let mut command = call("touch effect");
    command.arguments["cwd"] = json!("sub");
    let context = context();
    let preview = execution.prepare(&workspace, "work", &command).unwrap();
    std::fs::rename(dir.path().join("sub"), dir.path().join("old")).unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let result = execution
        .invoke(&workspace, &context, &command, &preview)
        .await
        .unwrap();
    assert!(result.isError);
    assert!(result.receipt.is_none());
    assert!(!dir.path().join("sub/effect").exists());
    let preview = execution.prepare(&workspace, "work", &command).unwrap();
    Arc::get_mut(&mut execution.0)
        .unwrap()
        .config
        .programs
        .get_mut("bash")
        .unwrap()
        .sha256 = "0".repeat(64);
    let result = execution
        .invoke(&workspace, &context, &command, &preview)
        .await
        .unwrap();
    assert_eq!(result.content["error"]["code"], "exec.changed");
    assert!(!dir.path().join("sub/effect").exists());
    let execution = Execution::new(config(), &Default::default()).unwrap();
    command.arguments["cwd"] = json!("../");
    assert!(execution.prepare(&workspace, "work", &command).is_err());
}
#[tokio::test]
async fn escapedBinaryOutputStillFitsClientEventBudget() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut executionConfig = config();
    executionConfig.outputLimitBytes = 65_536;
    let execution = Execution::new(executionConfig, &Default::default()).unwrap();
    let result = run(&execution, &workspace, &context(), &call("python3 -c 'import sys;sys.stdout.buffer.write(bytes(65536));sys.stderr.buffer.write(bytes(65536))'")).await;
    assert!(!result.isError);
    assert_eq!(result.content["stdoutTruncated"], true);
    assert_eq!(result.content["stderrTruncated"], true);
    assert!(ArmillaryCore::StableJson::toVec(&result).unwrap().len() < 900_000);
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(result)).unwrap();
}
async fn heartbeat(workspace: &Workspace) -> u64 {
    std::fs::metadata(workspace.path.join("heartbeat"))
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}
#[tokio::test]
async fn cancelAndTimeoutStopNewSessionDescendantsWithoutHarmingSibling() {
    for cancel in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::open(dir.path()).unwrap();
        let mut executionConfig = config();
        executionConfig.timeoutSeconds = 1;
        let execution = Execution::new(executionConfig, &Default::default()).unwrap();
        let secondContext = context();
        let command =
            call("setsid bash -c 'while true; do printf x >> heartbeat; sleep 0.03; done' & wait");
        let preview = execution.prepare(&workspace, "work", &command).unwrap();
        let ownedW = workspace.clone();
        let ownedC = secondContext.clone();
        let task =
            tokio::spawn(
                async move { execution.invoke(&ownedW, &ownedC, &command, &preview).await },
            );
        for _ in 0..100 {
            if heartbeat(&workspace).await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(heartbeat(&workspace).await > 0);
        let sibling = tempfile::tempdir().unwrap();
        let secondWorkspace = Workspace::open(sibling.path()).unwrap();
        let result = run(
            &Execution::new(config(), &Default::default()).unwrap(),
            &secondWorkspace,
            &context(),
            &call("printf sibling"),
        )
        .await;
        assert!(!result.isError);
        if cancel {
            secondContext.control.cancel.cancel();
        }
        let result = task.await.unwrap().unwrap();
        assert!(result.isError && result.receipt.is_some());
        assert_eq!(
            result.content["error"]["code"],
            if cancel {
                "run.cancelled"
            } else {
                "exec.timeout"
            }
        );
        let before = heartbeat(&workspace).await;
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(heartbeat(&workspace).await, before);
    }
}
#[tokio::test]
async fn droppingInvocationCleansUpNamespaceAndReleasesLease() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let execution = Execution::new(config(), &Default::default()).unwrap();
    let context = context();
    let command =
        call("setsid bash -c 'while true; do printf x >> heartbeat; sleep 0.03; done' & wait");
    let preview = execution.prepare(&workspace, "work", &command).unwrap();
    let owned = workspace.clone();
    let task =
        tokio::spawn(async move { execution.invoke(&owned, &context, &command, &preview).await });
    for _ in 0..100 {
        if heartbeat(&workspace).await > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(heartbeat(&workspace).await > 0);
    task.abort();
    let _ = task.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let before = heartbeat(&workspace).await;
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(heartbeat(&workspace).await, before);
    assert!(workspace.mutationLease().is_ok());
}

#[derive(Default)]
struct OutputLog(tokio::sync::Mutex<Vec<(String, bool)>>);
#[async_trait::async_trait]
impl JobOutput for OutputLog {
    async fn append(&self, _: &str, text: &str, truncated: bool) -> Result<()> {
        self.0.lock().await.push((text.into(), truncated));
        Ok(())
    }
}
#[tokio::test]
async fn incrementalOutputPreservesSplitUnicodeAndBoundsEscapedBytes() {
    use tokio::io::AsyncWriteExt;
    let (mut writer, reader) = tokio::io::duplex(32);
    let output = Arc::new(OutputLog::default());
    let sink = output.clone();
    let capture = tokio::spawn(captureOutput(reader, 65536, Some(sink), "stdout"));
    writer.write_all(&[0xe6]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(170)).await;
    assert!(output.0.lock().await.is_empty());
    writer.write_all(&[0x98, 0x9f, b'\n']).await.unwrap();
    tokio::time::sleep(Duration::from_millis(170)).await;
    assert_eq!(output.0.lock().await[0].0, "星\n");
    writer.write_all(&[0xff]).await.unwrap();
    drop(writer);
    let (text, truncated) = capture.await.unwrap().unwrap();
    assert_eq!(text, "星\n�");
    assert!(!truncated);
    assert_eq!(
        output
            .0
            .lock()
            .await
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<String>(),
        text
    );
    let controls = vec![0u8; 65536];
    let (text, truncated) = super::capture(&controls[..], 65536).await.unwrap();
    assert!(truncated);
    assert!(ArmillaryCore::StableJson::toString(&text).unwrap().len() <= 196610);
}
#[tokio::test]
async fn sandboxBoundsTemporaryStorageMemoryProcessesAndDetachesStdin() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut executionConfig = config();
    executionConfig.timeoutSeconds = 20;
    let execution = Execution::new(executionConfig, &Default::default()).unwrap();
    let context = context();
    // Standard input is the sandbox's null device, not a closed or reused descriptor.
    let result = run(
        &execution,
        &workspace,
        &context,
        &call("readlink /proc/self/fd/0; cat; echo end"),
    )
    .await;
    assert!(!result.isError, "{}", result.content);
    assert_eq!(result.content["stdout"], "/dev/null\nend\n");
    // /tmp accepts what fits its allowance and refuses the byte after it.
    let result = run(
        &execution,
        &workspace,
        &context,
        &call(&format!(
            "head -c 1048576 /dev/zero > /tmp/fits && ! head -c {} /dev/zero > /tmp/exceeds 2>/dev/null",
            SANDBOX_TEMPORARY_BYTES
        )),
    )
    .await;
    assert!(!result.isError, "{}", result.content);
    let allocate = |bytes: u64| ToolCall {
        id: "memory".into(),
        name: "Exec".into(),
        arguments: json!({"program":"python","arguments":["-c",format!("try:\n x=bytearray({bytes})\n print('allocated')\nexcept MemoryError:\n print('refused')")]}),
    };
    let result = run(&execution, &workspace, &context, &allocate(1 << 20)).await;
    assert_eq!(
        result.content["stdout"], "allocated\n",
        "{}",
        result.content
    );
    let result = run(
        &execution,
        &workspace,
        &context,
        &allocate(SANDBOX_ADDRESS_SPACE_BYTES),
    )
    .await;
    assert_eq!(result.content["stdout"], "refused\n", "{}", result.content);
    // The process count covers this sandbox only and cannot be exceeded.
    let spawn = ToolCall {
        id: "processes".into(),
        name: "Exec".into(),
        arguments: json!({"program":"python","arguments":["-c",format!("import subprocess\nkids=[]\ntry:\n for _ in range({limit}+64): kids.append(subprocess.Popen(['/bin/sleep','5']))\nexcept OSError: pass\nprint('bounded' if 0 < len(kids) < {limit} else len(kids))\nfor kid in kids: kid.kill()", limit = SANDBOX_PROCESSES)]}),
    };
    let result = run(&execution, &workspace, &context, &spawn).await;
    assert_eq!(result.content["stdout"], "bounded\n", "{}", result.content);
}
#[test]
fn executableDigestIsReusedUntilTheFileIdentityChanges() {
    use std::io::Write;
    let digests = Digests::default();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"first").unwrap();
    let path = file.path().to_path_buf();
    let read = |digests: &Digests| digests.of(&path, File::open(&path).unwrap()).unwrap();
    assert_eq!(read(&digests), digest(b"first"));
    // An entry for the same identity answers without reading the file again.
    let key = digests.0.lock().unwrap()[&path].0;
    digests
        .0
        .lock()
        .unwrap()
        .insert(path.clone(), (key, "cached".into()));
    assert_eq!(read(&digests), "cached");
    // Same size, different content: the change time moves, so it is read again.
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(&path, b"other").unwrap();
    assert_eq!(read(&digests), digest(b"other"));
}
#[tokio::test]
async fn aRunningCommandDoesNotBlockAnotherWorkspace() {
    use crate::{Tools, Workers};
    use ArmillaryCore::ToolHost;
    struct Silent;
    #[async_trait::async_trait]
    impl ArmillaryCore::EventSink for Silent {
        async fn emit(&self, _: &str, _: serde_json::Value) -> Result<()> {
            Ok(())
        }
    }
    let (busy, idle) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(idle.path().join("note"), "free").unwrap();
    let tools = Arc::new(
        Tools::new(
            BTreeMap::from([
                ("work".into(), Workspace::open(busy.path()).unwrap()),
                ("other".into(), Workspace::open(idle.path()).unwrap()),
            ]),
            Workers::default(),
            "Read".into(),
        )
        .unwrap()
        .withExecution(Some(config()))
        .unwrap(),
    );
    let secondContext = context();
    let command = call("sleep 2");
    let preview = tools.prepare(&secondContext, &command).await.unwrap();
    let running = {
        let (tools, context, command) = (tools.clone(), secondContext.clone(), command.clone());
        tokio::spawn(async move {
            tools
                .invokePrepared(&context, &command, preview.as_ref(), &Silent)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let read = |workspace: &str| {
        let mut context = context();
        context.workspaceId = workspace.into();
        let tools = tools.clone();
        async move {
            tools
                .invoke(
                    &context,
                    &ToolCall {
                        id: "read".into(),
                        name: "Read".into(),
                        arguments: json!({"path":"note"}),
                    },
                    &Silent,
                )
                .await
        }
    };
    let other = tokio::time::timeout(Duration::from_millis(500), read("other"))
        .await
        .expect("another workspace does not wait for the command")
        .unwrap();
    assert_eq!(other.content["text"], "free");
    // The command's own workspace stays excluded until it ends.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), read("work"))
            .await
            .is_err()
    );
    assert!(!running.await.unwrap().unwrap().isError);
}
#[tokio::test]
async fn sandboxHelpersArePartOfTheExecutorIdentityAndVerifiedBeforeDispatch() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut execution = Execution::new(config(), &Default::default()).unwrap();
    let context = context();
    let command = call("touch effect");
    for (helper, path) in execution.helpers.iter().zip([LIMITER, SHELL]) {
        assert_eq!(helper.path, Path::new(path));
        assert_eq!(
            helper.sha256,
            digest(&std::fs::read(Path::new(path).canonicalize().unwrap()).unwrap())
        );
    }
    let identity = |helpers: &[Executable; 2]| {
        digest(
            &ArmillaryCore::StableJson::toVec(
                &json!({"implementation":"armillaryExec","config":config(),"helpers":helpers}),
            )
            .unwrap(),
        )
    };
    assert_eq!(
        execution.describe().implementationDigest,
        identity(&execution.helpers)
    );
    let preview = execution.prepare(&workspace, "work", &command).unwrap();
    // A helper that no longer matches its digest stops the command before spawn.
    Arc::get_mut(&mut execution.0).unwrap().helpers[0].sha256 = "0".repeat(64);
    assert_ne!(
        execution.describe().implementationDigest,
        identity(&execution.helpers)
    );
    let result = execution
        .invoke(&workspace, &context, &command, &preview)
        .await
        .unwrap();
    assert_eq!(result.content["error"]["code"], "exec.changed");
    assert!(!dir.path().join("effect").exists());
}
