use ArmillaryCore::{ArtifactPublisher, Control, EventSink, Result, SessionContext, digest};
use ArmillaryProtocol::{ArtifactRef, ToolCall};
use ArmillaryTools::{WorkerConfig, Workers};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

#[derive(Default)]
struct Memory {
    events: Mutex<Vec<Value>>,
    artifacts: Mutex<BTreeMap<String, Vec<u8>>>,
}
#[async_trait]
impl EventSink for Memory {
    async fn emit(&self, kind: &str, payload: Value) -> Result<()> {
        self.events
            .lock()
            .await
            .push(json!({"type":kind,"payload":payload}));
        Ok(())
    }
}
#[async_trait]
impl ArtifactPublisher for Memory {
    async fn publish(
        &self,
        owner: &ArmillaryProtocol::ArtifactOwner,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        let id = ArmillaryCore::id();
        self.artifacts
            .lock()
            .await
            .insert(id.clone(), bytes.to_vec());
        Ok(ArtifactRef {
            id,
            owner: owner.clone(),
            sha256: digest(bytes),
            size: bytes.len().to_string(),
            mediaType: mediaType.into(),
            metadata,
        })
    }
}
fn executable(name: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join(name))
        .find(|paths| paths.is_file())
        .unwrap()
}
fn configuration(name: &str) -> WorkerConfig {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../workers")
        .join(name)
        .canonicalize()
        .unwrap();
    let (program, arguments, files) = (
        executable("python3"),
        vec!["-u".into(), "worker.py".into()],
        vec!["worker.py", "capability.json"],
    );
    WorkerConfig {
        id: name.into(),
        program,
        arguments,
        directory: root.clone(),
        timeoutSeconds: 2,
        description: name.into(),
        capability: serde_json::from_slice(&std::fs::read(root.join("capability.json")).unwrap())
            .unwrap(),
        artifactMediaType: Some("application/json".into()),
        isolation: ArmillaryTools::WorkerIsolation::Process {},
        files: files
            .into_iter()
            .map(|file| {
                (
                    file.to_string(),
                    digest(&std::fs::read(root.join(file)).unwrap()),
                )
            })
            .collect(),
    }
}
/// A workspace for process workers, which are not given one.
fn anywhere() -> ArmillaryTools::Workspace {
    ArmillaryTools::Workspace::open(Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}
fn context(session: &str) -> SessionContext {
    SessionContext{worktreeId: None,modelTools: Default::default(), gatewaySelection: None,modelControls: None,
sessionId:session.into(),runId:format!("run-{session}"),workspaceId:"a".into(),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
        "recipe":{"id":"recipe","revision":1,"modelBinding":{"id":"model","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"model","revision":1,"instance":{"id":"instance","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
        "instance":{"id":"instance","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
    })).unwrap()}
}
#[tokio::test]
async fn vectorCapabilityPreservesContextAndArtifactOwnership() {
    let memory = Arc::new(Memory::default());
    let workers = Workers::new(vec![configuration("vector-fixture")], None)
        .unwrap()
        .withArtifacts(memory.clone());
    let vector = ToolCall {
        id: "vector".into(),
        name: "laboratory.vector.encode".into(),
        arguments: json!({"text":"abc","mode":"progress"}),
    };
    let firstContext = context("a");
    let secondContext = context("b");
    let workspace = anywhere();
    let (first, second) = tokio::join!(
        workers.invoke(&firstContext, &workspace, &vector, memory.as_ref()),
        workers.invoke(&secondContext, &workspace, &vector, memory.as_ref())
    );
    for (result, owner) in [(first.unwrap(), "a"), (second.unwrap(), "b")] {
        assert_eq!(result.content["sessionId"], owner);
        assert_eq!(result.content["credentialInherited"], false);
        assert_eq!(result.artifacts[0].owner.id, owner);
        let artifacts = memory.artifacts.lock().await;
        let bytes = &artifacts[&result.artifacts[0].id];
        assert_eq!(digest(bytes), result.artifacts[0].sha256);
        assert_eq!(
            serde_json::from_slice::<Value>(bytes).unwrap(),
            result.content
        );
    }
    assert_eq!(memory.events.lock().await.len(), 2);
}
#[tokio::test]
async fn workerTimeoutCancelLimitsExitAndSchemaFailuresAreBounded() {
    let memory = Arc::new(Memory::default());
    let mut config = configuration("vector-fixture");
    config.timeoutSeconds = 1;
    let workers = Workers::new(vec![config], None)
        .unwrap()
        .withArtifacts(memory.clone());
    for (mode, code) in [
        ("slow", "worker.timeout"),
        ("oversize", "worker.limit"),
        ("crash", "worker.truncated"),
        ("invalid", "worker.invalidResult"),
    ] {
        let call = ToolCall {
            id: mode.into(),
            name: "laboratory.vector.encode".into(),
            arguments: json!({"text":"a","mode":mode}),
        };
        assert_eq!(
            workers
                .invoke(&context("a"), &anywhere(), &call, memory.as_ref())
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let context = context("cancel");
    let control = context.control.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        control.cancel.cancel();
    });
    let call = ToolCall {
        id: "cancel".into(),
        name: "laboratory.vector.encode".into(),
        arguments: json!({"text":"a","mode":"slow"}),
    };
    assert_eq!(
        workers
            .invoke(&context, &anywhere(), &call, memory.as_ref())
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
}

#[tokio::test]
async fn effectsExcludeAliasedWorkspacesAndWaitingReadCanCancel() {
    use ArmillaryCore::ToolHost;
    use ArmillaryTools::{Tools, Workspace};
    let directory = tempfile::tempdir().unwrap();
    let mut config = configuration("vector-fixture");
    config.directory = directory.path().to_path_buf();
    config.artifactMediaType = None;
    config.capability.sideEffect = ArmillaryProtocol::SideEffect::Reconcile;
    let capability = ArmillaryCore::StableJson::toVec(&config.capability).unwrap();
    std::fs::write(directory.path().join("capability.json"), &capability).unwrap();
    let script = r#"import json, pathlib, sys, time
cap=json.loads(pathlib.Path('capability.json').read_text())
def reply(i,r): print(json.dumps({'protocolVersion':'1.0','id':i,'result':r}),flush=True)
for line in sys.stdin:
 q=json.loads(line);i=q['id'];method=q['method']
 if method=='hello':reply(i,{'protocolVersion':'1.0'})
 elif method=='describe':reply(i,{'capabilities':[cap]})
 elif method=='invoke':
  with open('effect.lock','x') as lock:
   print(json.dumps({'protocolVersion':'1.0','id':i,'method':'event','params':{'phase':'entered'}}),flush=True)
   time.sleep(.3)
   with open('effects','a') as result:result.write(q['params']['context']['sessionId']+'\n')
  pathlib.Path('effect.lock').unlink()
  reply(i,{'vector':[1,2,3],'sessionId':q['params']['context']['sessionId'],'credentialInherited':False})
"#;
    std::fs::write(directory.path().join("worker.py"), script).unwrap();
    config.files = BTreeMap::from([
        ("worker.py".into(), digest(script.as_bytes())),
        ("capability.json".into(), digest(&capability)),
    ]);
    let tools = Arc::new(
        Tools::new(
            BTreeMap::from([
                ("a".into(), Workspace::open(directory.path()).unwrap()),
                ("alias".into(), Workspace::open(directory.path()).unwrap()),
            ]),
            Workers::new(vec![config], None).unwrap(),
            "Read".into(),
        )
        .unwrap(),
    );
    let memory = Arc::new(Memory::default());
    let call = ToolCall {
        id: "effect".into(),
        name: "laboratory.vector.encode".into(),
        arguments: json!({"text":"x"}),
    };
    let first = {
        let tools = tools.clone();
        let memory = memory.clone();
        let call = call.clone();
        tokio::spawn(async move {
            tools
                .invoke(&context("first"), &call, memory.as_ref())
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while memory.events.lock().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let readContext = context("read");
    let read = {
        let tools = tools.clone();
        let memory = memory.clone();
        let taskContext = readContext.clone();
        tokio::spawn(async move {
            tools
                .invoke(
                    &taskContext,
                    &ToolCall {
                        id: "read".into(),
                        name: "Read".into(),
                        arguments: json!({"path":"effects"}),
                    },
                    memory.as_ref(),
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!read.is_finished());
    readContext.control.cancel.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), read)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let mut second = context("second");
    second.workspaceId = "alias".into();
    let second = tools.invoke(&second, &call, memory.as_ref()).await.unwrap();
    first.await.unwrap().unwrap();
    assert_eq!(second.content["sessionId"], "second");
    assert_eq!(
        std::fs::read_to_string(directory.path().join("effects")).unwrap(),
        "first\nsecond\n"
    );
}

#[tokio::test]
async fn workerDiagnosticsBeyondAnyBufferAreDiscardedWithoutEndingTheWorker() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = configuration("vector-fixture");
    config.directory = directory.path().to_path_buf();
    config.artifactMediaType = None;
    let capability = ArmillaryCore::StableJson::toVec(&config.capability).unwrap();
    std::fs::write(directory.path().join("capability.json"), &capability).unwrap();
    // Four megabytes of diagnostics before the result: far beyond a pipe buffer.
    let script = r#"import json, pathlib, sys
cap=json.loads(pathlib.Path('capability.json').read_text())
def reply(i,r): print(json.dumps({'protocolVersion':'1.0','id':i,'result':r}),flush=True)
for line in sys.stdin:
 q=json.loads(line);i=q['id'];method=q['method']
 if method=='hello':reply(i,{'protocolVersion':'1.0'})
 elif method=='describe':reply(i,{'capabilities':[cap]})
 elif method=='invoke':
  for _ in range(64):
   sys.stderr.write('d'*65536);sys.stderr.flush()
  reply(i,{'vector':[1,2,3],'sessionId':q['params']['context']['sessionId'],'credentialInherited':False})
"#;
    std::fs::write(directory.path().join("worker.py"), script).unwrap();
    config.files = BTreeMap::from([
        ("worker.py".into(), digest(script.as_bytes())),
        ("capability.json".into(), digest(&capability)),
    ]);
    let memory = Memory::default();
    let result = Workers::new(vec![config], None)
        .unwrap()
        .invoke(
            &context("verbose"),
            &anywhere(),
            &ToolCall {
                id: "verbose".into(),
                name: "laboratory.vector.encode".into(),
                arguments: json!({"text":"x"}),
            },
            &memory,
        )
        .await
        .unwrap();
    assert_eq!(result.content["sessionId"], "verbose");
}
