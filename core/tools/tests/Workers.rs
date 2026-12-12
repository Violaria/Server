use ArmillaryProtocol::{ArtifactRef, ToolCall};
use ArmillaryServerPorts::{ArtifactPublisher, Control, Digest, EventSink, Result, SessionContext};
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
    Events: Mutex<Vec<Value>>,
    Artifacts: Mutex<BTreeMap<String, Vec<u8>>>,
}
#[async_trait]
impl EventSink for Memory {
    async fn Emit(&self, Kind: &str, Payload: Value) -> Result<()> {
        self.Events
            .lock()
            .await
            .push(json!({"type":Kind,"Payload":Payload}));
        Ok(())
    }
}
#[async_trait]
impl ArtifactPublisher for Memory {
    async fn Publish(
        &self,
        Owner: &ArmillaryProtocol::ArtifactOwner,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        let Id = ArmillaryServerPorts::Id();
        self.Artifacts
            .lock()
            .await
            .insert(Id.clone(), Bytes.to_vec());
        Ok(ArtifactRef {
            Id,
            Owner: Owner.clone(),
            Sha256: Digest(Bytes),
            Size: Bytes.len().to_string(),
            MediaType: MediaType.into(),
            Metadata,
        })
    }
}
fn Executable(Name: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|Dir| Dir.join(Name))
        .find(|Paths| Paths.is_file())
        .unwrap()
}
fn Configuration(Name: &str) -> WorkerConfig {
    let Root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../workers")
        .join(Name)
        .canonicalize()
        .unwrap();
    let (Program, Arguments, Files) = (
        Executable("python3"),
        vec!["-u".into(), "worker.py".into()],
        vec!["worker.py", "capability.json"],
    );
    WorkerConfig {
        Id: Name.into(),
        Program,
        Arguments,
        Directory: Root.clone(),
        TimeoutSeconds: 2,
        Description: Name.into(),
        Capability: serde_json::from_slice(&std::fs::read(Root.join("capability.json")).unwrap())
            .unwrap(),
        ArtifactMediaType: Some("application/json".into()),
        Isolation: ArmillaryTools::WorkerIsolation::Process {},
        Files: Files
            .into_iter()
            .map(|File| {
                (
                    File.to_string(),
                    Digest(&std::fs::read(Root.join(File)).unwrap()),
                )
            })
            .collect(),
    }
}
/// A workspace for process workers, which are not given one.
fn Anywhere() -> ArmillaryTools::Workspace {
    ArmillaryTools::Workspace::Open(Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}
fn Context(Session: &str) -> SessionContext {
    SessionContext{WorktreeId: None,ModelTools: Default::default(), GatewaySelection: None,ModelControls: None,
SessionId:Session.into(),RunId:format!("run-{Session}"),WorkspaceId:"a".into(),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
        "Recipe":{"Id":"Recipe","Revision":1,"ModelRoute":{"Id":"Model"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"Model","Revision":1,"Instance":{"Id":"Instance"},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
        "Instance":{"Id":"Instance","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
    })).unwrap()}
}
#[tokio::test]
async fn VectorCapabilityPreservesContextAndArtifactOwnership() {
    let Memory = Arc::new(Memory::default());
    let Workers = Workers::New(vec![Configuration("vector-fixture")], None)
        .unwrap()
        .WithArtifacts(Memory.clone());
    let Vector = ToolCall {
        Id: "Vector".into(),
        Name: "Laboratory.Vector.Encode".into(),
        Arguments: json!({"Text":"abc","Mode":"Progress"}),
    };
    let FirstContext = Context("a");
    let SecondContext = Context("b");
    let Workspace = Anywhere();
    let (First, Second) = tokio::join!(
        Workers.Invoke(&FirstContext, &Workspace, &Vector, Memory.as_ref()),
        Workers.Invoke(&SecondContext, &Workspace, &Vector, Memory.as_ref())
    );
    for (Result, Owner) in [(First.unwrap(), "a"), (Second.unwrap(), "b")] {
        assert_eq!(Result.Content["SessionId"], Owner);
        assert_eq!(Result.Content["CredentialInherited"], false);
        assert_eq!(Result.Artifacts[0].Owner.Id, Owner);
        let Artifacts = Memory.Artifacts.lock().await;
        let Bytes = &Artifacts[&Result.Artifacts[0].Id];
        assert_eq!(Digest(Bytes), Result.Artifacts[0].Sha256);
        assert_eq!(
            serde_json::from_slice::<Value>(Bytes).unwrap(),
            Result.Content
        );
    }
    assert_eq!(Memory.Events.lock().await.len(), 2);
}
#[tokio::test]
async fn WorkerTimeoutCancelLimitsExitAndSchemaFailuresAreBounded() {
    let Memory = Arc::new(Memory::default());
    let mut Config = Configuration("vector-fixture");
    Config.TimeoutSeconds = 1;
    let Workers = Workers::New(vec![Config], None)
        .unwrap()
        .WithArtifacts(Memory.clone());
    for (Mode, Code) in [
        ("Slow", "Worker.Timeout"),
        ("Oversize", "Worker.Limit"),
        ("Crash", "Worker.Truncated"),
        ("Invalid", "Worker.InvalidResult"),
    ] {
        let Call = ToolCall {
            Id: Mode.into(),
            Name: "Laboratory.Vector.Encode".into(),
            Arguments: json!({"Text":"a","Mode":Mode}),
        };
        assert_eq!(
            Workers
                .Invoke(&Context("a"), &Anywhere(), &Call, Memory.as_ref())
                .await
                .unwrap_err()
                .Code,
            Code
        );
    }
    let Context = Context("Cancel");
    let Control = Context.Control.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Control.Cancel.cancel();
    });
    let Call = ToolCall {
        Id: "Cancel".into(),
        Name: "Laboratory.Vector.Encode".into(),
        Arguments: json!({"Text":"a","Mode":"Slow"}),
    };
    assert_eq!(
        Workers
            .Invoke(&Context, &Anywhere(), &Call, Memory.as_ref())
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
}

#[tokio::test]
async fn EffectsExcludeAliasedWorkspacesAndWaitingReadCanCancel() {
    use ArmillaryServerPorts::ToolHost;
    use ArmillaryTools::{Tools, Workspace};
    let Directory = tempfile::tempdir().unwrap();
    let mut Config = Configuration("vector-fixture");
    Config.Directory = Directory.path().to_path_buf();
    Config.ArtifactMediaType = None;
    Config.Capability.SideEffect = ArmillaryProtocol::SideEffect::Reconcile;
    let Capability = ArmillaryServerPorts::StableJson::ToVec(&Config.Capability).unwrap();
    std::fs::write(Directory.path().join("capability.json"), &Capability).unwrap();
    let Script = r#"import json, pathlib, sys, time
cap=json.loads(pathlib.Path('capability.json').read_text())
def reply(i,r): print(json.dumps({'ProtocolVersion':'1.0','Id':i,'Result':r}),flush=True)
for line in sys.stdin:
 q=json.loads(line);i=q['Id'];method=q['Method']
 if method=='Hello':reply(i,{'ProtocolVersion':'1.0'})
 elif method=='Describe':reply(i,{'Capabilities':[cap]})
 elif method=='Invoke':
  with open('effect.lock','x') as lock:
   print(json.dumps({'ProtocolVersion':'1.0','Id':i,'Method':'Event','Params':{'phase':'entered'}}),flush=True)
   time.sleep(.3)
   with open('effects','a') as result:result.write(q['Params']['Context']['SessionId']+'\n')
  pathlib.Path('effect.lock').unlink()
  reply(i,{'Vector':[1,2,3],'SessionId':q['Params']['Context']['SessionId'],'CredentialInherited':False})
"#;
    std::fs::write(Directory.path().join("worker.py"), Script).unwrap();
    Config.Files = BTreeMap::from([
        ("worker.py".into(), Digest(Script.as_bytes())),
        ("capability.json".into(), Digest(&Capability)),
    ]);
    let Tools = Arc::new(
        Tools::New(
            BTreeMap::from([
                ("a".into(), Workspace::Open(Directory.path()).unwrap()),
                ("alias".into(), Workspace::Open(Directory.path()).unwrap()),
            ]),
            Workers::New(vec![Config], None).unwrap(),
            "Read".into(),
        )
        .unwrap(),
    );
    let Memory = Arc::new(Memory::default());
    let Call = ToolCall {
        Id: "Effect".into(),
        Name: "Laboratory.Vector.Encode".into(),
        Arguments: json!({"Text":"x"}),
    };
    let First = {
        let Tools = Tools.clone();
        let Memory = Memory.clone();
        let Call = Call.clone();
        tokio::spawn(async move {
            Tools
                .Invoke(&Context("First"), &Call, Memory.as_ref())
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while Memory.Events.lock().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let ReadContext = Context("Read");
    let Read = {
        let Tools = Tools.clone();
        let Memory = Memory.clone();
        let TaskContext = ReadContext.clone();
        tokio::spawn(async move {
            Tools
                .Invoke(
                    &TaskContext,
                    &ToolCall {
                        Id: "Read".into(),
                        Name: "Read".into(),
                        Arguments: json!({"Path":"effects"}),
                    },
                    Memory.as_ref(),
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!Read.is_finished());
    ReadContext.Control.Cancel.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), Read)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let mut Second = Context("Second");
    Second.WorkspaceId = "alias".into();
    let Second = Tools.Invoke(&Second, &Call, Memory.as_ref()).await.unwrap();
    First.await.unwrap().unwrap();
    assert_eq!(Second.Content["SessionId"], "Second");
    assert_eq!(
        std::fs::read_to_string(Directory.path().join("effects")).unwrap(),
        "First\nSecond\n"
    );
}

#[tokio::test]
async fn WorkerDiagnosticsBeyondAnyBufferAreDiscardedWithoutEndingTheWorker() {
    let Directory = tempfile::tempdir().unwrap();
    let mut Config = Configuration("vector-fixture");
    Config.Directory = Directory.path().to_path_buf();
    Config.ArtifactMediaType = None;
    let Capability = ArmillaryServerPorts::StableJson::ToVec(&Config.Capability).unwrap();
    std::fs::write(Directory.path().join("capability.json"), &Capability).unwrap();
    // Four megabytes of diagnostics before the result: far beyond a pipe buffer.
    let Script = r#"import json, pathlib, sys
cap=json.loads(pathlib.Path('capability.json').read_text())
def reply(i,r): print(json.dumps({'ProtocolVersion':'1.0','Id':i,'Result':r}),flush=True)
for line in sys.stdin:
 q=json.loads(line);i=q['Id'];method=q['Method']
 if method=='Hello':reply(i,{'ProtocolVersion':'1.0'})
 elif method=='Describe':reply(i,{'Capabilities':[cap]})
 elif method=='Invoke':
  for _ in range(64):
   sys.stderr.write('d'*65536);sys.stderr.flush()
  reply(i,{'Vector':[1,2,3],'SessionId':q['Params']['Context']['SessionId'],'CredentialInherited':False})
"#;
    std::fs::write(Directory.path().join("worker.py"), Script).unwrap();
    Config.Files = BTreeMap::from([
        ("worker.py".into(), Digest(Script.as_bytes())),
        ("capability.json".into(), Digest(&Capability)),
    ]);
    let Memory = Memory::default();
    let Result = Workers::New(vec![Config], None)
        .unwrap()
        .Invoke(
            &Context("verbose"),
            &Anywhere(),
            &ToolCall {
                Id: "verbose".into(),
                Name: "Laboratory.Vector.Encode".into(),
                Arguments: json!({"Text":"x"}),
            },
            &Memory,
        )
        .await
        .unwrap();
    assert_eq!(Result.Content["SessionId"], "verbose");
}
