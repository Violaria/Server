//! Capability workers in their sandbox: what they can reach and what the Host refuses.
use ArmillaryCore::{Control, Digest, EventSink, Result, SessionContext};
use ArmillaryProtocol::{SideEffect, ToolCall, ToolIsolation};
use ArmillaryTools::{
    Executable, WorkerConfig, WorkerIsolation, WorkerSandbox, Workers, Workspace, WorkspaceAccess,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Silent;
#[async_trait]
impl EventSink for Silent {
    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}

/// Runs each listed operation and reports what happened, with its context and environment.
const Probe: &str = r#"
import json, os, socket, sys
def run(op):
    try:
        if op['op'] == 'read':
            with open(op['path']) as f:
                return {'ok': True, 'text': f.read()}
        if op['op'] == 'write':
            with open(op['path'], 'w') as f:
                f.write('written\n')
            return {'ok': True}
        if op['op'] == 'list':
            return {'ok': True, 'entries': sorted(os.listdir(op['path']))}
        if op['op'] == 'connect':
            with socket.create_connection(('127.0.0.1', op['port']), timeout=2):
                return {'ok': True}
        if op['op'] == 'open':
            os.close(os.open(op['path'], os.O_RDWR))
            return {'ok': True}
    except Exception as error:
        return {'ok': False, 'error': type(error).__name__}
for line in sys.stdin:
    request = json.loads(line)
    key, method = request['id'], request['method']
    if method == 'hello':
        result = {'protocolVersion': '1.0'}
    elif method == 'describe':
        with open('capability.json') as f:
            result = {'capabilities': [json.load(f)]}
    else:
        params = request['params']
        result = {'results': [run(op) for op in params['input']['ops']], 'context': params['context'],
                  'environment': sorted(os.environ), 'cwd': os.getcwd()}
    print(json.dumps({'protocolVersion': '1.0', 'id': key, 'result': result}), flush=True)
"#;

fn Pinned(Path: &str) -> Executable {
    Executable {
        Path: Path.into(),
        Sha256: Digest(&std::fs::read(Path).unwrap()),
    }
}

struct Fixture {
    /// The worker's code.
    Code: tempfile::TempDir,
    /// Stands for the Host data directory; outside /tmp, so the sandbox's private
    /// /tmp cannot be what hides it.
    Data: tempfile::TempDir,
    Workspace: tempfile::TempDir,
    Models: tempfile::TempDir,
}
impl Fixture {
    fn New() -> Self {
        let Target = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let Fixture = Self {
            Code: tempfile::tempdir().unwrap(),
            Data: tempfile::tempdir_in(Target).unwrap(),
            Workspace: tempfile::tempdir_in(Target).unwrap(),
            Models: tempfile::tempdir_in(Target).unwrap(),
        };
        std::fs::write(Fixture.Code.path().join("worker.py"), Probe).unwrap();
        std::fs::write(Fixture.Data.path().join("armillarium.sqlite3"), "data").unwrap();
        std::fs::write(Fixture.Workspace.path().join("notes.txt"), "notes\n").unwrap();
        std::fs::write(Fixture.Models.path().join("weights"), "weights\n").unwrap();
        Fixture
    }
    fn Sandbox(&self) -> WorkerSandbox {
        WorkerSandbox {
            Launcher: Pinned("/usr/bin/bwrap"),
            Protected: vec![self.Data.path().into(), self.Workspace.path().into()],
        }
    }
    fn Config(&self, Effect: SideEffect, Isolation: WorkerIsolation) -> WorkerConfig {
        let Capability = json!({
            "Id":"Laboratory.Probe","Version":"1","InputSchema":{"type":"object"},
            "OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},
            "Streaming":false,"SideEffect":Effect,"Revision":1
        });
        let Manifest = serde_json::to_vec(&Capability).unwrap();
        std::fs::write(self.Code.path().join("capability.json"), &Manifest).unwrap();
        WorkerConfig {
            Id: "Probe".into(),
            Program: "/usr/bin/python3".into(),
            Arguments: vec!["-u".into(), "worker.py".into()],
            Directory: self.Code.path().into(),
            TimeoutSeconds: 20,
            Description: "Probe".into(),
            Capability: serde_json::from_value(Capability).unwrap(),
            ArtifactMediaType: None,
            Files: [
                ("worker.py".to_string(), Digest(Probe.as_bytes())),
                ("capability.json".to_string(), Digest(&Manifest)),
            ]
            .into(),
            Isolation,
        }
    }
    fn Workers(&self, Effect: SideEffect, Isolation: WorkerIsolation) -> Result<Workers> {
        Workers::New(vec![self.Config(Effect, Isolation)], Some(self.Sandbox()))
    }
    async fn Probe(&self, Workers: &Workers, Workspace: &Workspace, Ops: Value) -> Value {
        let Result = Workers
            .Invoke(
                &Context(),
                Workspace,
                &ToolCall {
                    Id: "Probe".into(),
                    Name: "Laboratory.Probe".into(),
                    Arguments: json!({ "ops": Ops }),
                },
                &Silent,
            )
            .await
            .unwrap();
        Result.Content
    }
    fn Workspace(&self) -> Workspace {
        Workspace::Open(self.Workspace.path()).unwrap()
    }
}

fn Sandbox(
    Network: bool,
    Workspace: WorkspaceAccess,
    ReadOnly: Vec<PathBuf>,
    Devices: Vec<PathBuf>,
) -> WorkerIsolation {
    WorkerIsolation::Sandbox {
        Network,
        Workspace,
        ReadOnly,
        Devices,
    }
}

fn Context() -> SessionContext {
    SessionContext{WorktreeId: None,ModelTools: Default::default(), GatewaySelection: None,ModelControls: None,
SessionId:"s".into(),RunId:"r".into(),WorkspaceId:"work".into(),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
        "Recipe":{"Id":"Recipe","Revision":1,"ModelBinding":{"Id":"Model","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"Model","Revision":1,"Instance":{"Id":"Instance","Revision":1},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
        "Instance":{"Id":"Instance","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
    })).unwrap()}
}

fn Oks(Content: &Value) -> Vec<bool> {
    Content["Results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Result| Result["ok"].as_bool().unwrap())
        .collect()
}

#[tokio::test]
async fn ASandboxedWorkerReachesOnlyWhatItIsGranted() {
    let Fixture = Fixture::New();
    let Listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let Port = Listener.local_addr().unwrap().port();
    let Home = std::env::var("HOME").unwrap();
    let Data = Fixture.Data.path().join("armillarium.sqlite3");
    let WorkspaceFile = Fixture.Workspace.path().join("notes.txt");
    let Weights = Fixture.Models.path().join("weights");
    let Probes = json!([
        {"op":"Read","Path":Data},
        {"op":"List","Path":Home},
        {"op":"Read","Path":WorkspaceFile},
        {"op":"Read","Path":"/workspace/notes.txt"},
        {"op":"connect","port":Port},
        {"op":"Read","Path":Weights},
        {"op":"write","Path":Fixture.Models.path().join("changed")},
        {"op":"Open","Path":"/dev/fuse"},
        {"op":"write","Path":Fixture.Code.path().join("changed")},
        {"op":"write","Path":"/tmp/scratch"},
    ]);

    // Nothing granted: only the system, its own code and a private /tmp.
    let Bare = Fixture
        .Workers(
            SideEffect::None,
            Sandbox(false, WorkspaceAccess::None, vec![], vec![]),
        )
        .unwrap();
    let Content = Fixture
        .Probe(&Bare, &Fixture.Workspace(), Probes.clone())
        .await;
    assert_eq!(
        Oks(&Content),
        [
            false, false, false, false, false, false, false, false, false, true
        ],
        "{Content}"
    );
    assert!(Content["Context"].get("Workspace").is_none(), "{Content}");
    // bubblewrap sets PWD for the working directory.
    assert_eq!(
        Content["Environment"],
        json!(["HOME", "LANG", "PATH", "PWD"])
    );
    assert_eq!(
        Content["Cwd"],
        json!(Fixture.Code.path().canonicalize().unwrap())
    );

    // Network, a read-only model directory, a device and the workspace read-only.
    let Granted = Fixture
        .Workers(
            SideEffect::None,
            Sandbox(
                true,
                WorkspaceAccess::Read,
                vec![Fixture.Models.path().into()],
                vec!["/dev/fuse".into()],
            ),
        )
        .unwrap();
    let Content = Fixture
        .Probe(&Granted, &Fixture.Workspace(), Probes.clone())
        .await;
    assert_eq!(
        Oks(&Content),
        [
            false, false, false, true, true, true, false, true, false, true
        ],
        "{Content}"
    );
    assert_eq!(Content["Context"]["Workspace"], "/workspace");
    let Read = Fixture
        .Probe(
            &Granted,
            &Fixture.Workspace(),
            json!([{"op":"write","Path":"/workspace/new.txt"}]),
        )
        .await;
    assert_eq!(Oks(&Read), [false]);
    assert!(!Fixture.Workspace.path().join("new.txt").exists());
    drop(Listener);
}

#[tokio::test]
async fn AWorkerGrantedWriteChangesTheDirectoryItIsGiven() {
    let Fixture = Fixture::New();
    let Workers = Fixture
        .Workers(
            SideEffect::Idempotent,
            Sandbox(false, WorkspaceAccess::Write, vec![], vec![]),
        )
        .unwrap();
    // A worktree Session gives its worktree, not the base workspace.
    let Worktree = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let Content = Fixture
        .Probe(
            &Workers,
            &Workspace::Open(Worktree.path()).unwrap(),
            json!([{"op":"write","Path":"/workspace/out.txt"},{"op":"List","Path":"/workspace"}]),
        )
        .await;
    assert_eq!(Oks(&Content), [true, true], "{Content}");
    assert_eq!(Content["Results"][1]["Entries"], json!(["out.txt"]));
    assert!(Worktree.path().join("out.txt").exists());
    assert!(!Fixture.Workspace.path().join("out.txt").exists());
}

#[tokio::test]
async fn ProcessWorkersKeepTheHostsReachAndSaySo() {
    let Fixture = Fixture::New();
    let Workers = Fixture
        .Workers(SideEffect::None, WorkerIsolation::Process {})
        .unwrap();
    let Data = Fixture.Data.path().join("armillarium.sqlite3");
    let Content = Fixture
        .Probe(
            &Workers,
            &Fixture.Workspace(),
            json!([{"op":"Read","Path":Data}]),
        )
        .await;
    assert_eq!(Oks(&Content), [true]);
    assert!(Content["Context"].get("Workspace").is_none());
    assert_eq!(
        Workers.Describe()[0].Attributes.Isolation,
        Some(ToolIsolation::Process)
    );
    let Sandboxed = Fixture
        .Workers(
            SideEffect::None,
            Sandbox(false, WorkspaceAccess::None, vec![], vec![]),
        )
        .unwrap();
    assert_eq!(
        Sandboxed.Describe()[0].Attributes.Isolation,
        Some(ToolIsolation::Sandbox)
    );
    // Isolation is part of the pinned implementation.
    assert_ne!(
        Workers.Describe()[0].ImplementationDigest,
        Sandboxed.Describe()[0].ImplementationDigest
    );
}

#[test]
fn TheHostRefusesWorkerConfigurationsThatWouldExposeItsDataOrCannotRun() {
    let Fixture = Fixture::New();
    let Refused = |Config: WorkerConfig, Sandbox: Option<WorkerSandbox>| {
        let Fault = Workers::New(vec![Config], Sandbox).err().unwrap();
        assert_eq!(Fault.Code, "Worker.Config", "{}", Fault.Message);
        Fault.Params["field"].as_str().unwrap().to_string()
    };
    let Empty = || Sandbox(false, WorkspaceAccess::None, vec![], vec![]);
    // Without execution there is no pinned launcher.
    assert_eq!(
        Refused(Fixture.Config(SideEffect::None, Empty()), None),
        "isolation"
    );
    // Read-only paths containing, or inside, the Host's data or a workspace.
    for Path in [
        Fixture.Data.path().parent().unwrap().to_path_buf(),
        Fixture.Data.path().into(),
        Fixture.Workspace.path().join("."),
    ] {
        let Isolation = Sandbox(false, WorkspaceAccess::None, vec![Path], vec![]);
        assert_eq!(
            Refused(
                Fixture.Config(SideEffect::None, Isolation),
                Some(Fixture.Sandbox())
            ),
            "Isolation.ReadOnly"
        );
    }
    // A worker directory inside a workspace.
    let mut Inside = Fixture.Config(SideEffect::None, Empty());
    Inside.Directory = Fixture.Workspace.path().into();
    Inside.Files = [("notes.txt".to_string(), Digest(b"notes\n"))].into();
    assert_eq!(Refused(Inside, Some(Fixture.Sandbox())), "directory");
    // Devices must be character devices under /dev.
    for Device in ["/etc/hostname", "/dev/shm"] {
        let Isolation = Sandbox(false, WorkspaceAccess::None, vec![], vec![Device.into()]);
        assert_eq!(
            Refused(
                Fixture.Config(SideEffect::None, Isolation),
                Some(Fixture.Sandbox())
            ),
            "Isolation.Devices"
        );
    }
    // A program the sandbox cannot see.
    let mut Hidden = Fixture.Config(SideEffect::None, Empty());
    let Program = Fixture.Models.path().join("python");
    std::fs::copy("/usr/bin/python3", &Program).unwrap();
    Hidden.Program = Program;
    assert_eq!(Refused(Hidden, Some(Fixture.Sandbox())), "program");
    // Writing to the workspace needs a capability with a side effect.
    let Write = Sandbox(false, WorkspaceAccess::Write, vec![], vec![]);
    assert_eq!(
        Refused(
            Fixture.Config(SideEffect::None, Write),
            Some(Fixture.Sandbox())
        ),
        "Isolation.Workspace"
    );
    // Isolation must be stated.
    let mut Stated = serde_json::to_value(Fixture.Config(SideEffect::None, Empty())).unwrap();
    Stated.as_object_mut().unwrap().remove("Isolation");
    assert!(serde_json::from_value::<WorkerConfig>(Stated.clone()).is_err());
    Stated["Isolation"] = json!({"Kind":"Sandbox","Network":true,"ReadOnly":[],"extra":1});
    assert!(serde_json::from_value::<WorkerConfig>(Stated).is_err());
}
