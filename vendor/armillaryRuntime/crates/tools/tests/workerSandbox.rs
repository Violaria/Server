//! Capability workers in their sandbox: what they can reach and what the Host refuses.
use armillaryCore::{Control, EventSink, Result, SessionContext, digest};
use armillaryProtocol::{SideEffect, ToolCall, ToolIsolation};
use armillaryTools::{
    Executable, WorkerConfig, WorkerIsolation, WorkerSandbox, Workers, Workspace, WorkspaceAccess,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Silent;
#[async_trait]
impl EventSink for Silent {
    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}

/// Runs each listed operation and reports what happened, with its context and environment.
const PROBE: &str = r#"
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

fn pinned(path: &str) -> Executable {
    Executable {
        path: path.into(),
        sha256: digest(&std::fs::read(path).unwrap()),
    }
}

struct Fixture {
    /// The worker's code.
    code: tempfile::TempDir,
    /// Stands for the Host data directory; outside /tmp, so the sandbox's private
    /// /tmp cannot be what hides it.
    data: tempfile::TempDir,
    workspace: tempfile::TempDir,
    models: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let target = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let fixture = Self {
            code: tempfile::tempdir().unwrap(),
            data: tempfile::tempdir_in(target).unwrap(),
            workspace: tempfile::tempdir_in(target).unwrap(),
            models: tempfile::tempdir_in(target).unwrap(),
        };
        std::fs::write(fixture.code.path().join("worker.py"), PROBE).unwrap();
        std::fs::write(fixture.data.path().join("armillarium.sqlite3"), "data").unwrap();
        std::fs::write(fixture.workspace.path().join("notes.txt"), "notes\n").unwrap();
        std::fs::write(fixture.models.path().join("weights"), "weights\n").unwrap();
        fixture
    }
    fn sandbox(&self) -> WorkerSandbox {
        WorkerSandbox {
            launcher: pinned("/usr/bin/bwrap"),
            protected: vec![self.data.path().into(), self.workspace.path().into()],
        }
    }
    fn config(&self, effect: SideEffect, isolation: WorkerIsolation) -> WorkerConfig {
        let capability = json!({
            "id":"laboratory.probe","version":"1","inputSchema":{"type":"object"},
            "outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},
            "streaming":false,"sideEffect":effect,"revision":1
        });
        let manifest = serde_json::to_vec(&capability).unwrap();
        std::fs::write(self.code.path().join("capability.json"), &manifest).unwrap();
        WorkerConfig {
            id: "probe".into(),
            program: "/usr/bin/python3".into(),
            arguments: vec!["-u".into(), "worker.py".into()],
            directory: self.code.path().into(),
            timeoutSeconds: 20,
            description: "Probe".into(),
            capability: serde_json::from_value(capability).unwrap(),
            artifactMediaType: None,
            files: [
                ("worker.py".to_string(), digest(PROBE.as_bytes())),
                ("capability.json".to_string(), digest(&manifest)),
            ]
            .into(),
            isolation,
        }
    }
    fn workers(&self, effect: SideEffect, isolation: WorkerIsolation) -> Result<Workers> {
        Workers::new(vec![self.config(effect, isolation)], Some(self.sandbox()))
    }
    async fn probe(&self, workers: &Workers, workspace: &Workspace, ops: Value) -> Value {
        let result = workers
            .invoke(
                &context(),
                workspace,
                &ToolCall {
                    id: "probe".into(),
                    name: "laboratory.probe".into(),
                    arguments: json!({ "ops": ops }),
                },
                &Silent,
            )
            .await
            .unwrap();
        result.content
    }
    fn workspace(&self) -> Workspace {
        Workspace::open(self.workspace.path()).unwrap()
    }
}

fn sandbox(
    network: bool,
    workspace: WorkspaceAccess,
    readOnly: Vec<PathBuf>,
    devices: Vec<PathBuf>,
) -> WorkerIsolation {
    WorkerIsolation::Sandbox {
        network,
        workspace,
        readOnly,
        devices,
    }
}

fn context() -> SessionContext {
    SessionContext{worktreeId: None,modelTools: Default::default(), gatewaySelection: None,modelControls: None,
sessionId:"s".into(),runId:"r".into(),workspaceId:"work".into(),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
        "recipe":{"id":"recipe","revision":1,"modelBinding":{"id":"model","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"model","revision":1,"instance":{"id":"instance","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
        "instance":{"id":"instance","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
    })).unwrap()}
}

fn oks(content: &Value) -> Vec<bool> {
    content["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|result| result["ok"].as_bool().unwrap())
        .collect()
}

#[tokio::test]
async fn aSandboxedWorkerReachesOnlyWhatItIsGranted() {
    let fixture = Fixture::new();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let home = std::env::var("HOME").unwrap();
    let data = fixture.data.path().join("armillarium.sqlite3");
    let workspaceFile = fixture.workspace.path().join("notes.txt");
    let weights = fixture.models.path().join("weights");
    let probes = json!([
        {"op":"read","path":data},
        {"op":"list","path":home},
        {"op":"read","path":workspaceFile},
        {"op":"read","path":"/workspace/notes.txt"},
        {"op":"connect","port":port},
        {"op":"read","path":weights},
        {"op":"write","path":fixture.models.path().join("changed")},
        {"op":"open","path":"/dev/fuse"},
        {"op":"write","path":fixture.code.path().join("changed")},
        {"op":"write","path":"/tmp/scratch"},
    ]);

    // Nothing granted: only the system, its own code and a private /tmp.
    let bare = fixture
        .workers(
            SideEffect::None,
            sandbox(false, WorkspaceAccess::None, vec![], vec![]),
        )
        .unwrap();
    let content = fixture
        .probe(&bare, &fixture.workspace(), probes.clone())
        .await;
    assert_eq!(
        oks(&content),
        [
            false, false, false, false, false, false, false, false, false, true
        ],
        "{content}"
    );
    assert!(content["context"].get("workspace").is_none(), "{content}");
    // bubblewrap sets PWD for the working directory.
    assert_eq!(
        content["environment"],
        json!(["HOME", "LANG", "PATH", "PWD"])
    );
    assert_eq!(
        content["cwd"],
        json!(fixture.code.path().canonicalize().unwrap())
    );

    // Network, a read-only model directory, a device and the workspace read-only.
    let granted = fixture
        .workers(
            SideEffect::None,
            sandbox(
                true,
                WorkspaceAccess::Read,
                vec![fixture.models.path().into()],
                vec!["/dev/fuse".into()],
            ),
        )
        .unwrap();
    let content = fixture
        .probe(&granted, &fixture.workspace(), probes.clone())
        .await;
    assert_eq!(
        oks(&content),
        [
            false, false, false, true, true, true, false, true, false, true
        ],
        "{content}"
    );
    assert_eq!(content["context"]["workspace"], "/workspace");
    let read = fixture
        .probe(
            &granted,
            &fixture.workspace(),
            json!([{"op":"write","path":"/workspace/new.txt"}]),
        )
        .await;
    assert_eq!(oks(&read), [false]);
    assert!(!fixture.workspace.path().join("new.txt").exists());
    drop(listener);
}

#[tokio::test]
async fn aWorkerGrantedWriteChangesTheDirectoryItIsGiven() {
    let fixture = Fixture::new();
    let workers = fixture
        .workers(
            SideEffect::Idempotent,
            sandbox(false, WorkspaceAccess::Write, vec![], vec![]),
        )
        .unwrap();
    // A worktree Session gives its worktree, not the base workspace.
    let worktree = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let content = fixture
        .probe(
            &workers,
            &Workspace::open(worktree.path()).unwrap(),
            json!([{"op":"write","path":"/workspace/out.txt"},{"op":"list","path":"/workspace"}]),
        )
        .await;
    assert_eq!(oks(&content), [true, true], "{content}");
    assert_eq!(content["results"][1]["entries"], json!(["out.txt"]));
    assert!(worktree.path().join("out.txt").exists());
    assert!(!fixture.workspace.path().join("out.txt").exists());
}

#[tokio::test]
async fn processWorkersKeepTheHostsReachAndSaySo() {
    let fixture = Fixture::new();
    let workers = fixture
        .workers(SideEffect::None, WorkerIsolation::Process {})
        .unwrap();
    let data = fixture.data.path().join("armillarium.sqlite3");
    let content = fixture
        .probe(
            &workers,
            &fixture.workspace(),
            json!([{"op":"read","path":data}]),
        )
        .await;
    assert_eq!(oks(&content), [true]);
    assert!(content["context"].get("workspace").is_none());
    assert_eq!(
        workers.describe()[0].attributes.isolation,
        Some(ToolIsolation::Process)
    );
    let sandboxed = fixture
        .workers(
            SideEffect::None,
            sandbox(false, WorkspaceAccess::None, vec![], vec![]),
        )
        .unwrap();
    assert_eq!(
        sandboxed.describe()[0].attributes.isolation,
        Some(ToolIsolation::Sandbox)
    );
    // Isolation is part of the pinned implementation.
    assert_ne!(
        workers.describe()[0].implementationDigest,
        sandboxed.describe()[0].implementationDigest
    );
}

#[test]
fn theHostRefusesWorkerConfigurationsThatWouldExposeItsDataOrCannotRun() {
    let fixture = Fixture::new();
    let refused = |config: WorkerConfig, sandbox: Option<WorkerSandbox>| {
        let fault = Workers::new(vec![config], sandbox).err().unwrap();
        assert_eq!(fault.code, "worker.config", "{}", fault.message);
        fault.params["field"].as_str().unwrap().to_string()
    };
    let none = || sandbox(false, WorkspaceAccess::None, vec![], vec![]);
    // Without execution there is no pinned launcher.
    assert_eq!(
        refused(fixture.config(SideEffect::None, none()), None),
        "isolation"
    );
    // Read-only paths containing, or inside, the Host's data or a workspace.
    for path in [
        fixture.data.path().parent().unwrap().to_path_buf(),
        fixture.data.path().into(),
        fixture.workspace.path().join("."),
    ] {
        let isolation = sandbox(false, WorkspaceAccess::None, vec![path], vec![]);
        assert_eq!(
            refused(
                fixture.config(SideEffect::None, isolation),
                Some(fixture.sandbox())
            ),
            "isolation.readOnly"
        );
    }
    // A worker directory inside a workspace.
    let mut inside = fixture.config(SideEffect::None, none());
    inside.directory = fixture.workspace.path().into();
    inside.files = [("notes.txt".to_string(), digest(b"notes\n"))].into();
    assert_eq!(refused(inside, Some(fixture.sandbox())), "directory");
    // Devices must be character devices under /dev.
    for device in ["/etc/hostname", "/dev/shm"] {
        let isolation = sandbox(false, WorkspaceAccess::None, vec![], vec![device.into()]);
        assert_eq!(
            refused(
                fixture.config(SideEffect::None, isolation),
                Some(fixture.sandbox())
            ),
            "isolation.devices"
        );
    }
    // A program the sandbox cannot see.
    let mut hidden = fixture.config(SideEffect::None, none());
    let program = fixture.models.path().join("python");
    std::fs::copy("/usr/bin/python3", &program).unwrap();
    hidden.program = program;
    assert_eq!(refused(hidden, Some(fixture.sandbox())), "program");
    // Writing to the workspace needs a capability with a side effect.
    let write = sandbox(false, WorkspaceAccess::Write, vec![], vec![]);
    assert_eq!(
        refused(
            fixture.config(SideEffect::None, write),
            Some(fixture.sandbox())
        ),
        "isolation.workspace"
    );
    // Isolation must be stated.
    let mut stated = serde_json::to_value(fixture.config(SideEffect::None, none())).unwrap();
    stated.as_object_mut().unwrap().remove("isolation");
    assert!(serde_json::from_value::<WorkerConfig>(stated.clone()).is_err());
    stated["isolation"] = json!({"kind":"sandbox","network":true,"readOnly":[],"extra":1});
    assert!(serde_json::from_value::<WorkerConfig>(stated).is_err());
}
