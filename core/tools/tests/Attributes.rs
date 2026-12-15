//! What the workspace tool host declares for each tool it owns.
use ArmillaryProtocol::{SideEffect, ToolApprovalKind, ToolAttributes, ToolScope};
use ArmillaryServerPorts::{Digest, ToolAttributeRules, ToolHost};
use ArmillaryTools::{
    Executable, ExecutionConfig,
    Mcp::{Mcp, McpBinding, McpConfig, McpTransport},
    Tools, WorkerConfig, Workers,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

fn Executable(Path: &str) -> Executable {
    let Path = PathBuf::from(Path).canonicalize().unwrap();
    Executable {
        Sha256: Digest(&std::fs::read(&Path).unwrap()),
        Path,
    }
}
fn Worker(Id: &str, Effect: SideEffect) -> WorkerConfig {
    let Root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../workers/vector-fixture")
        .canonicalize()
        .unwrap();
    let mut Capability: ArmillaryProtocol::CapabilityDefinition =
        serde_json::from_slice(&std::fs::read(Root.join("capability.json")).unwrap()).unwrap();
    Capability.Id = Id.into();
    Capability.SideEffect = Effect;
    WorkerConfig {
        Id: Id.into(),
        Program: Executable("/usr/bin/python3").Path,
        Arguments: vec!["-u".into(), "worker.py".into()],
        TimeoutSeconds: 2,
        Description: Id.into(),
        Capability,
        ArtifactMediaType: None,
        Isolation: ArmillaryTools::WorkerIsolation::Process {},
        Files: ["worker.py", "capability.json"]
            .into_iter()
            .map(|File| {
                (
                    File.to_string(),
                    Digest(&std::fs::read(Root.join(File)).unwrap()),
                )
            })
            .collect(),
        Directory: Root,
    }
}
fn Mcp(Root: &Path) -> Mcp {
    let Code = include_bytes!("fixtures/mcp.py");
    std::fs::write(Root.join("mcp.py"), Code).unwrap();
    let Binding = |Name: &str, SideEffect| McpBinding {
        Name: Name.into(),
        Description: "Operator-owned echo".into(),
        Descriptor: json!({"name":"echo","description":"remote","inputSchema":{"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false},"outputSchema":{"type":"object"}}),
        SideEffect,
    };
    Mcp::New(
        vec![McpConfig {
            Id: "local".into(),
            ProtocolVersion: "2025-11-25".into(),
            Transport: McpTransport::Stdio {
                Program: Executable("/usr/bin/python3"),
                Directory: Root.to_owned(),
                Arguments: vec!["-u".into(), "mcp.py".into(), "normal".into()],
                Files: BTreeMap::from([("mcp.py".into(), Digest(Code))]),
                Environment: BTreeMap::new(),
                SecretEnvironment: BTreeMap::new(),
            },
            Workspaces: vec!["a".into()],
            TimeoutSeconds: 1,
            MaxConnections: 1,
            Resources: false,
            Tools: vec![
                Binding("Local.Read", SideEffect::None),
                Binding("Local.Write", SideEffect::Reconcile),
            ],
        }],
        BTreeMap::new(),
    )
    .unwrap()
}
fn Tools(Root: &Path) -> Tools {
    let Descriptions = ["InspectFile", "Write", "Edit", "Glob", "Grep"]
        .into_iter()
        .map(|Name| (Name.to_string(), format!("{Name} description")))
        .collect();
    Tools::New(
        BTreeMap::new(),
        Workers::New(
            vec![
                Worker("Laboratory.Read", SideEffect::None),
                Worker("Laboratory.Write", SideEffect::Idempotent),
            ],
            None,
        )
        .unwrap(),
        "Read text".into(),
    )
    .unwrap()
    .WithFileTools(Descriptions)
    .unwrap()
    .WithExecution(Some(ExecutionConfig {
        Driver: "Bubblewrap".into(),
        Launcher: Executable("/usr/bin/bwrap"),
        Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
        Description: "Execute approved commands".into(),
        TimeoutSeconds: 3,
        OutputLimitBytes: 4096,
    }))
    .unwrap()
    .WithMcp(Arc::new(Mcp(Root)))
    .unwrap()
}
fn Declared(Key: &str, Approval: ToolApprovalKind) -> ToolAttributes {
    ArmillaryServerPorts::ToolAttributePolicy::Declared(Key, Approval, ToolScope::Both)
}
/// A worker tool declared `process`: plain worker attributes that say so.
fn ProcessWorker(Approval: ToolApprovalKind) -> ToolAttributes {
    ToolAttributes {
        Isolation: Some(ArmillaryProtocol::ToolIsolation::Process),
        ..Declared("Worker", Approval)
    }
}
fn Attributes(Tools: &Tools, Name: &str) -> ToolAttributes {
    Tools
        .Describe()
        .into_iter()
        .find(|Spec| Spec.Name == Name)
        .expect("Configured tool is described")
        .Attributes
}
#[test]
fn EveryBuiltInToolDeclaresItsAttributes() {
    let Root = tempfile::tempdir().unwrap();
    let Tools = Tools(Root.path());
    let Command = ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
        "Command",
        "Permission.ExecApproval",
        ToolScope::Both,
    );
    for (Name, Expected) in [
        ("Read", Declared("File.Read", ToolApprovalKind::Never)),
        ("Glob", Declared("File.Glob", ToolApprovalKind::Never)),
        ("Grep", Declared("File.Grep", ToolApprovalKind::Never)),
        (
            "InspectFile",
            Declared("File.Inspect", ToolApprovalKind::Never),
        ),
        ("Write", Declared("File.Write", ToolApprovalKind::Effect)),
        ("Edit", Declared("File.Edit", ToolApprovalKind::Effect)),
        ("Exec", Command),
        ("Local.Read", Declared("Mcp", ToolApprovalKind::Never)),
        ("Local.Write", Declared("Mcp", ToolApprovalKind::Effect)),
        ("Laboratory.Read", ProcessWorker(ToolApprovalKind::Never)),
        ("Laboratory.Write", ProcessWorker(ToolApprovalKind::Effect)),
    ] {
        let Actual = Attributes(&Tools, Name);
        assert_eq!(Actual, Expected, "{Name}");
        assert!(!Actual.Capture && !Actual.SelfRecorded, "{Name}");
    }
    for Spec in Tools.Describe() {
        ArmillaryProtocol::ValidateDocument("ToolDefinition", &json!(Spec)).unwrap();
        assert_ne!(
            Spec.Attributes,
            ArmillaryServerPorts::ToolAttributePolicy::Plain(&Spec.Name)
        );
    }
    assert_eq!(
        Attributes(&Tools, "Exec")
            .RequireApproval("Exec", &[])
            .unwrap_err()
            .Code,
        "Permission.ExecApproval"
    );
    assert!(!Tools.Describe().iter().any(|Spec| Spec.Name == "Unknown"));
}
#[test]
fn UnconfiguredToolsCannotAdvertiseExecutionAuthority() {
    let Tools = Tools::New(BTreeMap::new(), Workers::default(), "Read text".into()).unwrap();
    for Name in ["Write", "Grep", "InspectFile", "Exec"] {
        assert!(!Tools.Describe().iter().any(|Spec| Spec.Name == Name));
    }
    assert_eq!(Attributes(&Tools, "Read").DisplayKey, "File.Read");
}
