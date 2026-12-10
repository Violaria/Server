//! What the workspace tool host declares for each tool it owns.
use ArmillaryCore::{ToolAttributeRules, ToolHost, digest};
use ArmillaryProtocol::{SideEffect, ToolApprovalKind, ToolAttributes, ToolScope};
use ArmillaryTools::{
    Executable, ExecutionConfig, Tools, WorkerConfig, Workers,
    Mcp::{Mcp, McpBinding, McpConfig, McpTransport},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

fn executable(path: &str) -> Executable {
    let path = PathBuf::from(path).canonicalize().unwrap();
    Executable {
        sha256: digest(&std::fs::read(&path).unwrap()),
        path,
    }
}
fn worker(id: &str, effect: SideEffect) -> WorkerConfig {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../workers/vector-fixture")
        .canonicalize()
        .unwrap();
    let mut capability: ArmillaryProtocol::CapabilityDefinition =
        serde_json::from_slice(&std::fs::read(root.join("capability.json")).unwrap()).unwrap();
    capability.id = id.into();
    capability.sideEffect = effect;
    WorkerConfig {
        id: id.into(),
        program: executable("/usr/bin/python3").path,
        arguments: vec!["-u".into(), "worker.py".into()],
        timeoutSeconds: 2,
        description: id.into(),
        capability,
        artifactMediaType: None,
        isolation: ArmillaryTools::WorkerIsolation::Process {},
        files: ["worker.py", "capability.json"]
            .into_iter()
            .map(|file| {
                (
                    file.to_string(),
                    digest(&std::fs::read(root.join(file)).unwrap()),
                )
            })
            .collect(),
        directory: root,
    }
}
fn mcp(root: &Path) -> Mcp {
    let code = include_bytes!("fixtures/mcp.py");
    std::fs::write(root.join("mcp.py"), code).unwrap();
    let binding = |name: &str, sideEffect| McpBinding {
        name: name.into(),
        description: "Operator-owned echo".into(),
        descriptor: json!({"name":"echo","description":"remote","inputSchema":{"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false},"outputSchema":{"type":"object"}}),
        sideEffect,
    };
    Mcp::new(
        vec![McpConfig {
            id: "local".into(),
            protocolVersion: "2025-11-25".into(),
            transport: McpTransport::Stdio {
                program: executable("/usr/bin/python3"),
                directory: root.to_owned(),
                arguments: vec!["-u".into(), "mcp.py".into(), "normal".into()],
                files: BTreeMap::from([("mcp.py".into(), digest(code))]),
                environment: BTreeMap::new(),
                secretEnvironment: BTreeMap::new(),
            },
            workspaces: vec!["a".into()],
            timeoutSeconds: 1,
            maxConnections: 1,
            resources: false,
            tools: vec![
                binding("local.read", SideEffect::None),
                binding("local.write", SideEffect::Reconcile),
            ],
        }],
        BTreeMap::new(),
    )
    .unwrap()
}
fn tools(root: &Path) -> Tools {
    let descriptions = ["InspectFile", "Write", "Edit", "Glob", "Grep"]
        .into_iter()
        .map(|name| (name.to_string(), format!("{name} description")))
        .collect();
    Tools::new(
        BTreeMap::new(),
        Workers::new(
            vec![
                worker("laboratory.read", SideEffect::None),
                worker("laboratory.write", SideEffect::Idempotent),
            ],
            None,
        )
        .unwrap(),
        "Read text".into(),
    )
    .unwrap()
    .withFileTools(descriptions)
    .unwrap()
    .withExecution(Some(ExecutionConfig {
        driver: "bubblewrap".into(),
        launcher: executable("/usr/bin/bwrap"),
        programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
        description: "Execute approved commands".into(),
        timeoutSeconds: 3,
        outputLimitBytes: 4096,
    }))
    .unwrap()
    .withMcp(Arc::new(mcp(root)))
    .unwrap()
}
fn declared(key: &str, approval: ToolApprovalKind) -> ToolAttributes {
    ArmillaryCore::ToolAttributePolicy::declared(key, approval, ToolScope::Both)
}
/// A worker tool declared `process`: plain worker attributes that say so.
fn processWorker(approval: ToolApprovalKind) -> ToolAttributes {
    ToolAttributes {
        isolation: Some(ArmillaryProtocol::ToolIsolation::Process),
        ..declared("worker", approval)
    }
}
fn attributes(tools: &Tools, name: &str) -> ToolAttributes {
    tools
        .describe()
        .into_iter()
        .find(|spec| spec.name == name)
        .expect("Configured tool is described")
        .attributes
}
#[test]
fn everyBuiltInToolDeclaresItsAttributes() {
    let root = tempfile::tempdir().unwrap();
    let tools = tools(root.path());
    let command = ArmillaryCore::ToolAttributePolicy::alwaysApproved(
        "command",
        "permission.execApproval",
        ToolScope::Both,
    );
    for (name, expected) in [
        ("Read", declared("file.read", ToolApprovalKind::Never)),
        ("Glob", declared("file.glob", ToolApprovalKind::Never)),
        ("Grep", declared("file.grep", ToolApprovalKind::Never)),
        (
            "InspectFile",
            declared("file.inspect", ToolApprovalKind::Never),
        ),
        ("Write", declared("file.write", ToolApprovalKind::Effect)),
        ("Edit", declared("file.edit", ToolApprovalKind::Effect)),
        ("Exec", command),
        ("local.read", declared("mcp", ToolApprovalKind::Never)),
        ("local.write", declared("mcp", ToolApprovalKind::Effect)),
        ("laboratory.read", processWorker(ToolApprovalKind::Never)),
        ("laboratory.write", processWorker(ToolApprovalKind::Effect)),
    ] {
        let actual = attributes(&tools, name);
        assert_eq!(actual, expected, "{name}");
        assert!(actual.capture && !actual.selfRecorded, "{name}");
    }
    for spec in tools.describe() {
        ArmillaryProtocol::ValidateDocument("ToolDefinition", &json!(spec)).unwrap();
        assert_ne!(
            spec.attributes,
            ArmillaryCore::ToolAttributePolicy::plain(&spec.name)
        );
    }
    assert_eq!(
        attributes(&tools, "Exec")
            .requireApproval("Exec", &[])
            .unwrap_err()
            .code,
        "permission.execApproval"
    );
    assert!(!tools.describe().iter().any(|spec| spec.name == "Unknown"));
}
#[test]
fn unconfiguredToolsCannotAdvertiseExecutionAuthority() {
    let tools = Tools::new(BTreeMap::new(), Workers::default(), "Read text".into()).unwrap();
    for name in ["Write", "Grep", "InspectFile", "Exec"] {
        assert!(!tools.describe().iter().any(|spec| spec.name == name));
    }
    assert_eq!(attributes(&tools, "Read").displayKey, "file.read");
}
