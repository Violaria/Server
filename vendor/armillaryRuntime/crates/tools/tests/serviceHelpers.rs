use armillaryCore::{Control, SessionContext, digest};
use armillaryProtocol::{SideEffect, ToolCall};
use armillaryTools::{
    Executable,
    mcp::{Mcp, McpBinding, McpConfig, McpTransport},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
fn context(session: &str) -> SessionContext {
    SessionContext{worktreeId: None,modelTools: Default::default(), gatewaySelection: None,modelControls: None,
sessionId:session.into(),runId:format!("run-{session}"),workspaceId:"a".into(),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
        "recipe":{"id":"recipe","revision":1,"modelBinding":{"id":"model","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"model","revision":1,"instance":{"id":"instance","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
        "instance":{"id":"instance","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
    })).unwrap()}
}
fn helpers(root: &Path, settings: Value) -> Mcp {
    let source = include_bytes!("../../../workers/service-helpers/server.py");
    std::fs::write(root.join("server.py"), source).unwrap();
    let config = serde_json::to_vec(&settings).unwrap();
    std::fs::write(root.join("helpers.json"), &config).unwrap();
    let output = std::process::Command::new("/usr/bin/python3")
        .args([
            "-c",
            "import json, server; print(json.dumps(server.DESCRIPTORS))",
        ])
        .current_dir(root)
        .output()
        .unwrap();
    assert!(output.status.success());
    let descriptors: Value = serde_json::from_slice(&output.stdout).unwrap();
    let program = PathBuf::from("/usr/bin/python3").canonicalize().unwrap();
    let tools = [
        ("time", "getCurrentTime"),
        ("host", "getServerStatus"),
        ("radio", "getRadioStatus"),
    ]
    .into_iter()
    .filter(|(key, _)| settings.get(key).is_some())
    .map(|(_, name)| McpBinding {
        name: name.into(),
        description: "Operator-owned service observation".into(),
        descriptor: descriptors[name].clone(),
        sideEffect: SideEffect::None,
    })
    .collect();
    Mcp::new(
        vec![McpConfig {
            id: "helpers".into(),
            protocolVersion: "2025-11-25".into(),
            transport: McpTransport::Stdio {
                program: Executable {
                    sha256: digest(&std::fs::read(&program).unwrap()),
                    path: program,
                },
                directory: root.into(),
                arguments: vec![
                    "-u".into(),
                    "server.py".into(),
                    root.join("helpers.json").to_str().unwrap().into(),
                ],
                files: BTreeMap::from([
                    ("server.py".into(), digest(source)),
                    ("helpers.json".into(), digest(&config)),
                ]),
                environment: BTreeMap::new(),
                secretEnvironment: BTreeMap::new(),
            },
            workspaces: vec!["a".into()],
            timeoutSeconds: 4,
            maxConnections: 2,
            tools,
            resources: false,
        }],
        BTreeMap::new(),
    )
    .unwrap()
}
async fn invoke(mcp: &Mcp, name: &str) -> Value {
    let result = mcp
        .invoke(
            &context("helpers"),
            &ToolCall {
                id: name.into(),
                name: name.into(),
                arguments: json!({}),
            },
        )
        .await
        .unwrap();
    assert!(!result.isError, "{}", result.content);
    result.content["structuredContent"].clone()
}
#[tokio::test]
async fn migratedTimeHostAndRadioAreConfiguredStructuredAndIndependentOfLetta() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/station", listener.local_addr().unwrap());
    let radio = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        let mut used = 0;
        while !request[..used].windows(4).any(|value| value == b"\r\n\r\n") {
            assert!(used < request.len());
            let count = stream.read(&mut request[used..]).await.unwrap();
            assert!(count > 0);
            used += count;
        }
        let body=json!({"is_online":true,"listeners":{"total":7},"now_playing":{"song":{"text":"星月"},"playlist":"night","is_request":false},"playing_next":{"song":{"text":"Luna"}}}).to_string();
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    });
    let program = Path::new("/usr/bin/printf");
    let settings = json!({"time":{"timezone":"Asia/Shanghai"},"host":{"timeoutSeconds":1,"maxOutputBytes":256,"commands":[{"name":"status","program":program,"sha256":digest(&std::fs::read(program).unwrap()),"arguments":["bounded status"]}]},"radio":{"endpoint":endpoint,"timeoutSeconds":1}});
    let mcp = helpers(root.path(), settings);
    assert_eq!(mcp.probe("helpers").await.unwrap().tools.len(), 3);
    let time = invoke(&mcp, "getCurrentTime").await;
    assert_eq!(time["timezone"], "Asia/Shanghai");
    assert!(time["time"].as_str().unwrap().ends_with("+08:00"));
    let host = invoke(&mcp, "getServerStatus").await;
    assert_eq!(host["observations"][0]["output"], "bounded status");
    assert_eq!(host["observations"][0]["status"], "ok");
    let status = invoke(&mcp, "getRadioStatus").await;
    assert_eq!(status["nowPlaying"], "星月");
    assert_eq!(status["nextSong"], "Luna");
    assert_eq!(status["listeners"], 7);
    radio.await.unwrap();
    mcp.shutdown().await;
}
#[tokio::test]
async fn migratedStatusRejectsChangedProgramAndBoundsOutputAndTimeout() {
    let root = tempfile::tempdir().unwrap();
    let program = Path::new("/usr/bin/python3").canonicalize().unwrap();
    let sha = digest(&std::fs::read(&program).unwrap());
    let mcp = helpers(
        root.path(),
        json!({"host":{"timeoutSeconds":1,"maxOutputBytes":256,"commands":[{"name":"changed","program":program,"sha256":"0".repeat(64),"arguments":["-c","print('not allowed')"]},{"name":"large","program":program,"sha256":sha,"arguments":["-c","print('x'*10000)"]},{"name":"slow","program":program,"sha256":sha,"arguments":["-c","import time; time.sleep(10)"]}]}}),
    );
    let result = invoke(&mcp, "getServerStatus").await;
    for observation in result["observations"].as_array().unwrap() {
        assert_eq!(observation["status"], "unavailable");
        assert!(
            !observation["output"]
                .as_str()
                .unwrap()
                .contains(root.path().to_str().unwrap())
        );
    }
    mcp.shutdown().await;
}
