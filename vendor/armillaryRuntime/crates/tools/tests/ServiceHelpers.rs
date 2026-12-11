use ArmillaryCore::{Control, Digest, SessionContext};
use ArmillaryProtocol::{SideEffect, ToolCall};
use ArmillaryTools::{
    Executable,
    Mcp::{Mcp, McpBinding, McpConfig, McpTransport},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
fn Context(Session: &str) -> SessionContext {
    SessionContext{WorktreeId: None,ModelTools: Default::default(), GatewaySelection: None,ModelControls: None,
SessionId:Session.into(),RunId:format!("run-{Session}"),WorkspaceId:"a".into(),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
        "Recipe":{"Id":"Recipe","Revision":1,"ModelBinding":{"Id":"Model","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"Model","Revision":1,"Instance":{"Id":"Instance","Revision":1},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
        "Instance":{"Id":"Instance","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
    })).unwrap()}
}
fn Helpers(Root: &Path, Settings: Value) -> Mcp {
    let Source = include_bytes!("../../../workers/service-helpers/server.py");
    std::fs::write(Root.join("server.py"), Source).unwrap();
    let Config = serde_json::to_vec(&Settings).unwrap();
    std::fs::write(Root.join("helpers.json"), &Config).unwrap();
    let Output = std::process::Command::new("/usr/bin/python3")
        .args([
            "-c",
            "import json, server; print(json.dumps(server.DESCRIPTORS))",
        ])
        .current_dir(Root)
        .output()
        .unwrap();
    assert!(Output.status.success());
    let Descriptors: Value = serde_json::from_slice(&Output.stdout).unwrap();
    let Program = PathBuf::from("/usr/bin/python3").canonicalize().unwrap();
    let Tools = [
        ("time", "getCurrentTime"),
        ("Host", "getServerStatus"),
        ("radio", "getRadioStatus"),
    ]
    .into_iter()
    .filter(|(Key, _)| Settings.get(Key).is_some())
    .map(|(_, Name)| McpBinding {
        Name: Name.into(),
        Description: "Operator-owned service observation".into(),
        Descriptor: Descriptors[Name].clone(),
        SideEffect: SideEffect::None,
    })
    .collect();
    Mcp::New(
        vec![McpConfig {
            Id: "helpers".into(),
            ProtocolVersion: "2025-11-25".into(),
            Transport: McpTransport::Stdio {
                Program: Executable {
                    Sha256: Digest(&std::fs::read(&Program).unwrap()),
                    Path: Program,
                },
                Directory: Root.into(),
                Arguments: vec![
                    "-u".into(),
                    "server.py".into(),
                    Root.join("helpers.json").to_str().unwrap().into(),
                ],
                Files: BTreeMap::from([
                    ("server.py".into(), Digest(Source)),
                    ("helpers.json".into(), Digest(&Config)),
                ]),
                Environment: BTreeMap::new(),
                SecretEnvironment: BTreeMap::new(),
            },
            Workspaces: vec!["a".into()],
            TimeoutSeconds: 4,
            MaxConnections: 2,
            Tools,
            Resources: false,
        }],
        BTreeMap::new(),
    )
    .unwrap()
}
async fn Invoke(Mcp: &Mcp, Name: &str) -> Value {
    let Result = Mcp
        .Invoke(
            &Context("helpers"),
            &ToolCall {
                Id: Name.into(),
                Name: Name.into(),
                Arguments: json!({}),
            },
        )
        .await
        .unwrap();
    assert!(!Result.IsError, "{}", Result.Content);
    Result.Content["structuredContent"].clone()
}
#[tokio::test]
async fn MigratedTimeHostAndRadioAreConfiguredStructuredAndIndependentOfLetta() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Root = tempfile::tempdir().unwrap();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}/station", Listener.local_addr().unwrap());
    let Radio = tokio::spawn(async move {
        let (mut Stream, _) = Listener.accept().await.unwrap();
        let mut Request = [0; 4096];
        let mut Used = 0;
        while !Request[..Used].windows(4).any(|Value| Value == b"\r\n\r\n") {
            assert!(Used < Request.len());
            let Count = Stream.read(&mut Request[Used..]).await.unwrap();
            assert!(Count > 0);
            Used += Count;
        }
        let Body=json!({"is_online":true,"listeners":{"total":7},"now_playing":{"song":{"text":"星月"},"playlist":"night","is_request":false},"playing_next":{"song":{"text":"Luna"}}}).to_string();
        Stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{Body}",Body.len()).as_bytes()).await.unwrap();
    });
    let Program = Path::new("/usr/bin/printf");
    let Settings = json!({"Time":{"Timezone":"Asia/Shanghai"},"Host":{"TimeoutSeconds":1,"MaxOutputBytes":256,"Commands":[{"Name":"status","Program":Program,"Sha256":Digest(&std::fs::read(Program).unwrap()),"Arguments":["bounded status"]}]},"radio":{"Endpoint":Endpoint,"TimeoutSeconds":1}});
    let Mcp = Helpers(Root.path(), Settings);
    assert_eq!(Mcp.Probe("helpers").await.unwrap().Tools.len(), 3);
    let Time = Invoke(&Mcp, "getCurrentTime").await;
    assert_eq!(Time["Timezone"], "Asia/Shanghai");
    assert!(Time["Time"].as_str().unwrap().ends_with("+08:00"));
    let Host = Invoke(&Mcp, "getServerStatus").await;
    assert_eq!(Host["observations"][0]["Output"], "bounded status");
    assert_eq!(Host["observations"][0]["Status"], "Ok");
    let Status = Invoke(&Mcp, "getRadioStatus").await;
    assert_eq!(Status["nowPlaying"], "星月");
    assert_eq!(Status["nextSong"], "Luna");
    assert_eq!(Status["listeners"], 7);
    Radio.await.unwrap();
    Mcp.Shutdown().await;
}
#[tokio::test]
async fn MigratedStatusRejectsChangedProgramAndBoundsOutputAndTimeout() {
    let Root = tempfile::tempdir().unwrap();
    let Program = Path::new("/usr/bin/python3").canonicalize().unwrap();
    let Sha = Digest(&std::fs::read(&Program).unwrap());
    let Mcp = Helpers(
        Root.path(),
        json!({"Host":{"TimeoutSeconds":1,"MaxOutputBytes":256,"Commands":[{"Name":"changed","Program":Program,"Sha256":"0".repeat(64),"Arguments":["-c","print('not allowed')"]},{"Name":"large","Program":Program,"Sha256":Sha,"Arguments":["-c","print('x'*10000)"]},{"Name":"slow","Program":Program,"Sha256":Sha,"Arguments":["-c","import time; time.sleep(10)"]}]}}),
    );
    let Result = Invoke(&Mcp, "getServerStatus").await;
    for Observation in Result["observations"].as_array().unwrap() {
        assert_eq!(Observation["Status"], "Unavailable");
        assert!(
            !Observation["Output"]
                .as_str()
                .unwrap()
                .contains(Root.path().to_str().unwrap())
        );
    }
    Mcp.Shutdown().await;
}
