#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{Control, Journal, SessionContext, ToolHost, digest};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

#[tokio::test]
async fn actualCommandEffectSurvivesProcessExitWithPreparedIntent() {
    const ENV: &str = "ARMILLARY_EXEC_EFFECT_CRASH_TEST";
    if let Some(path) = std::env::var_os(ENV) {
        let path = std::path::PathBuf::from(path);
        let descriptions = BTreeMap::new();
        let executable = |path: &str| ArmillaryTools::Executable {
            path: path.into(),
            sha256: digest(&std::fs::read(path).unwrap()),
        };
        let execution = ArmillaryTools::ExecutionConfig {
            driver: "bubblewrap".into(),
            launcher: executable("/usr/bin/bwrap"),
            programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
            description: "Execute an approved command".into(),
            timeoutSeconds: 3,
            outputLimitBytes: 4096,
        };
        let host = Host::open(
            HostConfig {
                displayName: "Test Host".into(),
                sessionCron: None,
                intervals: Default::default(),
                capabilityDescription: None,
                jobs: None,
                worktrees: None,
                dataDir: path.join("data"),
                workspaces: BTreeMap::from([("work".into(), path.clone())]),
                secrets: BTreeMap::new(),
                workers: vec![],
                localPlugins: vec![],
                researchEgress: Default::default(),
                mcpServers: vec![],
                readDescription: String::new(),
                toolDescriptions: descriptions.clone(),
                execution: Some(execution.clone()),
                executionNode: None,
                executionTargets: Default::default(),
            },
            ArmillaryHost::HostExtensions::default(),
        )
        .await
        .unwrap();
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "recipes",
                json!({"id":"files","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Exec"],"requireApproval":["Exec"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::ModelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
        let session = host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "files".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
            .unwrap();
        let (run, _) = host
            .store
            .acceptRun(
                &session.id,
                "once",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "write".into(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        let context = SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: session.id.clone(),
            runId: run.id.clone(),
            workspaceId: "work".into(),
            snapshot: host.store.sessionSnapshot(&session.id).await.unwrap(),
            control: Arc::new(Control::default()),
        };
        let tools = Tools::new(
            BTreeMap::from([("work".into(), Workspace::open(&path).unwrap())]),
            Workers::default(),
            String::new(),
        )
        .unwrap()
        .withFileTools(descriptions)
        .unwrap()
        .withExecution(Some(execution))
        .unwrap();
        let call = ToolCall {
            id: "command".into(),
            name: "Exec".into(),
            arguments: json!({"program":"bash","arguments":["-c","printf 'confirmed command effect' >> proof.txt"]}),
        };
        let preview = tools.prepare(&context, &call).await.unwrap().unwrap();
        let journal = host.store.journal(&session.id, &run.id);
        journal
            .beginPreparedCall(
                &call,
                &SideEffect::Reconcile,
                Some(&preview),
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
            )
            .await
            .unwrap();
        let result = tools
            .invokePrepared(&context, &call, Some(&preview), journal.as_ref())
            .await
            .unwrap();
        assert!(!result.isError);
        assert!(result.receipt.is_some());
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "actualCommandEffectSurvivesProcessExitWithPreparedIntent",
            "--nocapture",
        ])
        .env(ENV, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let store = ArmillaryStore::Store::open(&dir.path().join("data"))
        .await
        .unwrap();
    let run = store.recover().await.unwrap().remove(0);
    assert_eq!(run.state, RunState::ReconcileRequired);
    let bytes = std::fs::read(dir.path().join("proof.txt")).unwrap();
    assert_eq!(bytes, b"confirmed command effect");
    let events = store.events(&run.sessionId, 0, 128).await.unwrap();
    let intent = events
        .iter()
        .find(|event| event.r#type == "tool.intent")
        .unwrap();
    assert_eq!(intent.payload["preview"]["kind"], "command");
    assert_eq!(intent.payload["preview"]["command"]["programId"], "bash");
    assert_eq!(intent.payload["preview"]["command"]["network"], "disabled");
    assert!(!events.iter().any(|event| event.r#type == "tool.result"));
    assert!(store.recover().await.unwrap().is_empty());
    assert_eq!(std::fs::read(dir.path().join("proof.txt")).unwrap(), bytes);
}
