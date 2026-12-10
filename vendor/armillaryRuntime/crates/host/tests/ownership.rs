#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Host, HostConfig};
use armillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeMap;

fn config(root: &std::path::Path) -> HostConfig {
    HostConfig {
        displayName: "Test Host".into(),
        sessionCron: None,
        intervals: Default::default(),
        capabilityDescription: None,
        jobs: None,
        worktrees: None,
        dataDir: root.join("data"),
        secrets: BTreeMap::new(),
        workspaces: BTreeMap::from([("work".into(), root.into())]),
        workers: vec![],
        localPlugins: vec![],
        researchEgress: Default::default(),
        mcpServers: vec![],
        readDescription: "Read configured workspace text".into(),
        toolDescriptions: Default::default(),
        execution: None,
        executionNode: None,
        executionTargets: Default::default(),
    }
}
async fn seed(host: &Host) {
    for (kind, body) in [
        (
            "instances",
            json!({"id":"local","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        if kind == "recipes" {
            crate::modelRoutes::single(&host.store, "brain", 1).await;
        }
        host.publishConfig(&armillaryHost::Caller::LocalOwner, kind, 0, body)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn agentConfigurationIsFrozenWithoutChangingLegacySnapshots() {
    let temp = tempfile::tempdir().unwrap();
    let host = Host::open(
        config(temp.path()),
        armillaryHost::HostExtensions::default(),
    )
    .await
    .unwrap();
    assert_eq!(host.meta().displayName.as_deref(), Some("Test Host"));
    seed(&host).await;
    assert!(
        host.meta()
            .features
            .iter()
            .any(|feature| feature == "sessionAgents")
    );
    // Imported definitions are frozen along with their dependency closure.
    host.store.publishConfig("agents", 0, json!({
        "id":"reader","revision":1,"modelRoute":{"id":"brain","revision":1},
        "prompt":{"mode":"none"},"tools":["Read"],"delegates":[],
        "budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20,"maxTokensPerTurn":512}
    })).await.unwrap();
    let mut recipe = host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["agents"] = json!({"bindings":{"reader":{"id":"reader","revision":1}},"maxAgents":4,"maxActiveExecutions":2,"maxDepth":2,"maxExecutions":8,"maxInboxMessages":4,"maxInboxBytes":4096,"maxTranscriptBytes":131072});
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let configured = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        host.store
            .sessionSnapshot(&configured.id)
            .await
            .unwrap()
            .agentDefinitions
            .is_some()
    );
    let legacy = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        host.store
            .sessionSnapshot(&legacy.id)
            .await
            .unwrap()
            .recipe
            .agents
            .is_none()
    );
    host.stop().await;
}
#[tokio::test]
async fn identitySurvivesRestartAndExcludesAnotherHost() {
    let temp = tempfile::tempdir().unwrap();
    let hostConfig = config(temp.path());
    let host = Host::open(hostConfig.clone(), armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let id = host.hostId.clone();
    assert_eq!(
        Host::open(hostConfig.clone(), armillaryHost::HostExtensions::default())
            .await
            .err()
            .unwrap()
            .code,
        "server.dataInUse"
    );
    host.stop().await;
    host.store.close().await;
    drop(host);
    let restarted = Host::open(hostConfig, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(restarted.hostId, id);
    restarted.stop().await;
}
#[tokio::test]
async fn acceptedRequestIsReturnedBeforeReboundWorkspaceValidation() {
    let temp = tempfile::tempdir().unwrap();
    let mut hostConfig = config(temp.path());
    let host = Host::open(hostConfig.clone(), armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    seed(&host).await;
    let session = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        workflow: None,
        input: "hello".into(),
        attemptOf: None,
        attachments: None,
    };
    // An accepted request survived a crash before dispatch. Startup classifies it interrupted.
    let (accepted, _) = host
        .store
        .acceptRun(&session.id, "same", &request)
        .await
        .unwrap();
    host.stop().await;
    host.store.close().await;
    drop(host);
    let other = tempfile::tempdir().unwrap();
    hostConfig
        .workspaces
        .insert("work".into(), other.path().into());
    let host = Host::open(hostConfig, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        host.startRun(
            &armillaryHost::Caller::LocalOwner,
            &session.id,
            "same",
            request.clone()
        )
        .await
        .unwrap()
        .id,
        accepted.id
    );
    assert_eq!(
        host.startRun(
            &armillaryHost::Caller::LocalOwner,
            &session.id,
            "same",
            RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "changed".into(),
                attemptOf: None,
                attachments: None,
            }
        )
        .await
        .unwrap_err()
        .code,
        "idempotency.conflict"
    );
    assert_eq!(
        host.startRun(
            &armillaryHost::Caller::LocalOwner,
            &session.id,
            "new",
            request
        )
        .await
        .unwrap_err()
        .code,
        "snapshot.mismatch"
    );
    host.stop().await;
}

#[tokio::test]
async fn commandRecipeCannotOmitExplicitApproval() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = config(temp.path());
    let executable = |path: &str| {
        let path = std::path::PathBuf::from(path).canonicalize().unwrap();
        armillaryTools::Executable {
            sha256: armillaryCore::digest(&std::fs::read(&path).unwrap()),
            path,
        }
    };
    config.execution = Some(armillaryTools::ExecutionConfig {
        driver: "bubblewrap".into(),
        launcher: executable("/usr/bin/bwrap"),
        programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
        description: "Execute approved commands".into(),
        timeoutSeconds: 3,
        outputLimitBytes: 4096,
    });
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    seed(&host).await;
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 0, json!({"id":"bad","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Exec"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}})).await.unwrap();
    let error = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "bad".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "permission.execApproval");
    host.stop().await;
}

#[tokio::test]
async fn anOpenedArtifactStreamsItsOwnerOnly() {
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config(dir.path()), armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    seed(&host).await;
    let mut sessions = vec![];
    for _ in 0..2 {
        sessions.push(
            host.createSession(
                &armillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "agent".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .id,
        );
    }
    let content = vec![7_u8; 200_000];
    let published = host
        .store
        .publishArtifact(
            &sessions[0],
            &content,
            "application/octet-stream",
            json!({}),
        )
        .await
        .unwrap();
    let (reference, mut file) = host
        .openArtifact(
            &armillaryHost::Caller::LocalOwner,
            &sessions[0],
            &published.id,
        )
        .await
        .unwrap();
    assert_eq!(reference, published);
    let mut read = vec![];
    file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, content);
    assert_eq!(armillaryCore::digest(&read), reference.sha256);
    assert_eq!(
        host.openArtifact(
            &armillaryHost::Caller::LocalOwner,
            &sessions[1],
            &published.id
        )
        .await
        .unwrap_err()
        .code,
        "artifact.notFound"
    );
    host.stop().await;
}
