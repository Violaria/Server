#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{Journal, MemoryArchiveAccess::MemoryArchive};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn hostRecoversSourceCaptureAfterSessionClosureWithoutAnyInferenceService() {
    let dir = tempfile::tempdir().unwrap();
    let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read"})).unwrap();
    let host = Host::open(config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"a","revision":1,"identity":{"authority":host.hostId,"spaceId":"stable-project"},"scope":{"kind":"project","key":"project"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap();
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "memoryArchives",
        0,
        json!(archive),
    )
    .await
    .unwrap();
    let reference = VersionRef {
        id: "a".into(),
        revision: 1,
    };
    let manual:MemorySourceWrite=serde_json::from_value(json!({"operationId":"import-note","sourceId":"document:note","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"note.md"},"mediaType":"text/markdown","content":"# Manual original\nExact value 731"})).unwrap();
    let saved = host
        .importMemorySource(&reference, "w", manual.clone())
        .await
        .unwrap();
    assert_eq!(
        host.importMemorySource(&reference, "w", manual.clone())
            .await
            .unwrap(),
        saved
    );
    let mut forged = manual.clone();
    forged.actor = MemorySourceActor::Tool;
    assert_eq!(
        host.importMemorySource(&reference, "w", forged)
            .await
            .unwrap_err()
            .code,
        "memory.sourceProvenance"
    );
    for reserved in ["message:forged", "toolResult:forged"] {
        let mut forged = manual.clone();
        forged.sourceId = reserved.into();
        assert_eq!(
            host.importMemorySource(&reference, "w", forged)
                .await
                .unwrap_err()
                .code,
            "memory.sourceReserved",
            "{reserved}"
        );
    }
    assert_eq!(
        host.importMemorySource(&reference, "other", manual)
            .await
            .unwrap_err()
            .code,
        "workspace.notAuthorized"
    );
    assert_eq!(
        host.readMemorySource(&reference, "w", &saved.source)
            .await
            .unwrap()
            .unwrap()
            .content,
        "# Manual original\nExact value 731"
    );
    let mut foreign = archive.clone();
    foreign.identity.authority = "remote".into();
    foreign.id = "bad".into();
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "memoryArchives",
            0,
            json!(foreign)
        )
        .await
        .unwrap_err()
        .code,
        "memory.archiveConfig"
    );
    for (kind, body) in [
        (
            "instances",
            json!({"id":"i","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"unused","contextTokens":8192,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "recipes",
            json!({"id":"r","revision":1,"modelRoute":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":10},"sourceMemory":{"bindings":{"project":{"archive":{"id":"a","revision":1},"policy":{"revision":1,"visibleMessages":true,"assistantText":true,"toolResults":true,"maxRecordBytes":65536}}}}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(&host.store, "b", 1).await;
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
                    id: "r".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "w".into(),
            },
        )
        .await
        .unwrap();
    // Stop dispatch first to put durable work precisely in the restart window.
    host.stop().await;
    let (run, _) = host
        .store
        .acceptRun(
            &session.id,
            "input",
            &serde_json::from_value(json!({"input":"Celadon 星环 8642"})).unwrap(),
        )
        .await
        .unwrap();
    let journal = host.store.journal(&session.id, &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    host.store
        .setSessionState(&session.id, SessionState::Closing)
        .await
        .unwrap();
    host.store
        .setSessionState(&session.id, SessionState::Closed)
        .await
        .unwrap();
    assert_eq!(
        host.store
            .memoryCaptures(&archive, "w")
            .await
            .unwrap()
            .items[0]
            .state,
        MemoryCaptureState::Pending
    );
    drop(journal);
    host.store.close().await;
    drop(host);
    let reopened = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let source = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let jobs = reopened.store.memoryCaptures(&archive, "w").await.unwrap();
            if let Some(source) = jobs.items[0].source.clone() {
                break source;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        reopened
            .store
            .readSource(&archive, "w", &source)
            .await
            .unwrap()
            .unwrap()
            .content,
        "Celadon 星环 8642"
    );
    assert_eq!(
        reopened.store.session(&session.id).await.unwrap().state,
        SessionState::Closed
    );
    assert_eq!(reopened.store.sessions().await.unwrap().len(), 1);
    reopened.stop().await;
}
