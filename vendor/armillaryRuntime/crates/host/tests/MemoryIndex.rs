use ArmillaryCore::{MemoryChunks::Chunking, MemoryIndexContracts::*};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryMemoryIndex::EmbeddedIndex;
use ArmillaryProtocol::*;
use serde_json::json;
use std::time::Duration;

async fn ready(host: &Host, archive: &VersionRef, id: &str) -> IndexSnapshot {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let builds = host.memoryIndexBuilds(archive, "w").await.unwrap();
            let build = builds
                .iter()
                .find(|build| build.target.generation == id)
                .unwrap();
            assert_ne!(build.state, "failed", "{:?}", build.errorCode);
            if let Some(snapshot) = build.snapshot.clone() {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn hostIndexesWithoutSessionsOrInferenceAndRebuildsMissingDerivedData() {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(
        json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()}}),
    )
    .unwrap();
    let host = Host::open(config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"archive","identity":{"authority":host.hostId,"spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"project"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap();
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "memoryArchives",
        0,
        json!(archive),
    )
    .await
    .unwrap();
    let reference = VersionRef {
        id: "archive".into(),
        revision: 1,
    };
    let source=host.importMemorySource(&reference,"w",serde_json::from_value(json!({"operationId":"import","sourceId":"manual","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"note"},"mediaType":"text/markdown","content":"# 星月\n擒纵机构端口 9721，原文记录。\n\nMemoria stellarum."})).unwrap()).await.unwrap();
    let build = host
        .rebuildMemoryIndex(&reference, "w", "first", Some(Chunking::default()), None)
        .await
        .unwrap();
    let snapshot = ready(&host, &reference, &build.target.generation).await;
    let engine = EmbeddedIndex::open(&config.dataDir.join("memory-index"))
        .await
        .unwrap();
    let hits = engine
        .candidates(
            &snapshot,
            &CandidateQuery::Lexical("9721".into()),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert!(hits.iter().any(|hit| hit.chunk.source == source.source));
    assert!(
        host.sessions(&ArmillaryHost::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    let originalHostId = host.hostId.clone();
    let originalGeneration = build.target.generation.clone();
    let backup = dir.path().join("backup");
    host.store.backup(&backup).await.unwrap();
    host.stop().await;
    host.store.close().await;
    drop(host);
    drop(engine);
    tokio::fs::remove_dir_all(config.dataDir.join("memory-index"))
        .await
        .unwrap();
    let host = Host::open(config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert!(
        host.readMemorySource(&reference, "w", &source.source)
            .await
            .unwrap()
            .unwrap()
            .content
            .contains("9721")
    );
    let build = host
        .rebuildMemoryIndex(&reference, "w", "restore", Some(Chunking::default()), None)
        .await
        .unwrap();
    let snapshot = ready(&host, &reference, &build.target.generation).await;
    let engine = EmbeddedIndex::open(&config.dataDir.join("memory-index"))
        .await
        .unwrap();
    assert!(
        !engine
            .candidates(
                &snapshot,
                &CandidateQuery::Lexical("stellarum".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        host.sessions(&ArmillaryHost::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    // Publishing a generation retires the ones before it.
    assert_eq!(host.cleanupMemoryIndexes(&reference, "w").await.unwrap(), 0);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let builds = host.memoryIndexBuilds(&reference, "w").await.unwrap();
            if builds.iter().any(|build| {
                build.target.generation == originalGeneration && build.state == "retired"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.cleanupMemoryIndexes(&reference, "w").await.unwrap(), 0);
    assert!(
        host.inspectMemoryIndex(&reference, "w")
            .await
            .unwrap()
            .is_some()
    );
    host.stop().await;
    host.store.close().await;
    drop(host);
    drop(engine);
    let restoredDir = dir.path().join("restored");
    ArmillaryStore::Store::restore(&backup, &restoredDir)
        .await
        .unwrap();
    let host = Host::open(
        HostConfig {
            dataDir: restoredDir.clone(),
            ..config
        },
        ArmillaryHost::HostExtensions::default(),
    )
    .await
    .unwrap();
    assert_eq!(host.hostId, originalHostId);
    // Restore explicitly queues reconstruction from persisted rows. No manual
    // new recipe, inference service or replacement source import is required.
    let snapshot = ready(&host, &reference, &originalGeneration).await;
    let engine = EmbeddedIndex::open(&restoredDir.join("memory-index"))
        .await
        .unwrap();
    assert!(
        !engine
            .candidates(
                &snapshot,
                &CandidateQuery::Lexical("9721".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        host.readMemorySource(&reference, "w", &source.source)
            .await
            .unwrap()
            .is_some()
    );
    host.stop().await;
}
