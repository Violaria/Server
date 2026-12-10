use ArmillaryCore::{MemoryChunks::Chunking, MemoryIndexContracts::IndexSnapshot};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use serde_json::json;
use std::time::Duration;

async fn indexReady(host: &Host, archive: &VersionRef, id: &str) -> IndexSnapshot {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let builds = host.memoryIndexBuilds(archive, "w").await.unwrap();
            let build = builds
                .iter()
                .find(|build| build.target.generation == id)
                .unwrap();
            assert_ne!(build.state, "failed", "{:?}", build.errorCode);
            if let Some(snapshot) = &build.snapshot {
                break snapshot.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
async fn queryReady(host: &Host, archive: &VersionRef, id: &str) -> MemoryQueryReceipt {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let query = host.memoryQuery(archive, "w", id).await.unwrap();
            assert_ne!(
                query.state,
                MemoryQueryState::Failed,
                "{:?}",
                query.errorCode
            );
            if let Some(receipt) = query.receipt {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn request(operation: &str, parent: bool, neighbors: u64, bytes: u64) -> MemoryRecallRequest {
    serde_json::from_value(json!({"operationId":operation,"query":"9721","plan":{"lexicalCandidates":20,"denseCandidates":0,"resultLimit":20,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":parent,"neighborChunks":neighbors,"maxEvidenceBytes":bytes}})).unwrap()
}
async fn assertChildExpansionStaysWithinTheByteLimit(host: &Host, revision: &VersionRef) {
    let childQuery = host
        .recallMemory(revision, "w", request("child", true, 0, 128))
        .await
        .unwrap();
    queryReady(host, revision, &childQuery.id).await;
    let child = host
        .memoryQueryPage(
            revision,
            "w",
            MemoryQueryPageRequest {
                queryId: childQuery.id,
                offset: 0,
                limit: 20,
            },
        )
        .await
        .unwrap();
    assert!(!child.items.is_empty());
    assert!(child.items.iter().all(|item| item.expansion == "child"));
    assert!(
        child
            .items
            .iter()
            .map(|item| item.content.len())
            .sum::<usize>()
            <= 128
    );
    assert!(child.nextOffset.is_some());
}
async fn assertNeighborExpansionIsReturned(host: &Host, revision: &VersionRef) {
    let neighborsQuery = host
        .recallMemory(revision, "w", request("neighbors", false, 2, 4096))
        .await
        .unwrap();
    queryReady(host, revision, &neighborsQuery.id).await;
    let neighbors = host
        .memoryQueryPage(
            revision,
            "w",
            MemoryQueryPageRequest {
                queryId: neighborsQuery.id,
                offset: 0,
                limit: 1,
            },
        )
        .await
        .unwrap();
    assert!(
        neighbors
            .items
            .iter()
            .any(|item| item.expansion == "neighbor")
    );
}
async fn assertCitationReadsFollowScalarBoundaries(
    host: &Host,
    revision: &VersionRef,
    source: &MemorySourceRef,
) {
    let mut bad = MemoryCitationRead {
        citation: MemorySourceCitation {
            source: source.clone(),
            range: MemorySourceRange { start: 3, end: 5 },
            chunkId: None,
        },
        maxBytes: 100,
    };
    assert!(
        host.readMemoryCitation(revision, "w", bad.clone())
            .await
            .is_err()
    ); // inside a Chinese UTF-8 scalar
    bad.citation.range = MemorySourceRange { start: 2, end: 8 };
    assert_eq!(
        host.readMemoryCitation(revision, "w", bad)
            .await
            .unwrap()
            .unwrap()
            .content,
        "星月"
    );
}
#[tokio::test]
async fn sourceRecallExpandsOriginalsWithByteLimitsAndSurvivesIndexLossAndRestore() {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(
        json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()}}),
    )
    .unwrap();
    let host = Host::open(config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"a","identity":{"authority":host.hostId,"spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"project"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap();
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "memoryArchives",
        0,
        json!(archive),
    )
    .await
    .unwrap();
    let revision = VersionRef {
        id: "a".into(),
        revision: 1,
    };
    let text = format!(
        "# 星月\n\n{}\n",
        "Port 9721 原文保持字节范围，Alpha_73 Memoria stellarum. ".repeat(12)
    );
    let source=host.importMemorySource(&revision,"w",serde_json::from_value(json!({"operationId":"import","sourceId":"manual","expectedRevision":0,"actor":"external","provenance":{"kind":"document","recordId":"note"},"mediaType":"text/markdown","content":text})).unwrap()).await.unwrap();
    let chunking = Chunking {
        maxBytes: 128,
        overlapBytes: 16,
        maxChunks: 100,
    };
    let build = host
        .rebuildMemoryIndex(&revision, "w", "build", Some(chunking), None)
        .await
        .unwrap();
    indexReady(&host, &revision, &build.target.generation).await;
    let recallRequest = request("parent", true, 2, 4096);
    let query = host
        .recallMemory(&revision, "w", recallRequest.clone())
        .await
        .unwrap();
    let receipt = queryReady(&host, &revision, &query.id).await;
    assert!(!receipt.matches.is_empty());
    assert!(receipt.stages.iter().any(|stage| stage.name == "vector"
        && stage.state == MemoryIndexStageState::Unavailable
        && stage.reason.as_deref() == Some("disabled")));
    let page = MemoryQueryPageRequest {
        queryId: query.id.clone(),
        offset: 0,
        limit: 1,
    };
    let expanded = host
        .memoryQueryPage(&revision, "w", page.clone())
        .await
        .unwrap();
    assert!(expanded.items.iter().any(|item| item.expansion == "parent"));
    for snippet in &expanded.items {
        assert_eq!(
            snippet.content,
            text[snippet.citation.range.start as usize..snippet.citation.range.end as usize]
        );
        assert_eq!(snippet.actor, MemorySourceActor::External);
        assert_eq!(snippet.kind, MemorySourceKind::Document);
    }
    assertChildExpansionStaysWithinTheByteLimit(&host, &revision).await;
    assertNeighborExpansionIsReturned(&host, &revision).await;
    assertCitationReadsFollowScalarBoundaries(&host, &revision, &source.source).await;
    assert!(
        host.sessions(&ArmillaryHost::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    let backup = dir.path().join("backup");
    host.store.backup(&backup).await.unwrap();
    host.stop().await;
    host.store.close().await;
    drop(host);
    tokio::fs::remove_dir_all(config.dataDir.join("memory-index"))
        .await
        .unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        host.inspectMemoryIndex(&revision, "w")
            .await
            .unwrap_err()
            .code,
        "memory.indexCorrupt"
    );
    assert!(
        host.inspectMemoryIndex(&revision, "w")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        host.memoryIndexBuilds(&revision, "w").await.unwrap()[0]
            .errorCode
            .as_deref(),
        Some("memory.indexCorrupt")
    );

    // Frozen pages need authoritative archive and checkpoints, not an index or model.
    assert_eq!(
        host.memoryQueryPage(&revision, "w", page.clone())
            .await
            .unwrap(),
        expanded
    );
    assert_eq!(
        host.recallMemory(&revision, "w", recallRequest)
            .await
            .unwrap()
            .receipt
            .unwrap(),
        receipt
    );
    host.stop().await;
    host.store.close().await;
    drop(host);
    let restored = dir.path().join("restored");
    ArmillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let config: HostConfig =
        serde_json::from_value(json!({"dataDir":restored,"workspaces":{"w":dir.path()}})).unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        host.memoryQueryPage(&revision, "w", page).await.unwrap(),
        expanded
    );
    host.deleteMemorySource(
        &revision,
        "w",
        MemorySourceDelete {
            operationId: "delete".into(),
            sourceId: "manual".into(),
            expectedRevision: 1,
        },
    )
    .await
    .unwrap();
    assert!(
        host.memoryQuery(&revision, "w", &query.id)
            .await
            .unwrap()
            .receipt
            .unwrap()
            .matches
            .is_empty()
    );
    host.stop().await;
}
