use ArmillaryCore::{
    digest,
    MemoryArchiveAccess::MemoryArchive,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
    MemoryQuery::*,
    MemoryRetrieval::fuse,
};
use ArmillaryMemoryIndex::StructureChunker;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;

fn archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"archive","identity":{"authority":"host","spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap()
}
fn request(operation: &str) -> MemoryRecallRequest {
    serde_json::from_value(json!({"operationId":operation,"query":"7315","plan":{"lexicalCandidates":20,"denseCandidates":0,"resultLimit":20,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":false,"neighborChunks":0,"maxEvidenceBytes":4096}})).unwrap()
}
async fn fixture() -> (
    tempfile::TempDir,
    Store,
    MemoryArchiveDefinition,
    Vec<IndexRow>,
) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    store
        .publishConfig("memoryArchives", 0, json!(archive))
        .await
        .unwrap();
    for id in ["first", "second"] {
        store.writeSource(&archive,"w",&serde_json::from_value(json!({"operationId":id,"sourceId":id,"expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":id},"mediaType":"text/plain","content":format!("port 7315 {id} 原文\n")})).unwrap()).await.unwrap();
    }
    let spec = IndexSpec {
        chunking: Chunking::default(),
        embedding: None,
    };
    let build = store
        .requestMemoryGeneration(&archive, "w", "index", &spec, None)
        .await
        .unwrap();
    let lease = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let mut all = vec![];
    while let Some(doc) = store.nextGenerationSource(&lease, 1001).await.unwrap() {
        let rows: Vec<_> = StructureChunker
            .chunk(&doc, &spec.chunking)
            .unwrap()
            .chunks
            .into_iter()
            .map(|chunk| IndexRow {
                chunk: chunk.reference,
                text: chunk.text,
                actor: doc.version.actor.clone(),
                kind: doc.version.provenance.kind.clone(),
                vector: None,
            })
            .collect();
        store
            .prepareGenerationSource(&lease, 1001, &doc, &rows, &StructureChunker)
            .await
            .unwrap();
        all.extend(rows);
    }
    store
        .acknowledgeGenerationBatch(&lease, 1001, &all)
        .await
        .unwrap();
    let manifest: BTreeMap<_, _> = all
        .iter()
        .map(|row| (row.chunk.id.clone(), row.digest()))
        .collect();
    store
        .publishMemoryGeneration(
            &lease,
            1001,
            &IndexSnapshot {
                target: build.target,
                version: 7,
                rows: all.len() as u64,
                manifestDigest: digest(&ArmillaryCore::StableJson::toVec(&manifest).unwrap()),
            },
        )
        .await
        .unwrap();
    (dir, store, archive, all)
}
fn ranking(rows: &[IndexRow]) -> QueryRanking {
    let request = request("q");
    QueryRanking {
        candidates: fuse(
            &fusionPlan(&request.plan),
            rows.iter()
                .enumerate()
                .map(|(index, row)| IndexCandidate {
                    chunk: row.chunk.clone(),
                    score: 100.0 - index as f64,
                })
                .collect(),
            vec![],
        )
        .unwrap(),
        stages: vec![
            stage("lexical", rows.len(), None),
            stage("fusion", rows.len(), None),
        ],
        discarded: 0,
        truncated: false,
    }
}
#[tokio::test]
async fn frozenQueriesSurviveReopenAndRedactDeletedOrCorrectedSources() {
    let (dir, store, archive, rows) = fixture().await;
    let recallRequest = request("q");
    let mut queries = store
        .subscribe(ArmillaryStore::Topic::MemoryQueries)
        .await
        .unwrap();
    let query = store
        .requestMemoryQuery(&archive, "w", &recallRequest, None)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), queries.changed())
        .await
        .unwrap();
    assert_eq!(
        store
            .requestMemoryQuery(&archive, "w", &recallRequest, None)
            .await
            .unwrap()
            .id,
        query.id
    );
    let mut conflict = recallRequest.clone();
    conflict.query = "different".into();
    assert_eq!(
        store
            .requestMemoryQuery(&archive, "w", &conflict, None)
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
    assert!(
        store
            .memoryQuery(&archive, "other", &query.id)
            .await
            .is_err()
    );
    let lease = store.claimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    let ranked = ranking(&rows);
    store
        .checkpointMemoryQuery(&lease, 2001, "ranked", &ranked)
        .await
        .unwrap();
    let mut different = ranked.clone();
    different.candidates.reverse();
    assert_eq!(
        store
            .checkpointMemoryQuery(&lease, 2001, "ranked", &different)
            .await
            .unwrap_err()
            .code,
        "memory.queryResampled"
    );
    store.publishMemoryQuery(&lease, 2001).await.unwrap();
    store.close().await;
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    let receipt = store
        .memoryQuery(&archive, "w", &query.id)
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert_eq!(receipt.indexVersion, Some(7));
    assert_eq!(receipt.matches.len(), 2);
    let page = MemoryQueryPageRequest {
        queryId: query.id.clone(),
        offset: 0,
        limit: 1,
    };
    let first = store.memoryQueryPage(&archive, "w", &page).await.unwrap();
    assert_eq!(first.nextOffset, Some(1));
    assert_eq!(first.items.len(), 1);
    assert!(first.items[0].content.contains("7315"));
    let deleted = &receipt.matches[0].citation.source;
    store
        .deleteSource(
            &archive,
            "w",
            &MemorySourceDelete {
                operationId: "delete".into(),
                sourceId: deleted.sourceId.clone(),
                expectedRevision: deleted.revision,
            },
        )
        .await
        .unwrap();
    let hidden = store.memoryQueryPage(&archive, "w", &page).await.unwrap();
    assert!(hidden.items.is_empty());
    assert_eq!(hidden.withheld, 1);
    assert_eq!(hidden.nextOffset, Some(1));
    assert_eq!(hidden.receipt.matches.len(), 1);
    let other = &receipt.matches[1].citation.source;
    store.writeSource(&archive,"w",&serde_json::from_value(json!({"operationId":"correct","sourceId":other.sourceId,"expectedRevision":1,"actor":"user","provenance":{"kind":"document","recordId":"correct"},"mediaType":"text/plain","content":"correct port 8888"})).unwrap()).await.unwrap();
    let second = store
        .memoryQueryPage(&archive, "w", &MemoryQueryPageRequest { offset: 1, ..page })
        .await
        .unwrap();
    assert!(second.items.is_empty());
    assert_eq!(second.withheld, 1);
    assert!(second.nextOffset.is_none());
    assert!(second.receipt.matches.is_empty());
    assert!(
        store
            .requestMemoryQuery(&archive, "w", &recallRequest, None)
            .await
            .unwrap()
            .receipt
            .unwrap()
            .matches
            .is_empty()
    );
    assert!(
        store
            .readMemoryCitation(
                &archive,
                "w",
                &MemoryCitationRead {
                    citation: receipt.matches[1].citation.clone(),
                    maxBytes: 4096
                }
            )
            .await
            .unwrap()
            .is_none()
    );
    // A new generation does not move an existing operation's pinned index.
    store
        .requestMemoryGeneration(
            &archive,
            "w",
            "new-index",
            &IndexSpec {
                chunking: Chunking::default(),
                embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .requestMemoryQuery(&archive, "w", &recallRequest, None)
            .await
            .unwrap()
            .generationId,
        query.generationId
    );
}
#[tokio::test]
async fn queryLeasesFenceLateWorkAndUncertainModelCallsNeverResample() {
    let (_dir, store, archive, _rows) = fixture().await;
    let query = store
        .requestMemoryQuery(&archive, "w", &request("uncertain"), None)
        .await
        .unwrap();
    let first = store.claimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    store
        .beginMemoryQueryModel(&first, 2001, "vector")
        .await
        .unwrap();
    assert!(store.claimMemoryQuery(3001, 1000).await.unwrap().is_none());
    let failed = store.memoryQuery(&archive, "w", &query.id).await.unwrap();
    assert_eq!(failed.state, MemoryQueryState::Failed);
    assert_eq!(failed.errorCode.as_deref(), Some("memory.queryUncertain"));
    assert_eq!(
        store
            .mutateMemoryQuery(&archive, "w", &query.id, failed.leaseEpoch, true)
            .await
            .unwrap_err()
            .code,
        "memory.queryUncertain"
    );
    assert!(
        store
            .checkpointMemoryQuery(
                &first,
                3001,
                "vector",
                &QueryVector {
                    vector: None,
                    reason: None
                }
            )
            .await
            .is_err()
    );
    let query = store
        .requestMemoryQuery(&archive, "w", &request("recoverable"), None)
        .await
        .unwrap();
    let first = store.claimMemoryQuery(4000, 1000).await.unwrap().unwrap();
    store
        .checkpointMemoryQuery(
            &first,
            4001,
            "vector",
            &QueryVector {
                vector: None,
                reason: Some("disabled".into()),
            },
        )
        .await
        .unwrap();
    let second = store.claimMemoryQuery(5001, 1000).await.unwrap().unwrap();
    assert_eq!(second.id, query.id);
    assert!(second.epoch > first.epoch);
    assert!(store.renewMemoryQuery(&first, 5002, 1000).await.is_err());
    let work = store.renewMemoryQuery(&second, 5002, 1000).await.unwrap();
    assert!(work.checkpoint::<QueryVector>("vector").unwrap().is_some());
    store
        .mutateMemoryQuery(&archive, "w", &query.id, second.epoch, false)
        .await
        .unwrap();
    assert!(store.publishMemoryQuery(&second, 5003).await.is_err());
}
#[tokio::test]
async fn candidateIdentityFiltersAndCurrentAclAreEnforcedAtEveryRead() {
    let (_dir, store, archive, rows) = fixture().await;
    let mut recallRequest = request("filtered");
    recallRequest.filter = Some(MemorySourceFilter {
        sourceIds: Some(vec!["first".into()]),
        kind: None,
        actor: Some(MemorySourceActor::User),
    });
    let query = store
        .requestMemoryQuery(&archive, "w", &recallRequest, None)
        .await
        .unwrap();
    let lease = store.claimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    let ranked = ranking(&rows);
    assert!(
        store
            .memoryQueryCandidates(&lease, 2001, &ranked.candidates)
            .await
            .is_err()
    );
    let first = ranked
        .candidates
        .iter()
        .find(|row| row.chunk.source.sourceId == "first")
        .unwrap()
        .clone();
    assert_eq!(
        store
            .memoryQueryCandidates(&lease, 2001, std::slice::from_ref(&first))
            .await
            .unwrap()
            .len(),
        1
    );
    let mut corrupt = first.clone();
    corrupt.chunk.range.end -= 1;
    assert!(
        store
            .memoryQueryCandidates(&lease, 2001, &[corrupt])
            .await
            .is_err()
    );
    let mut other = archive.clone();
    other.identity.spaceId = "other".into();
    assert!(store.memoryQuery(&other, "w", &query.id).await.is_err());
    let mut revoked = archive.clone();
    revoked.revision = 2;
    revoked.workspaceIds = vec!["another".into()];
    store
        .publishConfig("memoryArchives", 1, json!(revoked))
        .await
        .unwrap();
    assert!(store.memoryQuery(&archive, "w", &query.id).await.is_err());
    assert!(
        store
            .memoryQueryCandidates(&lease, 2001, &[first])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cleanupIsFencedByResumableQueriesAndPreservesReadyPages() {
    let (_dir, store, archive, rows) = fixture().await;
    let query = store
        .requestMemoryQuery(&archive, "w", &request("pinned"), None)
        .await
        .unwrap();
    let spec = IndexSpec {
        chunking: Chunking::default(),
        embedding: None,
    };
    let new = store
        .requestMemoryGeneration(&archive, "w", "new", &spec, None)
        .await
        .unwrap();
    let lease = store
        .claimMemoryGeneration(2000, 1000)
        .await
        .unwrap()
        .unwrap();
    while let Some(doc) = store.nextGenerationSource(&lease, 2001).await.unwrap() {
        let selected: Vec<_> = rows
            .iter()
            .filter(|row| row.chunk.source == doc.version.source)
            .cloned()
            .collect();
        store
            .prepareGenerationSource(&lease, 2001, &doc, &selected, &StructureChunker)
            .await
            .unwrap();
    }
    store
        .acknowledgeGenerationBatch(&lease, 2001, &rows)
        .await
        .unwrap();
    let manifest: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row.chunk.id.clone(), row.digest()))
        .collect();
    store
        .publishMemoryGeneration(
            &lease,
            2001,
            &IndexSnapshot {
                target: new.target,
                version: 8,
                rows: rows.len() as u64,
                manifestDigest: digest(&ArmillaryCore::StableJson::toVec(&manifest).unwrap()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .requestMemoryIndexCleanup(&archive, "w")
            .await
            .unwrap(),
        0
    );
    let queryLease = store.claimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    store
        .checkpointMemoryQuery(&queryLease, 2001, "ranked", &ranking(&rows))
        .await
        .unwrap();
    store.publishMemoryQuery(&queryLease, 2001).await.unwrap();
    assert_eq!(
        store
            .requestMemoryIndexCleanup(&archive, "w")
            .await
            .unwrap(),
        1
    );
    let (old, target) = store.claimMemoryIndexCleanup(3000).await.unwrap().unwrap();
    assert_eq!(target.as_ref().unwrap().generation, query.generationId);
    let (fresh, _) = store.claimMemoryIndexCleanup(34000).await.unwrap().unwrap();
    assert!(fresh.epoch > old.epoch);
    assert!(
        store
            .finishMemoryIndexCleanup(&old, 34001, None)
            .await
            .is_err()
    );
    store
        .finishMemoryIndexCleanup(&fresh, 34001, None)
        .await
        .unwrap();
    assert!(
        store
            .memoryGenerations(&archive, "w")
            .await
            .unwrap()
            .iter()
            .any(|build| build.target.generation == query.generationId
                && build.state == "retired"
                && build.snapshot.is_none())
    );
    assert_eq!(
        store
            .requestMemoryIndexCleanup(&archive, "w")
            .await
            .unwrap(),
        0
    );
    let old = store
        .requestMemoryGeneration(&archive, "w", "index", &spec, None)
        .await
        .unwrap();
    assert_eq!(old.state, "retired");
    assert!(old.snapshot.is_none());
    assert_eq!(
        store
            .memoryQueryPage(
                &archive,
                "w",
                &MemoryQueryPageRequest {
                    queryId: query.id,
                    offset: 0,
                    limit: 2
                }
            )
            .await
            .unwrap()
            .items
            .len(),
        2
    );
}
