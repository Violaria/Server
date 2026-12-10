use ArmillaryCore::{
    digest,
    MemoryArchiveAccess::MemoryArchive,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryGeneration::GenerationLease,
    MemoryIndexContracts::*,
};
use ArmillaryMemoryIndex::StructureChunker;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;

fn archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"archive","identity":{"authority":"host","spaceId":"space"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":16384,"maxVersions":100})).unwrap()
}
fn spec() -> IndexSpec {
    IndexSpec {
        chunking: Chunking::default(),
        embedding: None,
    }
}
fn input(operation: &str, expected: u64, text: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({"operationId":operation,"sourceId":"doc","expectedRevision":expected,"actor":"user","provenance":{"kind":"document","recordId":"d"},"mediaType":"text/markdown","content":text})).unwrap()
}
async fn prepare(store: &Store, lease: &GenerationLease, now: u64) -> Vec<IndexRow> {
    let doc = store
        .nextGenerationSource(lease, now)
        .await
        .unwrap()
        .unwrap();
    let plan = StructureChunker.chunk(&doc, &Chunking::default()).unwrap();
    let rows: Vec<_> = plan
        .chunks
        .into_iter()
        .map(|chunk| IndexRow {
            chunk: chunk.reference,
            text: chunk.text,
            kind: doc.version.provenance.kind.clone(),
            actor: doc.version.actor.clone(),
            vector: None,
        })
        .collect();
    store
        .prepareGenerationSource(lease, now, &doc, &rows, &StructureChunker)
        .await
        .unwrap();
    store
        .prepareGenerationSource(lease, now, &doc, &rows, &StructureChunker)
        .await
        .unwrap();
    rows
}
async fn seal(store: &Store, lease: &GenerationLease, now: u64) -> IndexSnapshot {
    let build = store.renewMemoryGeneration(lease, now, 1000).await.unwrap();
    let rows = store.generationBatch(lease, now).await.unwrap();
    store
        .acknowledgeGenerationBatch(lease, now, &rows)
        .await
        .unwrap();
    let manifest: BTreeMap<_, _> = store
        .generationManifest(lease, now)
        .await
        .unwrap()
        .into_iter()
        .collect();
    IndexSnapshot {
        target: build.target,
        version: 5,
        rows: manifest.len() as u64,
        manifestDigest: digest(&ArmillaryCore::StableJson::toVec(&manifest).unwrap()),
    }
}
#[tokio::test]
async fn stagedEvidenceReceiptsAndPublicationRecoverWithoutResampling() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    let mut work = store
        .subscribe(ArmillaryStore::Topic::MemoryWork)
        .await
        .unwrap();
    store
        .writeSource(&archive, "w", &input("first", 0, "# 记忆\nPort 7315\n"))
        .await
        .unwrap();
    // A source change is work for an index that follows the archive.
    tokio::time::timeout(std::time::Duration::from_secs(3), work.changed())
        .await
        .unwrap();
    let build = store
        .requestMemoryGeneration(&archive, "w", "rebuild", &spec(), None)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), work.changed())
        .await
        .unwrap();
    assert!(build.watermark > 0);
    assert_eq!(
        store
            .requestMemoryGeneration(&archive, "w", "rebuild", &spec(), None)
            .await
            .unwrap()
            .target,
        build.target
    );
    let lease = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    assert!(store.generationManifest(&lease, 1001).await.is_err());
    let rows = prepare(&store, &lease, 1001).await;
    assert_eq!(
        store
            .generationBatch(&lease, 1001)
            .await
            .unwrap()
            .iter()
            .find(|row| row.chunk.id == rows[0].chunk.id)
            .unwrap()
            .digest(),
        rows[0].digest()
    );
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    assert!(
        store
            .claimMemoryGeneration(1500, 1000)
            .await
            .unwrap()
            .is_none()
    );
    let newer = store
        .claimMemoryGeneration(2001, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(newer.epoch, lease.epoch + 1);
    assert!(
        store
            .acknowledgeGenerationBatch(&lease, 2002, &rows)
            .await
            .is_err()
    );
    assert!(
        store
            .nextGenerationSource(&newer, 2002)
            .await
            .unwrap()
            .is_none()
    );
    let snapshot = seal(&store, &newer, 2002).await;
    let mut forged = snapshot.clone();
    forged.manifestDigest = digest(b"wrong");
    assert!(
        store
            .publishMemoryGeneration(&newer, 2003, &forged)
            .await
            .is_err()
    );
    assert!(
        store
            .publishedMemoryGeneration(&archive, "w")
            .await
            .unwrap()
            .is_none()
    );
    store
        .publishMemoryGeneration(&newer, 2003, &snapshot)
        .await
        .unwrap();
    assert_eq!(
        store
            .publishedMemoryGeneration(&archive, "w")
            .await
            .unwrap()
            .unwrap()
            .snapshot
            .unwrap()
            .version,
        5
    );
    assert!(
        store
            .publishedMemoryGeneration(&archive, "other")
            .await
            .is_err()
    );
    let mut different = spec();
    different.chunking.maxBytes = 1024;
    assert_eq!(
        store
            .requestMemoryGeneration(&archive, "w", "rebuild", &different, None)
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
}
#[tokio::test]
async fn deletionEpochAndReplacementFenceLateWorkers() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    store
        .writeSource(
            &archive,
            "w",
            &input("first", 0, "Never resurrect deleted evidence"),
        )
        .await
        .unwrap();
    store
        .requestMemoryGeneration(&archive, "w", "first-build", &spec(), None)
        .await
        .unwrap();
    let lease = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    prepare(&store, &lease, 1001).await;
    let snapshot = seal(&store, &lease, 1001).await;
    store
        .deleteSource(
            &archive,
            "w",
            &MemorySourceDelete {
                operationId: "delete".into(),
                sourceId: "doc".into(),
                expectedRevision: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .publishMemoryGeneration(&lease, 1002, &snapshot)
            .await
            .unwrap_err()
            .code,
        "memory.indexStale"
    );
    store
        .writeSource(
            &archive,
            "w",
            &input("recreate", 2, "New authorized record"),
        )
        .await
        .unwrap();
    assert!(
        store
            .publishMemoryGeneration(&lease, 1003, &snapshot)
            .await
            .is_err()
    );
    let new = store
        .requestMemoryGeneration(&archive, "w", "new-build", &spec(), None)
        .await
        .unwrap();
    let newer = store
        .claimMemoryGeneration(1004, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(newer.id, new.target.generation);
    assert!(store.generationBatch(&lease, 1005).await.is_err());
    prepare(&store, &newer, 1005).await;
    let snapshot = seal(&store, &newer, 1005).await;
    store
        .publishMemoryGeneration(&newer, 1006, &snapshot)
        .await
        .unwrap();
}
#[tokio::test]
async fn revokedArchiveAndIncompleteManifestsCannotPublish() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    store
        .publishConfig("memoryArchives", 0, json!(archive))
        .await
        .unwrap();
    store
        .writeSource(&archive, "w", &input("first", 0, "Original"))
        .await
        .unwrap();
    store
        .requestMemoryGeneration(&archive, "w", "build", &spec(), None)
        .await
        .unwrap();
    let lease = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    prepare(&store, &lease, 1001).await;
    let snapshot = seal(&store, &lease, 1001).await;
    let mut revoked = archive.clone();
    revoked.revision = 2;
    revoked.workspaceIds = vec!["other".into()];
    store
        .publishConfig("memoryArchives", 1, json!(revoked))
        .await
        .unwrap();
    assert_eq!(
        store
            .publishMemoryGeneration(&lease, 1002, &snapshot)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert!(store.memoryGenerations(&archive, "w").await.is_err());
}
#[tokio::test]
async fn backupKeepsPreparedVectorsAndPublicationWhileIndexIsRebuildable() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    let archive = archive();
    let source = store
        .writeSource(
            &archive,
            "w",
            &input("first", 0, "Original source survives missing index"),
        )
        .await
        .unwrap();
    store
        .requestMemoryGeneration(&archive, "w", "build", &spec(), None)
        .await
        .unwrap();
    let lease = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let rows = prepare(&store, &lease, 1001).await;
    store.backup(&dir.path().join("backup")).await.unwrap();
    Store::restore(&dir.path().join("backup"), &dir.path().join("restore"))
        .await
        .unwrap();
    let restored = Store::open(&dir.path().join("restore")).await.unwrap();
    let lease = restored
        .claimMemoryGeneration(2001, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        restored.generationBatch(&lease, 2002).await.unwrap()[0].digest(),
        rows[0].digest()
    );
    assert_eq!(
        restored
            .readSource(&archive, "w", &source.source)
            .await
            .unwrap()
            .unwrap()
            .content,
        "Original source survives missing index"
    );
}

#[tokio::test]
async fn retryAndCancelPreserveStagedRowsAndFenceEveryPreviousLease() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    store
        .writeSource(&archive, "w", &input("first", 0, "Retained preparation"))
        .await
        .unwrap();
    store
        .requestMemoryGeneration(&archive, "w", "build", &spec(), None)
        .await
        .unwrap();
    let old = store
        .claimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let rows = prepare(&store, &old, 1001).await;
    store
        .failMemoryGeneration(&old, "memory.indexQuota", 1001)
        .await
        .unwrap();
    assert!(
        store
            .retryMemoryGeneration(&archive, "other", &old.id, old.epoch)
            .await
            .is_err()
    );
    let pending = store
        .retryMemoryGeneration(&archive, "w", &old.id, old.epoch)
        .await
        .unwrap();
    assert_eq!(pending.state, "pending");
    assert_eq!(pending.attempt, 0);
    assert!(
        store
            .retryMemoryGeneration(&archive, "w", &old.id, old.epoch)
            .await
            .is_err()
    );
    let current = store
        .claimMemoryGeneration(1002, 1000)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .acknowledgeGenerationBatch(&old, 1003, &rows)
            .await
            .is_err()
    );
    assert_eq!(
        store.generationBatch(&current, 1003).await.unwrap()[0].digest(),
        rows[0].digest()
    );
    let cancelled = store
        .cancelMemoryGeneration(&archive, "w", &current.id, current.epoch)
        .await
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert!(
        store
            .acknowledgeGenerationBatch(&current, 1004, &rows)
            .await
            .is_err()
    );
    assert!(
        store
            .claimMemoryGeneration(3000, 1000)
            .await
            .unwrap()
            .is_none()
    );
}
