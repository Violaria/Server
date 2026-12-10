use ArmillaryCore::{
    digest,
    MemoryArchiveAccess::{MemoryArchive, citationText},
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

fn space() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({
        "id":"archive-a","identity":{"authority":"host-a","spaceId":"project-a"},"revision":1,
        "scope":{"kind":"project","key":"a"},"workspaceIds":["a"],
        "maxSourceBytes":4096,"maxTotalBytes":16384,"maxVersions":20,
    }))
    .unwrap()
}
fn write(id: &str, expected: u64, text: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({
        "operationId":id,"sourceId":"source-a","expectedRevision":expected,
        "actor":"user","provenance":{"kind":"document","recordId":"original-file"},
        "mediaType":"text/markdown","content":text,
    }))
    .unwrap()
}
fn delete(expected: u64) -> MemorySourceDelete {
    MemorySourceDelete {
        operationId: "delete-a".into(),
        sourceId: "source-a".into(),
        expectedRevision: expected,
    }
}

#[tokio::test]
async fn originalsVersionsAndIdempotentReceiptsSurviveRestart() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let first = write("first", 0, "# 原文\n端口 8642\n");
    let firstVersion = store.writeSource(&space, "a", &first).await.unwrap();
    let second = write("correct", 1, "# Correction\nPort 8643\n");
    let secondVersion = store.writeSource(&space, "a", &second).await.unwrap();
    assert_eq!(secondVersion.source.revision, 2);
    assert_eq!(firstVersion.source.epoch, secondVersion.source.epoch);
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        store.writeSource(&space, "a", &first).await.unwrap(),
        firstVersion
    );
    assert_eq!(
        store
            .readSource(&space, "a", &firstVersion.source)
            .await
            .unwrap()
            .unwrap()
            .content,
        first.content
    );
    assert_eq!(
        store
            .readSource(&space, "a", &secondVersion.source)
            .await
            .unwrap()
            .unwrap()
            .content,
        second.content
    );
    assert_eq!(
        store.sourceHead(&space, "a", "source-a").await.unwrap(),
        Some(secondVersion.clone())
    );
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restoredPath = dir.path().join("restored");
    Store::restore(&backup, &restoredPath).await.unwrap();
    let restored = Store::open(&restoredPath).await.unwrap();
    assert_eq!(
        restored.writeSource(&space, "a", &first).await.unwrap(),
        firstVersion
    );
    assert_eq!(
        restored
            .readSource(&space, "a", &secondVersion.source)
            .await
            .unwrap()
            .unwrap()
            .content,
        second.content
    );
}

#[tokio::test]
async fn reusedOperationKeyChecksContentProvenanceAndMutationKind() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let input = write("op", 0, "same");
    store.writeSource(&space, "a", &input).await.unwrap();
    for changed in [
        write("op", 0, "different"),
        MemorySourceWrite {
            actor: MemorySourceActor::Assistant,
            ..input.clone()
        },
        MemorySourceWrite {
            provenance: MemorySourceProvenance {
                web: None,
                execution: None,
                recordId: "other-file".into(),
                ..input.provenance.clone()
            },
            ..input.clone()
        },
    ] {
        assert_eq!(
            store
                .writeSource(&space, "a", &changed)
                .await
                .unwrap_err()
                .code,
            "memory.receiptConflict"
        );
    }
    let mut delete = delete(1);
    delete.operationId = "op".into();
    assert_eq!(
        store
            .deleteSource(&space, "a", &delete)
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
    assert_eq!(
        store
            .writeSource(&space, "a", &write("new", 0, "stale"))
            .await
            .unwrap_err()
            .code,
        "memory.revisionConflict"
    );
}

#[tokio::test]
async fn deletionFencesAllOldVersionsEvenAfterRecreationAndReceiptRetry() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let input = write("first", 0, "private original");
    let first = store.writeSource(&space, "a", &input).await.unwrap();
    let second = store
        .writeSource(&space, "a", &write("second", 1, "corrected"))
        .await
        .unwrap();
    let deleted = store.deleteSource(&space, "a", &delete(2)).await.unwrap();
    assert_eq!(deleted.source.revision, 3);
    assert_eq!(deleted.source.epoch, 2);
    assert_eq!(deleted.state, MemorySourceState::Deleted);
    assert_eq!(
        store.deleteSource(&space, "a", &delete(2)).await.unwrap(),
        deleted
    );
    assert_eq!(store.writeSource(&space, "a", &input).await.unwrap(), first);
    assert!(
        store
            .readSource(&space, "a", &first.source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .readSource(&space, "a", &second.source)
            .await
            .unwrap()
            .is_none()
    );
    let recreated = store
        .writeSource(&space, "a", &write("third", 3, "new original"))
        .await
        .unwrap();
    assert_eq!(recreated.source.revision, 4);
    assert_eq!(recreated.source.epoch, 2);
    assert!(
        store
            .readSource(&space, "a", &first.source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .readSource(&space, "a", &deleted.source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .readSource(&space, "a", &recreated.source)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn authoritativeIdentityAndWorkspaceIsolateEqualNamesAndOperationIds() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let firstVersion = store
        .writeSource(&space, "a", &write("op", 0, "host A"))
        .await
        .unwrap();
    let mut other = space.clone();
    other.identity.authority = "host-b".into();
    let secondVersion = store
        .writeSource(&other, "a", &write("op", 0, "host B"))
        .await
        .unwrap();
    assert_eq!(secondVersion.source.revision, 1);
    assert_eq!(
        store
            .readSource(&other, "a", &firstVersion.source)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert_eq!(
        store
            .readSource(&space, "b", &firstVersion.source)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert_eq!(
        store
            .writeSource(&space, "b", &write("bad", 1, "no"))
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert_eq!(
        store
            .deleteSource(&space, "b", &delete(1))
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert_eq!(
        store
            .sourceHead(&space, "b", "source-a")
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    other.identity = MemorySpaceIdentity {
        authority: "host-a".into(),
        spaceId: "project-b".into(),
    };
    assert!(
        store
            .sourceHead(&other, "a", "source-a")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn quotasCountUtf8AndRetainedVersionsWithoutPreventingDeletion() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut space = space();
    space.maxSourceBytes = 3;
    space.maxTotalBytes = 6;
    let first = store
        .writeSource(&space, "a", &write("first", 0, "星"))
        .await
        .unwrap();
    assert_eq!(first.bytes, 3);
    assert_eq!(
        store
            .writeSource(&space, "a", &write("too-big", 1, "星月"))
            .await
            .unwrap_err()
            .code,
        "memory.quota"
    );
    store
        .writeSource(&space, "a", &write("second", 1, "月"))
        .await
        .unwrap();
    assert_eq!(
        store
            .writeSource(&space, "a", &write("full", 2, "a"))
            .await
            .unwrap_err()
            .code,
        "memory.quota"
    );
    store.deleteSource(&space, "a", &delete(2)).await.unwrap();
    assert!(
        store
            .readSource(&space, "a", &first.source)
            .await
            .unwrap()
            .is_none()
    );
    space.maxVersions = 1;
    assert_eq!(
        store
            .writeSource(&space, "a", &write("full-count", 3, ""))
            .await
            .unwrap_err()
            .code,
        "memory.quota"
    );
}

#[tokio::test]
async fn onlyOneConcurrentExpectedRevisionCanCommit() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let firstWrite = write("a", 0, "A");
    let secondWrite = write("b", 0, "B");
    let (firstResult, secondResult) = tokio::join!(
        store.writeSource(&space, "a", &firstWrite),
        store.writeSource(&space, "a", &secondWrite)
    );
    assert_ne!(firstResult.is_ok(), secondResult.is_ok());
    assert_eq!(
        firstResult.err().or(secondResult.err()).unwrap().code,
        "memory.revisionConflict"
    );
    assert_eq!(
        store
            .sourceHead(&space, "a", "source-a")
            .await
            .unwrap()
            .unwrap()
            .source
            .revision,
        1
    );
}

#[tokio::test]
async fn citationChecksDigestExactIdentityUtf8AndOrderedRanges() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let space = space();
    let version = store
        .writeSource(&space, "a", &write("first", 0, "星月abc"))
        .await
        .unwrap();
    let doc = store
        .readSource(&space, "a", &version.source)
        .await
        .unwrap()
        .unwrap();
    let citation = MemorySourceCitation {
        source: version.source.clone(),
        range: MemorySourceRange { start: 0, end: 6 },
        chunkId: None,
    };
    assert_eq!(citationText(&doc, &citation).unwrap(), "星月");
    for (start, end) in [(1, 6), (0, 4), (6, 3), (0, 99), (3, 3)] {
        assert!(
            citationText(
                &doc,
                &MemorySourceCitation {
                    range: MemorySourceRange { start, end },
                    ..citation.clone()
                }
            )
            .is_err()
        );
    }
    let mut forged = citation.clone();
    forged.source.digest = digest(b"fake");
    assert!(citationText(&doc, &forged).is_err());
    assert_eq!(
        store
            .readSource(&space, "a", &forged.source)
            .await
            .unwrap_err()
            .code,
        "memory.sourceInvalid"
    );
    let mut corrupt = doc.clone();
    corrupt.content = "changed".into();
    assert!(citationText(&corrupt, &citation).is_err());
}
