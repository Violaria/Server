use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Digest,
    MemoryArchiveAccess::{CitationText, MemoryArchive},
};
use ArmillaryStore::Store;
use serde_json::json;

fn Space() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({
        "Id":"archive-a","Identity":{"Authority":"host-a","SpaceId":"project-a"},"Revision":1,
        "Scope":{"Kind":"Project","Key":"a"},"WorkspaceIds":["a"],
        "MaxSourceBytes":4096,"MaxTotalBytes":16384,"MaxVersions":20,
    }))
    .unwrap()
}
fn Write(Id: &str, Expected: u64, Text: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({
        "OperationId":Id,"SourceId":"source-a","ExpectedRevision":Expected,
        "Actor":"User","Provenance":{"Kind":"Document","RecordId":"original-file"},
        "MediaType":"text/markdown","Content":Text,
    }))
    .unwrap()
}
fn Delete(Expected: u64) -> MemorySourceDelete {
    MemorySourceDelete {
        OperationId: "delete-a".into(),
        SourceId: "source-a".into(),
        ExpectedRevision: Expected,
    }
}

#[tokio::test]
async fn OriginalsVersionsAndIdempotentReceiptsSurviveRestart() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let First = Write("First", 0, "# 原文\n端口 8642\n");
    let FirstVersion = Store.WriteSource(&Space, "a", &First).await.unwrap();
    let Second = Write("correct", 1, "# Correction\nPort 8643\n");
    let SecondVersion = Store.WriteSource(&Space, "a", &Second).await.unwrap();
    assert_eq!(SecondVersion.Source.Revision, 2);
    assert_eq!(FirstVersion.Source.Epoch, SecondVersion.Source.Epoch);
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store.WriteSource(&Space, "a", &First).await.unwrap(),
        FirstVersion
    );
    assert_eq!(
        Store
            .ReadSource(&Space, "a", &FirstVersion.Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        First.Content
    );
    assert_eq!(
        Store
            .ReadSource(&Space, "a", &SecondVersion.Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        Second.Content
    );
    assert_eq!(
        Store.SourceHead(&Space, "a", "source-a").await.unwrap(),
        Some(SecondVersion.clone())
    );
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let RestoredPath = Dir.path().join("restored");
    Store::Restore(&Backup, &RestoredPath).await.unwrap();
    let Restored = Store::Open(&RestoredPath).await.unwrap();
    assert_eq!(
        Restored.WriteSource(&Space, "a", &First).await.unwrap(),
        FirstVersion
    );
    assert_eq!(
        Restored
            .ReadSource(&Space, "a", &SecondVersion.Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        Second.Content
    );
}

#[tokio::test]
async fn ReusedOperationKeyChecksContentProvenanceAndMutationKind() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Input = Write("op", 0, "same");
    Store.WriteSource(&Space, "a", &Input).await.unwrap();
    for Changed in [
        Write("op", 0, "different"),
        MemorySourceWrite {
            Actor: MemorySourceActor::Assistant,
            ..Input.clone()
        },
        MemorySourceWrite {
            Provenance: MemorySourceProvenance {
                Web: None,
                Execution: None,
                RecordId: "other-file".into(),
                ..Input.Provenance.clone()
            },
            ..Input.clone()
        },
    ] {
        assert_eq!(
            Store
                .WriteSource(&Space, "a", &Changed)
                .await
                .unwrap_err()
                .Code,
            "Memory.ReceiptConflict"
        );
    }
    let mut Delete = Delete(1);
    Delete.OperationId = "op".into();
    assert_eq!(
        Store
            .DeleteSource(&Space, "a", &Delete)
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
    assert_eq!(
        Store
            .WriteSource(&Space, "a", &Write("new", 0, "stale"))
            .await
            .unwrap_err()
            .Code,
        "Memory.RevisionConflict"
    );
}

#[tokio::test]
async fn DeletionFencesAllOldVersionsEvenAfterRecreationAndReceiptRetry() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Input = Write("First", 0, "private original");
    let First = Store.WriteSource(&Space, "a", &Input).await.unwrap();
    let Second = Store
        .WriteSource(&Space, "a", &Write("Second", 1, "corrected"))
        .await
        .unwrap();
    let Deleted = Store.DeleteSource(&Space, "a", &Delete(2)).await.unwrap();
    assert_eq!(Deleted.Source.Revision, 3);
    assert_eq!(Deleted.Source.Epoch, 2);
    assert_eq!(Deleted.State, MemorySourceState::Deleted);
    assert_eq!(
        Store.DeleteSource(&Space, "a", &Delete(2)).await.unwrap(),
        Deleted
    );
    assert_eq!(Store.WriteSource(&Space, "a", &Input).await.unwrap(), First);
    assert!(
        Store
            .ReadSource(&Space, "a", &First.Source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .ReadSource(&Space, "a", &Second.Source)
            .await
            .unwrap()
            .is_none()
    );
    let Recreated = Store
        .WriteSource(&Space, "a", &Write("third", 3, "new original"))
        .await
        .unwrap();
    assert_eq!(Recreated.Source.Revision, 4);
    assert_eq!(Recreated.Source.Epoch, 2);
    assert!(
        Store
            .ReadSource(&Space, "a", &First.Source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .ReadSource(&Space, "a", &Deleted.Source)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .ReadSource(&Space, "a", &Recreated.Source)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn AuthoritativeIdentityAndWorkspaceIsolateEqualNamesAndOperationIds() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let FirstVersion = Store
        .WriteSource(&Space, "a", &Write("op", 0, "host A"))
        .await
        .unwrap();
    let mut Other = Space.clone();
    Other.Identity.Authority = "host-b".into();
    let SecondVersion = Store
        .WriteSource(&Other, "a", &Write("op", 0, "host B"))
        .await
        .unwrap();
    assert_eq!(SecondVersion.Source.Revision, 1);
    assert_eq!(
        Store
            .ReadSource(&Other, "a", &FirstVersion.Source)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert_eq!(
        Store
            .ReadSource(&Space, "b", &FirstVersion.Source)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert_eq!(
        Store
            .WriteSource(&Space, "b", &Write("bad", 1, "no"))
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert_eq!(
        Store
            .DeleteSource(&Space, "b", &Delete(1))
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert_eq!(
        Store
            .SourceHead(&Space, "b", "source-a")
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    Other.Identity = MemorySpaceIdentity {
        Authority: "host-a".into(),
        SpaceId: "project-b".into(),
    };
    assert!(
        Store
            .SourceHead(&Other, "a", "source-a")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn QuotasCountUtf8AndRetainedVersionsWithoutPreventingDeletion() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Space = Space();
    Space.MaxSourceBytes = 3;
    Space.MaxTotalBytes = 6;
    let First = Store
        .WriteSource(&Space, "a", &Write("First", 0, "星"))
        .await
        .unwrap();
    assert_eq!(First.Bytes, 3);
    assert_eq!(
        Store
            .WriteSource(&Space, "a", &Write("too-big", 1, "星月"))
            .await
            .unwrap_err()
            .Code,
        "Memory.Quota"
    );
    Store
        .WriteSource(&Space, "a", &Write("Second", 1, "月"))
        .await
        .unwrap();
    assert_eq!(
        Store
            .WriteSource(&Space, "a", &Write("Full", 2, "a"))
            .await
            .unwrap_err()
            .Code,
        "Memory.Quota"
    );
    Store.DeleteSource(&Space, "a", &Delete(2)).await.unwrap();
    assert!(
        Store
            .ReadSource(&Space, "a", &First.Source)
            .await
            .unwrap()
            .is_none()
    );
    Space.MaxVersions = 1;
    assert_eq!(
        Store
            .WriteSource(&Space, "a", &Write("full-count", 3, ""))
            .await
            .unwrap_err()
            .Code,
        "Memory.Quota"
    );
}

#[tokio::test]
async fn OnlyOneConcurrentExpectedRevisionCanCommit() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let FirstWrite = Write("a", 0, "A");
    let SecondWrite = Write("b", 0, "B");
    let (FirstResult, SecondResult) = tokio::join!(
        Store.WriteSource(&Space, "a", &FirstWrite),
        Store.WriteSource(&Space, "a", &SecondWrite)
    );
    assert_ne!(FirstResult.is_ok(), SecondResult.is_ok());
    assert_eq!(
        FirstResult.err().or(SecondResult.err()).unwrap().Code,
        "Memory.RevisionConflict"
    );
    assert_eq!(
        Store
            .SourceHead(&Space, "a", "source-a")
            .await
            .unwrap()
            .unwrap()
            .Source
            .Revision,
        1
    );
}

#[tokio::test]
async fn CitationChecksDigestExactIdentityUtf8AndOrderedRanges() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Version = Store
        .WriteSource(&Space, "a", &Write("First", 0, "星月abc"))
        .await
        .unwrap();
    let Doc = Store
        .ReadSource(&Space, "a", &Version.Source)
        .await
        .unwrap()
        .unwrap();
    let Citation = MemorySourceCitation {
        Source: Version.Source.clone(),
        Range: MemorySourceRange { Start: 0, End: 6 },
        ChunkId: None,
    };
    assert_eq!(CitationText(&Doc, &Citation).unwrap(), "星月");
    for (Start, End) in [(1, 6), (0, 4), (6, 3), (0, 99), (3, 3)] {
        assert!(
            CitationText(
                &Doc,
                &MemorySourceCitation {
                    Range: MemorySourceRange { Start, End },
                    ..Citation.clone()
                }
            )
            .is_err()
        );
    }
    let mut Forged = Citation.clone();
    Forged.Source.Digest = Digest(b"fake");
    assert!(CitationText(&Doc, &Forged).is_err());
    assert_eq!(
        Store
            .ReadSource(&Space, "a", &Forged.Source)
            .await
            .unwrap_err()
            .Code,
        "Memory.SourceInvalid"
    );
    let mut Corrupt = Doc.clone();
    Corrupt.Content = "changed".into();
    assert!(CitationText(&Corrupt, &Citation).is_err());
}
