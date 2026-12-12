use ArmillaryMemoryIndex::StructureChunker;
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Digest,
    MemoryArchiveAccess::MemoryArchive,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryGeneration::GenerationLease,
    MemoryIndexContracts::*,
};
use ArmillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;

fn Archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"archive","Identity":{"Authority":"Host","SpaceId":"Space"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":16384,"MaxVersions":100})).unwrap()
}
fn Spec() -> IndexSpec {
    IndexSpec {
        Chunking: Chunking::default(),
        Embedding: None,
    }
}
fn Input(Operation: &str, Expected: u64, Text: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({"OperationId":Operation,"SourceId":"doc","ExpectedRevision":Expected,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"d"},"MediaType":"text/markdown","Content":Text})).unwrap()
}
async fn Prepare(Store: &Store, Lease: &GenerationLease, Now: u64) -> Vec<IndexRow> {
    let Doc = Store
        .NextGenerationSource(Lease, Now)
        .await
        .unwrap()
        .unwrap();
    let Plan = StructureChunker.Chunk(&Doc, &Chunking::default()).unwrap();
    let Rows: Vec<_> = Plan
        .Chunks
        .into_iter()
        .map(|Chunk| IndexRow {
            Chunk: Chunk.Reference,
            Text: Chunk.Text,
            Kind: Doc.Version.Provenance.Kind.clone(),
            Actor: Doc.Version.Actor.clone(),
            Vector: None,
            Terms: None,
        })
        .collect();
    Store
        .PrepareGenerationSource(Lease, Now, &Doc, &Rows, &StructureChunker)
        .await
        .unwrap();
    Store
        .PrepareGenerationSource(Lease, Now, &Doc, &Rows, &StructureChunker)
        .await
        .unwrap();
    Rows
}
async fn Seal(Store: &Store, Lease: &GenerationLease, Now: u64) -> IndexSnapshot {
    let Build = Store.RenewMemoryGeneration(Lease, Now, 1000).await.unwrap();
    let Rows = Store.GenerationBatch(Lease, Now).await.unwrap();
    Store
        .AcknowledgeGenerationBatch(Lease, Now, &Rows)
        .await
        .unwrap();
    let Manifest: BTreeMap<_, _> = Store
        .GenerationManifest(Lease, Now)
        .await
        .unwrap()
        .into_iter()
        .collect();
    IndexSnapshot {
        Target: Build.Target,
        Version: 5,
        Rows: Manifest.len() as u64,
        ManifestDigest: Digest(&ArmillaryServerPorts::StableJson::ToVec(&Manifest).unwrap()),
    }
}
#[tokio::test]
async fn StagedEvidenceReceiptsAndPublicationRecoverWithoutResampling() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    let mut Work = Store
        .Subscribe(ArmillaryStore::Topic::MemoryWork)
        .await
        .unwrap();
    Store
        .WriteSource(&Archive, "w", &Input("First", 0, "# 记忆\nPort 7315\n"))
        .await
        .unwrap();
    // A source change is work for an index that follows the archive.
    tokio::time::timeout(std::time::Duration::from_secs(3), Work.Changed())
        .await
        .unwrap();
    let Build = Store
        .RequestMemoryGeneration(&Archive, "w", "rebuild", &Spec(), None)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Work.Changed())
        .await
        .unwrap();
    assert!(Build.Watermark > 0);
    assert_eq!(
        Store
            .RequestMemoryGeneration(&Archive, "w", "rebuild", &Spec(), None)
            .await
            .unwrap()
            .Target,
        Build.Target
    );
    let Lease = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    assert!(Store.GenerationManifest(&Lease, 1001).await.is_err());
    let Rows = Prepare(&Store, &Lease, 1001).await;
    assert_eq!(
        Store
            .GenerationBatch(&Lease, 1001)
            .await
            .unwrap()
            .iter()
            .find(|Row| Row.Chunk.Id == Rows[0].Chunk.Id)
            .unwrap()
            .Digest(),
        Rows[0].Digest()
    );
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert!(
        Store
            .ClaimMemoryGeneration(1500, 1000)
            .await
            .unwrap()
            .is_none()
    );
    let Newer = Store
        .ClaimMemoryGeneration(2001, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Newer.Epoch, Lease.Epoch + 1);
    assert!(
        Store
            .AcknowledgeGenerationBatch(&Lease, 2002, &Rows)
            .await
            .is_err()
    );
    assert!(
        Store
            .NextGenerationSource(&Newer, 2002)
            .await
            .unwrap()
            .is_none()
    );
    let Snapshot = Seal(&Store, &Newer, 2002).await;
    let mut Forged = Snapshot.clone();
    Forged.ManifestDigest = Digest(b"wrong");
    assert!(
        Store
            .PublishMemoryGeneration(&Newer, 2003, &Forged)
            .await
            .is_err()
    );
    assert!(
        Store
            .PublishedMemoryGeneration(&Archive, "w")
            .await
            .unwrap()
            .is_none()
    );
    Store
        .PublishMemoryGeneration(&Newer, 2003, &Snapshot)
        .await
        .unwrap();
    assert_eq!(
        Store
            .PublishedMemoryGeneration(&Archive, "w")
            .await
            .unwrap()
            .unwrap()
            .Snapshot
            .unwrap()
            .Version,
        5
    );
    assert!(
        Store
            .PublishedMemoryGeneration(&Archive, "other")
            .await
            .is_err()
    );
    let mut Different = Spec();
    Different.Chunking.MaxBytes = 1024;
    assert_eq!(
        Store
            .RequestMemoryGeneration(&Archive, "w", "rebuild", &Different, None)
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
}
#[tokio::test]
async fn DeletionEpochAndReplacementFenceLateWorkers() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Store
        .WriteSource(
            &Archive,
            "w",
            &Input("First", 0, "Never resurrect deleted evidence"),
        )
        .await
        .unwrap();
    Store
        .RequestMemoryGeneration(&Archive, "w", "first-build", &Spec(), None)
        .await
        .unwrap();
    let Lease = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    Prepare(&Store, &Lease, 1001).await;
    let Snapshot = Seal(&Store, &Lease, 1001).await;
    Store
        .DeleteSource(
            &Archive,
            "w",
            &MemorySourceDelete {
                OperationId: "delete".into(),
                SourceId: "doc".into(),
                ExpectedRevision: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .PublishMemoryGeneration(&Lease, 1002, &Snapshot)
            .await
            .unwrap_err()
            .Code,
        "Memory.IndexStale"
    );
    Store
        .WriteSource(
            &Archive,
            "w",
            &Input("recreate", 2, "New authorized record"),
        )
        .await
        .unwrap();
    assert!(
        Store
            .PublishMemoryGeneration(&Lease, 1003, &Snapshot)
            .await
            .is_err()
    );
    let New = Store
        .RequestMemoryGeneration(&Archive, "w", "new-build", &Spec(), None)
        .await
        .unwrap();
    let Newer = Store
        .ClaimMemoryGeneration(1004, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Newer.Id, New.Target.Generation);
    assert!(Store.GenerationBatch(&Lease, 1005).await.is_err());
    Prepare(&Store, &Newer, 1005).await;
    let Snapshot = Seal(&Store, &Newer, 1005).await;
    Store
        .PublishMemoryGeneration(&Newer, 1006, &Snapshot)
        .await
        .unwrap();
}
#[tokio::test]
async fn RevokedArchiveAndIncompleteManifestsCannotPublish() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Store
        .PublishConfig("MemoryArchives", 0, json!(Archive))
        .await
        .unwrap();
    Store
        .WriteSource(&Archive, "w", &Input("First", 0, "Original"))
        .await
        .unwrap();
    Store
        .RequestMemoryGeneration(&Archive, "w", "build", &Spec(), None)
        .await
        .unwrap();
    let Lease = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    Prepare(&Store, &Lease, 1001).await;
    let Snapshot = Seal(&Store, &Lease, 1001).await;
    let mut Revoked = Archive.clone();
    Revoked.Revision = 2;
    Revoked.WorkspaceIds = vec!["other".into()];
    Store
        .PublishConfig("MemoryArchives", 1, json!(Revoked))
        .await
        .unwrap();
    assert_eq!(
        Store
            .PublishMemoryGeneration(&Lease, 1002, &Snapshot)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert!(Store.MemoryGenerations(&Archive, "w").await.is_err());
}
#[tokio::test]
async fn BackupKeepsPreparedVectorsAndPublicationWhileIndexIsRebuildable() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Archive = Archive();
    let Source = Store
        .WriteSource(
            &Archive,
            "w",
            &Input("First", 0, "Original source survives missing index"),
        )
        .await
        .unwrap();
    Store
        .RequestMemoryGeneration(&Archive, "w", "build", &Spec(), None)
        .await
        .unwrap();
    let Lease = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let Rows = Prepare(&Store, &Lease, 1001).await;
    Store.Backup(&Dir.path().join("backup")).await.unwrap();
    Store::Restore(&Dir.path().join("backup"), &Dir.path().join("restore"))
        .await
        .unwrap();
    let Restored = Store::Open(&Dir.path().join("restore")).await.unwrap();
    let Lease = Restored
        .ClaimMemoryGeneration(2001, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Restored.GenerationBatch(&Lease, 2002).await.unwrap()[0].Digest(),
        Rows[0].Digest()
    );
    assert_eq!(
        Restored
            .ReadSource(&Archive, "w", &Source.Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        "Original source survives missing index"
    );
}

#[tokio::test]
async fn RetryAndCancelPreserveStagedRowsAndFenceEveryPreviousLease() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Store
        .WriteSource(&Archive, "w", &Input("First", 0, "Retained preparation"))
        .await
        .unwrap();
    Store
        .RequestMemoryGeneration(&Archive, "w", "build", &Spec(), None)
        .await
        .unwrap();
    let Old = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let Rows = Prepare(&Store, &Old, 1001).await;
    Store
        .FailMemoryGeneration(&Old, "Memory.IndexQuota", 1001)
        .await
        .unwrap();
    assert!(
        Store
            .RetryMemoryGeneration(&Archive, "other", &Old.Id, Old.Epoch)
            .await
            .is_err()
    );
    let Pending = Store
        .RetryMemoryGeneration(&Archive, "w", &Old.Id, Old.Epoch)
        .await
        .unwrap();
    assert_eq!(Pending.State, "Pending");
    assert_eq!(Pending.Attempt, 0);
    assert!(
        Store
            .RetryMemoryGeneration(&Archive, "w", &Old.Id, Old.Epoch)
            .await
            .is_err()
    );
    let Current = Store
        .ClaimMemoryGeneration(1002, 1000)
        .await
        .unwrap()
        .unwrap();
    assert!(
        Store
            .AcknowledgeGenerationBatch(&Old, 1003, &Rows)
            .await
            .is_err()
    );
    assert_eq!(
        Store.GenerationBatch(&Current, 1003).await.unwrap()[0].Digest(),
        Rows[0].Digest()
    );
    let Cancelled = Store
        .CancelMemoryGeneration(&Archive, "w", &Current.Id, Current.Epoch)
        .await
        .unwrap();
    assert_eq!(Cancelled.State, "Cancelled");
    assert!(
        Store
            .AcknowledgeGenerationBatch(&Current, 1004, &Rows)
            .await
            .is_err()
    );
    assert!(
        Store
            .ClaimMemoryGeneration(3000, 1000)
            .await
            .unwrap()
            .is_none()
    );
}
