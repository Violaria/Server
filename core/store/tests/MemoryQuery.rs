use ArmillaryMemoryIndex::StructureChunker;
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Digest,
    MemoryArchiveAccess::MemoryArchive,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
    MemoryQuery::*,
    MemoryRetrieval::Fuse,
};
use ArmillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;

fn Archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"archive","Identity":{"Authority":"Host","SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap()
}
fn Request(Operation: &str) -> MemoryRecallRequest {
    serde_json::from_value(json!({"OperationId":Operation,"Query":"7315","Plan":{"LexicalCandidates":20,"DenseCandidates":0,"ResultLimit":20,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":false,"NeighborChunks":0,"MaxEvidenceBytes":4096}})).unwrap()
}
async fn Fixture() -> (
    tempfile::TempDir,
    Store,
    MemoryArchiveDefinition,
    Vec<IndexRow>,
) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Store
        .PublishConfig("MemoryArchives", 0, json!(Archive))
        .await
        .unwrap();
    for Id in ["First", "Second"] {
        Store.WriteSource(&Archive,"w",&serde_json::from_value(json!({"OperationId":Id,"SourceId":Id,"ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":Id},"MediaType":"text/plain","Content":format!("port 7315 {Id} 原文\n")})).unwrap()).await.unwrap();
    }
    let Spec = IndexSpec {
        Chunking: Chunking::default(),
        Embedding: None,
    };
    let Build = Store
        .RequestMemoryGeneration(&Archive, "w", "Index", &Spec, None)
        .await
        .unwrap();
    let Lease = Store
        .ClaimMemoryGeneration(1000, 1000)
        .await
        .unwrap()
        .unwrap();
    let mut All = vec![];
    while let Some(Doc) = Store.NextGenerationSource(&Lease, 1001).await.unwrap() {
        let Rows: Vec<_> = StructureChunker
            .Chunk(&Doc, &Spec.Chunking)
            .unwrap()
            .Chunks
            .into_iter()
            .map(|Chunk| IndexRow {
                Chunk: Chunk.Reference,
                Text: Chunk.Text,
                Actor: Doc.Version.Actor.clone(),
                Kind: Doc.Version.Provenance.Kind.clone(),
                Vector: None,
                Terms: None,
            })
            .collect();
        Store
            .PrepareGenerationSource(&Lease, 1001, &Doc, &Rows, &StructureChunker)
            .await
            .unwrap();
        All.extend(Rows);
    }
    Store
        .AcknowledgeGenerationBatch(&Lease, 1001, &All)
        .await
        .unwrap();
    let Manifest: BTreeMap<_, _> = All
        .iter()
        .map(|Row| (Row.Chunk.Id.clone(), Row.Digest()))
        .collect();
    Store
        .PublishMemoryGeneration(
            &Lease,
            1001,
            &IndexSnapshot {
                Target: Build.Target,
                Version: 7,
                Rows: All.len() as u64,
                ManifestDigest: Digest(
                    &ArmillaryServerPorts::StableJson::ToVec(&Manifest).unwrap(),
                ),
            },
        )
        .await
        .unwrap();
    (Dir, Store, Archive, All)
}
fn Ranking(Rows: &[IndexRow]) -> QueryRanking {
    let Request = Request("q");
    QueryRanking {
        Candidates: Fuse(
            &FusionPlan(&Request.Plan),
            Rows.iter()
                .enumerate()
                .map(|(Index, Row)| IndexCandidate {
                    Chunk: Row.Chunk.clone(),
                    Score: 100.0 - Index as f64,
                })
                .collect(),
            vec![],
        )
        .unwrap(),
        Stages: vec![
            Stage("Lexical", Rows.len(), None),
            Stage("Fusion", Rows.len(), None),
        ],
        Discarded: 0,
        Truncated: false,
    }
}
#[tokio::test]
async fn FrozenQueriesSurviveReopenAndRedactDeletedOrCorrectedSources() {
    let (Dir, Store, Archive, Rows) = Fixture().await;
    let RecallRequest = Request("q");
    let mut Queries = Store
        .Subscribe(ArmillaryStore::Topic::MemoryQueries)
        .await
        .unwrap();
    let Query = Store
        .RequestMemoryQuery(&Archive, "w", &RecallRequest, None)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Queries.Changed())
        .await
        .unwrap();
    assert_eq!(
        Store
            .RequestMemoryQuery(&Archive, "w", &RecallRequest, None)
            .await
            .unwrap()
            .Id,
        Query.Id
    );
    let mut Conflict = RecallRequest.clone();
    Conflict.Query = "different".into();
    assert_eq!(
        Store
            .RequestMemoryQuery(&Archive, "w", &Conflict, None)
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
    assert!(
        Store
            .MemoryQuery(&Archive, "other", &Query.Id)
            .await
            .is_err()
    );
    let Lease = Store.ClaimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    let Ranked = Ranking(&Rows);
    Store
        .CheckpointMemoryQuery(&Lease, 2001, "Ranked", &Ranked)
        .await
        .unwrap();
    let mut Different = Ranked.clone();
    Different.Candidates.reverse();
    assert_eq!(
        Store
            .CheckpointMemoryQuery(&Lease, 2001, "Ranked", &Different)
            .await
            .unwrap_err()
            .Code,
        "Memory.QueryResampled"
    );
    Store.PublishMemoryQuery(&Lease, 2001).await.unwrap();
    Store.Close().await;
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Receipt = Store
        .MemoryQuery(&Archive, "w", &Query.Id)
        .await
        .unwrap()
        .Receipt
        .unwrap();
    assert_eq!(Receipt.IndexVersion, Some(7));
    assert_eq!(Receipt.Matches.len(), 2);
    let Page = MemoryQueryPageRequest {
        QueryId: Query.Id.clone(),
        Offset: 0,
        Limit: 1,
    };
    let First = Store.MemoryQueryPage(&Archive, "w", &Page).await.unwrap();
    assert_eq!(First.NextOffset, Some(1));
    assert_eq!(First.Items.len(), 1);
    assert!(First.Items[0].Content.contains("7315"));
    let Deleted = &Receipt.Matches[0].Citation.Source;
    Store
        .DeleteSource(
            &Archive,
            "w",
            &MemorySourceDelete {
                OperationId: "delete".into(),
                SourceId: Deleted.SourceId.clone(),
                ExpectedRevision: Deleted.Revision,
            },
        )
        .await
        .unwrap();
    let Hidden = Store.MemoryQueryPage(&Archive, "w", &Page).await.unwrap();
    assert!(Hidden.Items.is_empty());
    assert_eq!(Hidden.Withheld, 1);
    assert_eq!(Hidden.NextOffset, Some(1));
    assert_eq!(Hidden.Receipt.Matches.len(), 1);
    let Other = &Receipt.Matches[1].Citation.Source;
    Store.WriteSource(&Archive,"w",&serde_json::from_value(json!({"OperationId":"correct","SourceId":Other.SourceId,"ExpectedRevision":1,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"correct"},"MediaType":"text/plain","Content":"correct port 8888"})).unwrap()).await.unwrap();
    let Second = Store
        .MemoryQueryPage(&Archive, "w", &MemoryQueryPageRequest { Offset: 1, ..Page })
        .await
        .unwrap();
    assert!(Second.Items.is_empty());
    assert_eq!(Second.Withheld, 1);
    assert!(Second.NextOffset.is_none());
    assert!(Second.Receipt.Matches.is_empty());
    assert!(
        Store
            .RequestMemoryQuery(&Archive, "w", &RecallRequest, None)
            .await
            .unwrap()
            .Receipt
            .unwrap()
            .Matches
            .is_empty()
    );
    assert!(
        Store
            .ReadMemoryCitation(
                &Archive,
                "w",
                &MemoryCitationRead {
                    Citation: Receipt.Matches[1].Citation.clone(),
                    MaxBytes: 4096
                }
            )
            .await
            .unwrap()
            .is_none()
    );
    // A new generation does not move an existing operation's pinned index.
    Store
        .RequestMemoryGeneration(
            &Archive,
            "w",
            "new-index",
            &IndexSpec {
                Chunking: Chunking::default(),
                Embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .RequestMemoryQuery(&Archive, "w", &RecallRequest, None)
            .await
            .unwrap()
            .GenerationId,
        Query.GenerationId
    );
}
#[tokio::test]
async fn QueryLeasesFenceLateWorkAndUncertainModelCallsNeverResample() {
    let (_Dir, Store, Archive, _Rows) = Fixture().await;
    let Query = Store
        .RequestMemoryQuery(&Archive, "w", &Request("Uncertain"), None)
        .await
        .unwrap();
    let First = Store.ClaimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    Store
        .BeginMemoryQueryModel(&First, 2001, "Vector")
        .await
        .unwrap();
    assert!(Store.ClaimMemoryQuery(3001, 1000).await.unwrap().is_none());
    let Failed = Store.MemoryQuery(&Archive, "w", &Query.Id).await.unwrap();
    assert_eq!(Failed.State, MemoryQueryState::Failed);
    assert_eq!(Failed.ErrorCode.as_deref(), Some("Memory.QueryUncertain"));
    assert_eq!(
        Store
            .MutateMemoryQuery(&Archive, "w", &Query.Id, Failed.LeaseEpoch, true)
            .await
            .unwrap_err()
            .Code,
        "Memory.QueryUncertain"
    );
    assert!(
        Store
            .CheckpointMemoryQuery(
                &First,
                3001,
                "Vector",
                &QueryVector {
                    Vector: None,
                    Reason: None
                }
            )
            .await
            .is_err()
    );
    let Query = Store
        .RequestMemoryQuery(&Archive, "w", &Request("recoverable"), None)
        .await
        .unwrap();
    let First = Store.ClaimMemoryQuery(4000, 1000).await.unwrap().unwrap();
    Store
        .CheckpointMemoryQuery(
            &First,
            4001,
            "Vector",
            &QueryVector {
                Vector: None,
                Reason: Some("Disabled".into()),
            },
        )
        .await
        .unwrap();
    let Second = Store.ClaimMemoryQuery(5001, 1000).await.unwrap().unwrap();
    assert_eq!(Second.Id, Query.Id);
    assert!(Second.Epoch > First.Epoch);
    assert!(Store.RenewMemoryQuery(&First, 5002, 1000).await.is_err());
    let Work = Store.RenewMemoryQuery(&Second, 5002, 1000).await.unwrap();
    assert!(Work.Checkpoint::<QueryVector>("Vector").unwrap().is_some());
    Store
        .MutateMemoryQuery(&Archive, "w", &Query.Id, Second.Epoch, false)
        .await
        .unwrap();
    assert!(Store.PublishMemoryQuery(&Second, 5003).await.is_err());
}
#[tokio::test]
async fn CandidateIdentityFiltersAndCurrentAclAreEnforcedAtEveryRead() {
    let (_Dir, Store, Archive, Rows) = Fixture().await;
    let mut RecallRequest = Request("filtered");
    RecallRequest.Filter = Some(MemorySourceFilter {
        SourceIds: Some(vec!["First".into()]),
        Kind: None,
        Actor: Some(MemorySourceActor::User),
    });
    let Query = Store
        .RequestMemoryQuery(&Archive, "w", &RecallRequest, None)
        .await
        .unwrap();
    let Lease = Store.ClaimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    let Ranked = Ranking(&Rows);
    assert!(
        Store
            .MemoryQueryCandidates(&Lease, 2001, &Ranked.Candidates)
            .await
            .is_err()
    );
    let First = Ranked
        .Candidates
        .iter()
        .find(|Row| Row.Chunk.Source.SourceId == "First")
        .unwrap()
        .clone();
    assert_eq!(
        Store
            .MemoryQueryCandidates(&Lease, 2001, std::slice::from_ref(&First))
            .await
            .unwrap()
            .len(),
        1
    );
    let mut Corrupt = First.clone();
    Corrupt.Chunk.Range.End -= 1;
    assert!(
        Store
            .MemoryQueryCandidates(&Lease, 2001, &[Corrupt])
            .await
            .is_err()
    );
    let mut Other = Archive.clone();
    Other.Identity.SpaceId = "other".into();
    assert!(Store.MemoryQuery(&Other, "w", &Query.Id).await.is_err());
    let mut Revoked = Archive.clone();
    Revoked.Revision = 2;
    Revoked.WorkspaceIds = vec!["another".into()];
    Store
        .PublishConfig("MemoryArchives", 1, json!(Revoked))
        .await
        .unwrap();
    assert!(Store.MemoryQuery(&Archive, "w", &Query.Id).await.is_err());
    assert!(
        Store
            .MemoryQueryCandidates(&Lease, 2001, &[First])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn CleanupIsFencedByResumableQueriesAndPreservesReadyPages() {
    let (_Dir, Store, Archive, Rows) = Fixture().await;
    let Query = Store
        .RequestMemoryQuery(&Archive, "w", &Request("pinned"), None)
        .await
        .unwrap();
    let Spec = IndexSpec {
        Chunking: Chunking::default(),
        Embedding: None,
    };
    let New = Store
        .RequestMemoryGeneration(&Archive, "w", "new", &Spec, None)
        .await
        .unwrap();
    let Lease = Store
        .ClaimMemoryGeneration(2000, 1000)
        .await
        .unwrap()
        .unwrap();
    while let Some(Doc) = Store.NextGenerationSource(&Lease, 2001).await.unwrap() {
        let Selected: Vec<_> = Rows
            .iter()
            .filter(|Row| Row.Chunk.Source == Doc.Version.Source)
            .cloned()
            .collect();
        Store
            .PrepareGenerationSource(&Lease, 2001, &Doc, &Selected, &StructureChunker)
            .await
            .unwrap();
    }
    Store
        .AcknowledgeGenerationBatch(&Lease, 2001, &Rows)
        .await
        .unwrap();
    let Manifest: BTreeMap<_, _> = Rows
        .iter()
        .map(|Row| (Row.Chunk.Id.clone(), Row.Digest()))
        .collect();
    Store
        .PublishMemoryGeneration(
            &Lease,
            2001,
            &IndexSnapshot {
                Target: New.Target,
                Version: 8,
                Rows: Rows.len() as u64,
                ManifestDigest: Digest(
                    &ArmillaryServerPorts::StableJson::ToVec(&Manifest).unwrap(),
                ),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .RequestMemoryIndexCleanup(&Archive, "w")
            .await
            .unwrap(),
        0
    );
    let QueryLease = Store.ClaimMemoryQuery(2000, 1000).await.unwrap().unwrap();
    Store
        .CheckpointMemoryQuery(&QueryLease, 2001, "Ranked", &Ranking(&Rows))
        .await
        .unwrap();
    Store.PublishMemoryQuery(&QueryLease, 2001).await.unwrap();
    assert_eq!(
        Store
            .RequestMemoryIndexCleanup(&Archive, "w")
            .await
            .unwrap(),
        1
    );
    let (Old, Target) = Store.ClaimMemoryIndexCleanup(3000).await.unwrap().unwrap();
    assert_eq!(Target.as_ref().unwrap().Generation, Query.GenerationId);
    let (Fresh, _) = Store.ClaimMemoryIndexCleanup(34000).await.unwrap().unwrap();
    assert!(Fresh.Epoch > Old.Epoch);
    assert!(
        Store
            .FinishMemoryIndexCleanup(&Old, 34001, None)
            .await
            .is_err()
    );
    Store
        .FinishMemoryIndexCleanup(&Fresh, 34001, None)
        .await
        .unwrap();
    assert!(
        Store
            .MemoryGenerations(&Archive, "w")
            .await
            .unwrap()
            .iter()
            .any(|Build| Build.Target.Generation == Query.GenerationId
                && Build.State == "Retired"
                && Build.Snapshot.is_none())
    );
    assert_eq!(
        Store
            .RequestMemoryIndexCleanup(&Archive, "w")
            .await
            .unwrap(),
        0
    );
    let Old = Store
        .RequestMemoryGeneration(&Archive, "w", "Index", &Spec, None)
        .await
        .unwrap();
    assert_eq!(Old.State, "Retired");
    assert!(Old.Snapshot.is_none());
    assert_eq!(
        Store
            .MemoryQueryPage(
                &Archive,
                "w",
                &MemoryQueryPageRequest {
                    QueryId: Query.Id,
                    Offset: 0,
                    Limit: 2
                }
            )
            .await
            .unwrap()
            .Items
            .len(),
        2
    );
}
