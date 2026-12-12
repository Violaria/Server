use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::{MemoryChunks::Chunking, MemoryIndexContracts::IndexSnapshot};
use serde_json::json;
use std::time::Duration;

async fn IndexReady(Host: &Host, Archive: &VersionRef, Id: &str) -> IndexSnapshot {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let Builds = Host.Memory.MemoryIndexBuilds(Archive, "w").await.unwrap();
            let Build = Builds
                .iter()
                .find(|Build| Build.Target.Generation == Id)
                .unwrap();
            assert_ne!(Build.State, "Failed", "{:?}", Build.ErrorCode);
            if let Some(Snapshot) = &Build.Snapshot {
                break Snapshot.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
async fn QueryReady(Host: &Host, Archive: &VersionRef, Id: &str) -> MemoryQueryReceipt {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let Query = Host.MemoryQuery(Archive, "w", Id).await.unwrap();
            assert_ne!(
                Query.State,
                MemoryQueryState::Failed,
                "{:?}",
                Query.ErrorCode
            );
            if let Some(Receipt) = Query.Receipt {
                break Receipt;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn Request(Operation: &str, Parent: bool, Neighbors: u64, Bytes: u64) -> MemoryRecallRequest {
    serde_json::from_value(json!({"OperationId":Operation,"Query":"9721","Plan":{"LexicalCandidates":20,"DenseCandidates":0,"ResultLimit":20,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":Parent,"NeighborChunks":Neighbors,"MaxEvidenceBytes":Bytes}})).unwrap()
}
async fn AssertChildExpansionStaysWithinTheByteLimit(Host: &Host, Revision: &VersionRef) {
    let ChildQuery = Host
        .RecallMemory(Revision, "w", Request("Child", true, 0, 128))
        .await
        .unwrap();
    QueryReady(Host, Revision, &ChildQuery.Id).await;
    let Child = Host
        .MemoryQueryPage(
            Revision,
            "w",
            MemoryQueryPageRequest {
                QueryId: ChildQuery.Id,
                Offset: 0,
                Limit: 20,
            },
        )
        .await
        .unwrap();
    assert!(!Child.Items.is_empty());
    assert!(Child.Items.iter().all(|Item| Item.Expansion == "Child"));
    assert!(
        Child
            .Items
            .iter()
            .map(|Item| Item.Content.len())
            .sum::<usize>()
            <= 128
    );
    assert!(Child.NextOffset.is_some());
}
async fn AssertNeighborExpansionIsReturned(Host: &Host, Revision: &VersionRef) {
    let NeighborsQuery = Host
        .RecallMemory(Revision, "w", Request("neighbors", false, 2, 4096))
        .await
        .unwrap();
    QueryReady(Host, Revision, &NeighborsQuery.Id).await;
    let Neighbors = Host
        .MemoryQueryPage(
            Revision,
            "w",
            MemoryQueryPageRequest {
                QueryId: NeighborsQuery.Id,
                Offset: 0,
                Limit: 1,
            },
        )
        .await
        .unwrap();
    assert!(
        Neighbors
            .Items
            .iter()
            .any(|Item| Item.Expansion == "Neighbor")
    );
}
async fn AssertCitationReadsFollowScalarBoundaries(
    Host: &Host,
    Revision: &VersionRef,
    Source: &MemorySourceRef,
) {
    let mut Bad = MemoryCitationRead {
        Citation: MemorySourceCitation {
            Source: Source.clone(),
            Range: MemorySourceRange { Start: 3, End: 5 },
            ChunkId: None,
        },
        MaxBytes: 100,
    };
    assert!(
        Host.ReadMemoryCitation(Revision, "w", Bad.clone())
            .await
            .is_err()
    ); // inside a Chinese UTF-8 scalar
    Bad.Citation.Range = MemorySourceRange { Start: 2, End: 8 };
    assert_eq!(
        Host.ReadMemoryCitation(Revision, "w", Bad)
            .await
            .unwrap()
            .unwrap()
            .Content,
        "星月"
    );
}
#[tokio::test]
async fn SourceRecallExpandsOriginalsWithByteLimitsAndSurvivesIndexLossAndRestore() {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(
        json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()}}),
    )
    .unwrap();
    let Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"a","Identity":{"Authority":Host.HostId,"SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"Project"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "MemoryArchives",
        0,
        json!(Archive),
    )
    .await
    .unwrap();
    let Revision = VersionRef {
        Id: "a".into(),
        Revision: 1,
    };
    let Text = format!(
        "# 星月\n\n{}\n",
        "Port 9721 原文保持字节范围，Alpha_73 Memoria stellarum. ".repeat(12)
    );
    let Source=Host.ImportMemorySource(&Revision,"w",serde_json::from_value(json!({"OperationId":"Import","SourceId":"Manual","ExpectedRevision":0,"Actor":"External","Provenance":{"Kind":"Document","RecordId":"note"},"MediaType":"text/markdown","Content":Text})).unwrap()).await.unwrap();
    let Chunking = Chunking {
        MaxBytes: 128,
        OverlapBytes: 16,
        MaxChunks: 100,
    };
    let Build = Host
        .RebuildMemoryIndex(&Revision, "w", "build", Some(Chunking), None)
        .await
        .unwrap();
    IndexReady(&Host, &Revision, &Build.Target.Generation).await;
    let RecallRequest = Request("Parent", true, 2, 4096);
    let Query = Host
        .RecallMemory(&Revision, "w", RecallRequest.clone())
        .await
        .unwrap();
    let Receipt = QueryReady(&Host, &Revision, &Query.Id).await;
    assert!(!Receipt.Matches.is_empty());
    assert!(Receipt.Stages.iter().any(|Stage| Stage.Name == "Vector"
        && Stage.State == MemoryIndexStageState::Unavailable
        && Stage.Reason.as_deref() == Some("Disabled")));
    let Page = MemoryQueryPageRequest {
        QueryId: Query.Id.clone(),
        Offset: 0,
        Limit: 1,
    };
    let Expanded = Host
        .MemoryQueryPage(&Revision, "w", Page.clone())
        .await
        .unwrap();
    assert!(Expanded.Items.iter().any(|Item| Item.Expansion == "Parent"));
    for Snippet in &Expanded.Items {
        assert_eq!(
            Snippet.Content,
            Text[Snippet.Citation.Range.Start as usize..Snippet.Citation.Range.End as usize]
        );
        assert_eq!(Snippet.Actor, MemorySourceActor::External);
        assert_eq!(Snippet.Kind, MemorySourceKind::Document);
    }
    AssertChildExpansionStaysWithinTheByteLimit(&Host, &Revision).await;
    AssertNeighborExpansionIsReturned(&Host, &Revision).await;
    AssertCitationReadsFollowScalarBoundaries(&Host, &Revision, &Source.Source).await;
    assert!(
        Host.Sessions(&ArmillaryServerCore::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    let Backup = Dir.path().join("backup");
    Host.Store.Backup(&Backup).await.unwrap();
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    tokio::fs::remove_dir_all(Config.DataDir.join("memory-index"))
        .await
        .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Host.InspectMemoryIndex(&Revision, "w")
            .await
            .unwrap_err()
            .Code,
        "Memory.IndexCorrupt"
    );
    assert!(
        Host.InspectMemoryIndex(&Revision, "w")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Host.MemoryIndexBuilds(&Revision, "w").await.unwrap()[0]
            .ErrorCode
            .as_deref(),
        Some("Memory.IndexCorrupt")
    );

    // Frozen pages need authoritative archive and checkpoints, not an index or model.
    assert_eq!(
        Host.MemoryQueryPage(&Revision, "w", Page.clone())
            .await
            .unwrap(),
        Expanded
    );
    assert_eq!(
        Host.RecallMemory(&Revision, "w", RecallRequest)
            .await
            .unwrap()
            .Receipt
            .unwrap(),
        Receipt
    );
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    let Restored = Dir.path().join("restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Config: HostConfig =
        serde_json::from_value(json!({"DataDir":Restored,"Workspaces":{"w":Dir.path()}})).unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Host.MemoryQueryPage(&Revision, "w", Page).await.unwrap(),
        Expanded
    );
    Host.DeleteMemorySource(
        &Revision,
        "w",
        MemorySourceDelete {
            OperationId: "delete".into(),
            SourceId: "Manual".into(),
            ExpectedRevision: 1,
        },
    )
    .await
    .unwrap();
    assert!(
        Host.MemoryQuery(&Revision, "w", &Query.Id)
            .await
            .unwrap()
            .Receipt
            .unwrap()
            .Matches
            .is_empty()
    );
    Host.Stop().await;
}
