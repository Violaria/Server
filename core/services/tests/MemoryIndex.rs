use ArmillaryMemoryIndex::EmbeddedIndex;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::{MemoryChunks::Chunking, MemoryIndexContracts::*};
use serde_json::json;
use std::time::Duration;

async fn Ready(Host: &Host, Archive: &VersionRef, Id: &str) -> IndexSnapshot {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let Builds = Host.MemoryIndexBuilds(Archive, "w").await.unwrap();
            let Build = Builds
                .iter()
                .find(|Build| Build.Target.Generation == Id)
                .unwrap();
            assert_ne!(Build.State, "Failed", "{:?}", Build.ErrorCode);
            if let Some(Snapshot) = Build.Snapshot.clone() {
                break Snapshot;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn HostIndexesWithoutSessionsOrInferenceAndRebuildsMissingDerivedData() {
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
    let Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"archive","Identity":{"Authority":Host.HostId,"SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"Project"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "MemoryArchives",
        0,
        json!(Archive),
    )
    .await
    .unwrap();
    let Reference = VersionRef {
        Id: "archive".into(),
        Revision: 1,
    };
    let Source=Host.ImportMemorySource(&Reference,"w",serde_json::from_value(json!({"OperationId":"Import","SourceId":"Manual","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"note"},"MediaType":"text/markdown","Content":"# 星月\n擒纵机构端口 9721，原文记录。\n\nMemoria stellarum."})).unwrap()).await.unwrap();
    let Build = Host
        .RebuildMemoryIndex(&Reference, "w", "First", Some(Chunking::default()), None)
        .await
        .unwrap();
    let Snapshot = Ready(&Host, &Reference, &Build.Target.Generation).await;
    let Engine = EmbeddedIndex::Open(&Config.DataDir.join("memory-index"))
        .await
        .unwrap();
    let Hits = Engine
        .Candidates(
            &Snapshot,
            &CandidateQuery::Lexical("9721".into()),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert!(Hits.iter().any(|Hit| Hit.Chunk.Source == Source.Source));
    assert!(
        Host.Sessions(&ArmillaryServerCore::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    let OriginalHostId = Host.HostId.clone();
    let OriginalGeneration = Build.Target.Generation.clone();
    let Backup = Dir.path().join("backup");
    Host.Store.Backup(&Backup).await.unwrap();
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    drop(Engine);
    tokio::fs::remove_dir_all(Config.DataDir.join("memory-index"))
        .await
        .unwrap();
    let Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert!(
        Host.ReadMemorySource(&Reference, "w", &Source.Source)
            .await
            .unwrap()
            .unwrap()
            .Content
            .contains("9721")
    );
    let Build = Host
        .RebuildMemoryIndex(&Reference, "w", "restore", Some(Chunking::default()), None)
        .await
        .unwrap();
    let Snapshot = Ready(&Host, &Reference, &Build.Target.Generation).await;
    let Engine = EmbeddedIndex::Open(&Config.DataDir.join("memory-index"))
        .await
        .unwrap();
    assert!(
        !Engine
            .Candidates(
                &Snapshot,
                &CandidateQuery::Lexical("stellarum".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        Host.Sessions(&ArmillaryServerCore::Caller::LocalOwner)
            .await
            .unwrap()
            .is_empty()
    );
    // Publishing a generation retires the ones before it.
    assert_eq!(Host.CleanupMemoryIndexes(&Reference, "w").await.unwrap(), 0);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Builds = Host.MemoryIndexBuilds(&Reference, "w").await.unwrap();
            if Builds.iter().any(|Build| {
                Build.Target.Generation == OriginalGeneration && Build.State == "Retired"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Host.CleanupMemoryIndexes(&Reference, "w").await.unwrap(), 0);
    assert!(
        Host.InspectMemoryIndex(&Reference, "w")
            .await
            .unwrap()
            .is_some()
    );
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    drop(Engine);
    let RestoredDir = Dir.path().join("restored");
    ArmillaryStore::Store::Restore(&Backup, &RestoredDir)
        .await
        .unwrap();
    let Host = Host::Open(
        HostConfig {
            DataDir: RestoredDir.clone(),
            ..Config
        },
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(Host.HostId, OriginalHostId);
    // Restore explicitly queues reconstruction from persisted rows. No manual
    // new recipe, inference service or replacement source import is required.
    let Snapshot = Ready(&Host, &Reference, &OriginalGeneration).await;
    let Engine = EmbeddedIndex::Open(&RestoredDir.join("memory-index"))
        .await
        .unwrap();
    assert!(
        !Engine
            .Candidates(
                &Snapshot,
                &CandidateQuery::Lexical("9721".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        Host.ReadMemorySource(&Reference, "w", &Source.Source)
            .await
            .unwrap()
            .is_some()
    );
    Host.Stop().await;
}
