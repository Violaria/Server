use ArmillaryServerCore::{Host, HostConfig};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

async fn Setup() -> (tempfile::TempDir, Arc<Host>, Value) {
    let Dir = tempfile::tempdir().unwrap();
    let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path(),"other":Dir.path()},"ReadDescription":"Read workspace text."})).unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":"archive","Identity":{"Authority":Host.HostId,"SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":2097152,"MaxTotalBytes":8388608,"MaxVersions":100})).await.unwrap();
    (
        Dir,
        Host,
        json!({"Archive":{"Id":"archive","Revision":1},"WorkspaceId":"w"}),
    )
}
fn With(Access: &Value, Key: &str, Value: Value) -> Value {
    let mut Changed = Access.clone();
    Changed[Key] = Value;
    Changed
}
fn Source(Id: &str, Text: &str) -> Value {
    json!({"OperationId":format!("import-{Id}"),"SourceId":Id,"ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":Id},"MediaType":"text/plain","Content":Text})
}
async fn Ready(Host: &Host, Access: &Value, Operation: &str, Request: Value) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let Value = Host
                .MemoryOperation(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Operation,
                    Request.clone(),
                )
                .await
                .unwrap();
            if Operation == "Indexes/List" && Value["PublishedId"].is_string() {
                return Value;
            }
            if Value["State"] == "Ready" {
                return Value;
            }
            assert_ne!(Value["State"], "Failed", "{Value}");
            if Operation == "Indexes/List" {
                assert!(
                    !Value["Items"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|Item| Item["State"] == "Failed"),
                    "{Value}"
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("operation timed out for {Access}"))
}

#[tokio::test]
async fn ManagementFreezesReceiptsPagesAndRevokesOldEvidence() {
    let (_Dir, Host, Access) = Setup().await;
    let Write = With(
        &Access,
        "Source",
        Source("a", "The relay listens on port 7315. 原文。"),
    );
    let Original = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Import",
            Write.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Import",
            Write.clone()
        )
        .await
        .unwrap(),
        Original
    );
    let mut Changed = Write;
    Changed["Source"]["Content"] = json!("changed");
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Import",
            Changed
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.ReceiptConflict"
    );
    Host.MemoryOperation(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Sources/Import",
        With(&Access, "Source", Source("b", "Another fact, port 8612.")),
    )
    .await
    .unwrap();
    let Page = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/List",
            With(&Access, "Page", json!({"Limit":1})),
        )
        .await
        .unwrap();
    // The newest source comes first.
    assert_eq!(Page["Items"][0]["Source"]["SourceId"], "b");
    assert_eq!(Page["NextAfterId"], "b");
    let Tail = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/List",
            With(
                &Access,
                "Page",
                json!({"Limit":1,"AfterId":Page["NextAfterId"]}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(Tail["Items"][0], Original);
    assert!(Tail.get("NextAfterId").is_none());
    let Rebuilt=Host.MemoryOperation(&ArmillaryServerCore::Caller::LocalOwner, "Indexes/Rebuild",With(&Access,"Rebuild",json!({"OperationId":"Index","Chunking":{"MaxBytes":128,"OverlapBytes":0,"MaxChunks":64}}))).await.unwrap();
    assert!(Rebuilt.get("Target").is_none());
    assert!(Rebuilt.get("Archive").is_none());
    let Indexes = Ready(&Host, &Access, "Indexes/List", Access.clone()).await;
    let Stats = &Indexes["Items"][0];
    assert_eq!(Stats["SourceCount"], 2);
    assert_eq!(Stats["PreparedSources"], 2);
    assert_eq!(Stats["ChunkCount"], Stats["WrittenChunks"]);
    assert_eq!(Indexes["PublishedId"], Rebuilt["Id"]);
    let Recall = With(
        &Access,
        "Recall",
        json!({"OperationId":"query","Query":"7315","Plan":{"LexicalCandidates":10,"DenseCandidates":0,"ResultLimit":5,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":true,"NeighborChunks":0,"MaxEvidenceBytes":4096}}),
    );
    let Accepted = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Queries/Recall",
            Recall.clone(),
        )
        .await
        .unwrap();
    let Query = Ready(
        &Host,
        &Access,
        "Queries/Status",
        With(&Access, "QueryId", Accepted["Id"].clone()),
    )
    .await;
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Queries/Recall",
            Recall
        )
        .await
        .unwrap()["Id"],
        Query["Id"]
    );
    let Request = With(
        &Access,
        "Page",
        json!({"QueryId":Query["Id"],"Offset":0,"Limit":10}),
    );
    let Page = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Queries/Page",
            Request.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        Page["Items"][0]["Content"],
        "The relay listens on port 7315. 原文。"
    );
    let Read = With(
        &Access,
        "Read",
        json!({"Citation":Page["Items"][0]["Citation"],"MaxBytes":4096}),
    );
    assert!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Citations/Read",
            Read.clone()
        )
        .await
        .unwrap()
        .get("Evidence")
        .is_some()
    );
    Host.MemoryOperation(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Sources/Delete",
        With(
            &Access,
            "Source",
            json!({"SourceId":"a","ExpectedRevision":1,"OperationId":"delete"}),
        ),
    )
    .await
    .unwrap();
    let After = Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Queries/Page",
            Request,
        )
        .await
        .unwrap();
    assert!(After["Items"].as_array().unwrap().is_empty());
    assert_eq!(After["Withheld"], 1);
    assert!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Citations/Read",
            Read
        )
        .await
        .unwrap()
        .get("Evidence")
        .is_none()
    );
    assert!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Read",
            With(&Access, "Source", Original["Source"].clone())
        )
        .await
        .unwrap()
        .get("Document")
        .is_none()
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ManagementEnforcesCurrentAclSchemaReservedIdentityAndSerializedLimits() {
    let (_Dir, Host, Access) = Setup().await;
    assert!(
        Host.Meta()
            .Features
            .iter()
            .any(|Feature| Feature == "SourceBackedMemory")
    );
    let Large = "x".repeat(1_100_000);
    Host.MemoryOperation(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Sources/Import",
        With(&Access, "Source", Source("large", &Large)),
    )
    .await
    .unwrap();
    let Huge = "\0".repeat(3_000_000);
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Import",
            With(&Access, "Source", Source("huge", &Huge))
        )
        .await
        .unwrap_err()
        .Code,
        "Request.TooLarge"
    );
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/List",
            With(&Access, "Page", json!({"Limit":101}))
        )
        .await
        .unwrap_err()
        .Code,
        "Request.Invalid"
    );
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/Import",
            With(&Access, "Source", Source("Message:forged", "claim"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.SourceReserved"
    );
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "invented",
            Access.clone()
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.OperationNotFound"
    );
    let mut Latest = Host.Config("MemoryArchives", "archive", 1).await.unwrap();
    Latest["Revision"] = json!(2);
    Latest["WorkspaceIds"] = json!(["other"]);
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "MemoryArchives",
        1,
        Latest,
    )
    .await
    .unwrap();
    for Operation in ["Indexes/List", "Captures/List", "Indexes/Cleanup"] {
        assert_eq!(
            Host.MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                Operation,
                Access.clone()
            )
            .await
            .unwrap_err()
            .Code,
            "Memory.Workspace"
        );
    }
    assert_eq!(
        Host.MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Sources/List",
            With(&Access, "Page", json!({"Limit":1}))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.Workspace"
    );
    Host.Stop().await;
}
