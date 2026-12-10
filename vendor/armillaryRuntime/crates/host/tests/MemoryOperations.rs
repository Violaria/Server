use ArmillaryHost::{Host, HostConfig};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

async fn setup() -> (tempfile::TempDir, Arc<Host>, Value) {
    let dir = tempfile::tempdir().unwrap();
    let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path(),"other":dir.path()},"readDescription":"Read workspace text."})).unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":"archive","identity":{"authority":host.hostId,"spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":2097152,"maxTotalBytes":8388608,"maxVersions":100})).await.unwrap();
    (
        dir,
        host,
        json!({"archive":{"id":"archive","revision":1},"workspaceId":"w"}),
    )
}
fn with(access: &Value, key: &str, value: Value) -> Value {
    let mut changed = access.clone();
    changed[key] = value;
    changed
}
fn source(id: &str, text: &str) -> Value {
    json!({"operationId":format!("import-{id}"),"sourceId":id,"expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":id},"mediaType":"text/plain","content":text})
}
async fn ready(host: &Host, access: &Value, operation: &str, request: Value) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let value = host
                .memoryOperation(
                    &ArmillaryHost::Caller::LocalOwner,
                    operation,
                    request.clone(),
                )
                .await
                .unwrap();
            if operation == "indexes/list" && value["publishedId"].is_string() {
                return value;
            }
            if value["state"] == "ready" {
                return value;
            }
            assert_ne!(value["state"], "failed", "{value}");
            if operation == "indexes/list" {
                assert!(
                    !value["items"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|item| item["state"] == "failed"),
                    "{value}"
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("operation timed out for {access}"))
}

#[tokio::test]
async fn managementFreezesReceiptsPagesAndRevokesOldEvidence() {
    let (_dir, host, access) = setup().await;
    let write = with(
        &access,
        "source",
        source("a", "The relay listens on port 7315. 原文。"),
    );
    let original = host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/import",
            write.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/import",
            write.clone()
        )
        .await
        .unwrap(),
        original
    );
    let mut changed = write;
    changed["source"]["content"] = json!("changed");
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/import",
            changed
        )
        .await
        .unwrap_err()
        .code,
        "memory.receiptConflict"
    );
    host.memoryOperation(
        &ArmillaryHost::Caller::LocalOwner,
        "sources/import",
        with(&access, "source", source("b", "Another fact, port 8612.")),
    )
    .await
    .unwrap();
    let page = host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/list",
            with(&access, "page", json!({"limit":1})),
        )
        .await
        .unwrap();
    assert_eq!(page["items"][0], original);
    assert_eq!(page["nextAfterId"], "a");
    let tail = host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/list",
            with(
                &access,
                "page",
                json!({"limit":1,"afterId":page["nextAfterId"]}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(tail["items"][0]["source"]["sourceId"], "b");
    assert!(tail.get("nextAfterId").is_none());
    let rebuilt=host.memoryOperation(&ArmillaryHost::Caller::LocalOwner, "indexes/rebuild",with(&access,"rebuild",json!({"operationId":"index","chunking":{"maxBytes":128,"overlapBytes":0,"maxChunks":64}}))).await.unwrap();
    assert!(rebuilt.get("target").is_none());
    assert!(rebuilt.get("archive").is_none());
    let indexes = ready(&host, &access, "indexes/list", access.clone()).await;
    let stats = &indexes["items"][0];
    assert_eq!(stats["sourceCount"], 2);
    assert_eq!(stats["preparedSources"], 2);
    assert_eq!(stats["chunkCount"], stats["writtenChunks"]);
    assert_eq!(indexes["publishedId"], rebuilt["id"]);
    let recall = with(
        &access,
        "recall",
        json!({"operationId":"query","query":"7315","plan":{"lexicalCandidates":10,"denseCandidates":0,"resultLimit":5,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":true,"neighborChunks":0,"maxEvidenceBytes":4096}}),
    );
    let accepted = host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "queries/recall",
            recall.clone(),
        )
        .await
        .unwrap();
    let query = ready(
        &host,
        &access,
        "queries/status",
        with(&access, "queryId", accepted["id"].clone()),
    )
    .await;
    assert_eq!(
        host.memoryOperation(&ArmillaryHost::Caller::LocalOwner, "queries/recall", recall)
            .await
            .unwrap()["id"],
        query["id"]
    );
    let request = with(
        &access,
        "page",
        json!({"queryId":query["id"],"offset":0,"limit":10}),
    );
    let page = host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "queries/page",
            request.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        page["items"][0]["content"],
        "The relay listens on port 7315. 原文。"
    );
    let read = with(
        &access,
        "read",
        json!({"citation":page["items"][0]["citation"],"maxBytes":4096}),
    );
    assert!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "citations/read",
            read.clone()
        )
        .await
        .unwrap()
        .get("evidence")
        .is_some()
    );
    host.memoryOperation(
        &ArmillaryHost::Caller::LocalOwner,
        "sources/delete",
        with(
            &access,
            "source",
            json!({"sourceId":"a","expectedRevision":1,"operationId":"delete"}),
        ),
    )
    .await
    .unwrap();
    let after = host
        .memoryOperation(&ArmillaryHost::Caller::LocalOwner, "queries/page", request)
        .await
        .unwrap();
    assert!(after["items"].as_array().unwrap().is_empty());
    assert_eq!(after["withheld"], 1);
    assert!(
        host.memoryOperation(&ArmillaryHost::Caller::LocalOwner, "citations/read", read)
            .await
            .unwrap()
            .get("evidence")
            .is_none()
    );
    assert!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/read",
            with(&access, "source", original["source"].clone())
        )
        .await
        .unwrap()
        .get("document")
        .is_none()
    );
    host.stop().await;
}

#[tokio::test]
async fn managementEnforcesCurrentAclSchemaReservedIdentityAndSerializedLimits() {
    let (_dir, host, access) = setup().await;
    assert!(
        host.meta()
            .features
            .iter()
            .any(|feature| feature == "sourceBackedMemory")
    );
    let large = "x".repeat(1_100_000);
    host.memoryOperation(
        &ArmillaryHost::Caller::LocalOwner,
        "sources/import",
        with(&access, "source", source("large", &large)),
    )
    .await
    .unwrap();
    let huge = "\0".repeat(3_000_000);
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/import",
            with(&access, "source", source("huge", &huge))
        )
        .await
        .unwrap_err()
        .code,
        "request.tooLarge"
    );
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/list",
            with(&access, "page", json!({"limit":101}))
        )
        .await
        .unwrap_err()
        .code,
        "request.invalid"
    );
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/import",
            with(&access, "source", source("message:forged", "claim"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.sourceReserved"
    );
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "invented",
            access.clone()
        )
        .await
        .unwrap_err()
        .code,
        "memory.operationNotFound"
    );
    let mut latest = host.config("memoryArchives", "archive", 1).await.unwrap();
    latest["revision"] = json!(2);
    latest["workspaceIds"] = json!(["other"]);
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "memoryArchives",
        1,
        latest,
    )
    .await
    .unwrap();
    for operation in ["indexes/list", "captures/list", "indexes/cleanup"] {
        assert_eq!(
            host.memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                operation,
                access.clone()
            )
            .await
            .unwrap_err()
            .code,
            "memory.workspace"
        );
    }
    assert_eq!(
        host.memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "sources/list",
            with(&access, "page", json!({"limit":1}))
        )
        .await
        .unwrap_err()
        .code,
        "memory.workspace"
    );
    host.stop().await;
}
