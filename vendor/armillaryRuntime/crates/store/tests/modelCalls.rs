//! Model calls are durable resources of their principal.
use armillaryCore::{ArtifactPublisher, callArtifacts, native::ArtifactReader, sessionArtifacts};
use armillaryProtocol::*;
use armillaryStore::{ModelCallSettlement, Store};
use serde_json::json;

fn caller(id: &str) -> armillaryCore::principals::Caller {
    armillaryCore::principals::Caller::Principal { id: id.to_owned(), keyId: Some(format!("{id}-key")), access: serde_json::from_value(json!({"scopes":["calls:write"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}})).unwrap() }
}
fn request(text: &str) -> ModelCallRequest {
    serde_json::from_value(
        json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":text}]}]}),
    )
    .unwrap()
}
fn target() -> ModelCallTarget {
    serde_json::from_value(json!({"route":{"id":"pool","revision":1},"candidate":"a","recipe":{"id":"a","revision":1},"instance":{"id":"a","revision":1},"providerModel":"m"}))
        .unwrap()
}
fn completed() -> ModelCallSettlement {
    ModelCallSettlement {
        status: ModelCallStatus::Completed,
        output: Some(
            serde_json::from_value(
                json!({"role":"assistant","blocks":[{"kind":"text","text":"done"}]}),
            )
            .unwrap(),
        ),
        stopReason: None,
        usage: None,
        cost: None,
        error: None,
        reply: Some(
            serde_json::from_value(
                json!({"id":"r","role":"assistant","blocks":[{"kind":"text","text":"done"}]}),
            )
            .unwrap(),
        ),
    }
}

#[tokio::test]
async fn callsAreIdempotentPerPrincipalSettleOnceAndOwnTheirArtifacts() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let (first, accepted) = store
        .acceptModelCall(
            "call_1",
            &caller("alice"),
            "k",
            "pool",
            &request("hi"),
            &target(),
        )
        .await
        .unwrap();
    assert!(accepted);
    assert_eq!(first.status, ModelCallStatus::Queued);
    let (again, accepted) = store
        .acceptModelCall(
            "call_2",
            &caller("alice"),
            "k",
            "pool",
            &request("hi"),
            &target(),
        )
        .await
        .unwrap();
    assert!(!accepted);
    assert_eq!(again.id, "call_1");
    assert_eq!(
        store
            .modelCallByKey("alice", "k", &request("other"), "pool")
            .await
            .unwrap_err()
            .code,
        "idempotency.conflict"
    );
    assert!(
        store
            .modelCallByKey("bob", "k", &request("hi"), "pool")
            .await
            .unwrap()
            .is_none()
    );
    store
        .acceptModelCall(
            "call_3",
            &caller("bob"),
            "k",
            "pool",
            &request("hi"),
            &target(),
        )
        .await
        .unwrap();
    assert_eq!(
        store.modelCall("bob", "call_1").await.unwrap_err().code,
        "call.notFound"
    );

    let artifact = store
        .publish(
            &callArtifacts("call_1"),
            b"native",
            "application/json",
            json!({}),
        )
        .await
        .unwrap();
    assert_eq!(json!(artifact.owner), json!({"kind":"call","id":"call_1"}));
    assert_eq!(
        store
            .read(&callArtifacts("call_1"), &artifact, 1024)
            .await
            .unwrap(),
        b"native"
    );
    assert!(
        store
            .read(&callArtifacts("call_3"), &artifact, 1024)
            .await
            .is_err()
    );
    assert!(
        store
            .read(&sessionArtifacts("call_1"), &artifact, 1024)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .publish(&callArtifacts("absent"), b"x", "text/plain", json!({}))
            .await
            .unwrap_err()
            .code,
        "call.notFound"
    );

    assert_eq!(
        store
            .modelCallLineage("alice", "call_1")
            .await
            .unwrap_err()
            .code,
        "call.notCompleted"
    );
    assert!(store.startModelCall("call_1").await.unwrap());
    assert!(!store.startModelCall("call_1").await.unwrap());
    let done = store.settleModelCall("call_1", &completed()).await.unwrap();
    assert_eq!(done.status, ModelCallStatus::Completed);
    let mut cancelled = completed();
    cancelled.status = ModelCallStatus::Cancelled;
    assert_eq!(
        store
            .settleModelCall("call_1", &cancelled)
            .await
            .unwrap()
            .status,
        ModelCallStatus::Completed
    );
    let kinds: Vec<_> = store
        .modelCallEvents("alice", "call_1", 0)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.kind)
        .collect();
    assert_eq!(kinds, ["call.accepted", "call.accepted", "call.completed"]);
    assert_eq!(
        store
            .modelCallEvents("alice", "call_1", 2)
            .await
            .unwrap()
            .len(),
        1
    );
    let lineage = store.modelCallLineage("alice", "call_1").await.unwrap();
    assert_eq!(lineage.len(), 1);
    assert_eq!(lineage[0].reply.blocks[0].text.as_deref(), Some("done"));
    assert_eq!(
        store
            .modelCallLineage("bob", "call_1")
            .await
            .unwrap_err()
            .code,
        "call.notFound"
    );

    for index in 0..3 {
        store
            .acceptModelCall(
                &format!("call_a{index}"),
                &caller("alice"),
                &format!("k{index}"),
                "pool",
                &request("hi"),
                &target(),
            )
            .await
            .unwrap();
    }
    let page = store.modelCalls("alice", None, 2).await.unwrap();
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].id, "call_a2");
    let rest = store
        .modelCalls("alice", page.next.as_deref(), 10)
        .await
        .unwrap();
    assert_eq!(
        rest.items
            .iter()
            .map(|call| call.id.as_str())
            .collect::<Vec<_>>(),
        ["call_a0", "call_1"]
    );
    assert!(rest.next.is_none());
}
