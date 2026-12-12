//! Model calls are durable resources of their principal.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    ArtifactPublisher, CallArtifacts, Native::ArtifactReader, SessionArtifacts,
};
use ArmillaryStore::{ModelCallSettlement, Store};
use serde_json::json;

fn Caller(Id: &str) -> ArmillaryServerPorts::Principals::Caller {
    ArmillaryServerPorts::Principals::Caller::Principal { Id: Id.to_owned(), KeyId: Some(format!("{Id}-key")), Access: serde_json::from_value(json!({"Scopes":["Calls:Write"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}})).unwrap() }
}
fn Request(Text: &str) -> ModelCallRequest {
    serde_json::from_value(
        json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":Text}]}]}),
    )
    .unwrap()
}
fn Target() -> ModelCallTarget {
    serde_json::from_value(json!({"Route":{"Id":"pool","Revision":1},"Candidate":"a","Recipe":{"Id":"a","Revision":1},"Instance":{"Id":"a","Revision":1},"ProviderModel":"m"}))
        .unwrap()
}
fn Completed() -> ModelCallSettlement {
    ModelCallSettlement {
        Status: ModelCallStatus::Completed,
        Output: Some(
            serde_json::from_value(
                json!({"Role":"Assistant","Blocks":[{"Kind":"Text","Text":"Done"}]}),
            )
            .unwrap(),
        ),
        StopReason: None,
        Usage: None,
        Cost: None,
        Error: None,
        Reply: Some(
            serde_json::from_value(
                json!({"Id":"r","Role":"Assistant","Blocks":[{"Kind":"Text","Text":"Done"}]}),
            )
            .unwrap(),
        ),
    }
}

#[tokio::test]
async fn CallsAreIdempotentPerPrincipalSettleOnceAndOwnTheirArtifacts() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let (First, Accepted) = Store
        .AcceptModelCall(
            "call_1",
            &Caller("alice"),
            "k",
            "pool",
            &Request("hi"),
            &Target(),
        )
        .await
        .unwrap();
    assert!(Accepted);
    assert_eq!(First.Status, ModelCallStatus::Queued);
    let (Again, Accepted) = Store
        .AcceptModelCall(
            "call_2",
            &Caller("alice"),
            "k",
            "pool",
            &Request("hi"),
            &Target(),
        )
        .await
        .unwrap();
    assert!(!Accepted);
    assert_eq!(Again.Id, "call_1");
    assert_eq!(
        Store
            .ModelCallByKey("alice", "k", &Request("other"), "pool")
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Conflict"
    );
    assert!(
        Store
            .ModelCallByKey("bob", "k", &Request("hi"), "pool")
            .await
            .unwrap()
            .is_none()
    );
    Store
        .AcceptModelCall(
            "call_3",
            &Caller("bob"),
            "k",
            "pool",
            &Request("hi"),
            &Target(),
        )
        .await
        .unwrap();
    assert_eq!(
        Store.ModelCall("bob", "call_1").await.unwrap_err().Code,
        "Call.NotFound"
    );

    let Artifact = Store
        .Publish(
            &CallArtifacts("call_1"),
            b"native",
            "application/json",
            json!({}),
        )
        .await
        .unwrap();
    assert_eq!(json!(Artifact.Owner), json!({"Kind":"Call","Id":"call_1"}));
    assert_eq!(
        Store
            .Read(&CallArtifacts("call_1"), &Artifact, 1024)
            .await
            .unwrap(),
        b"native"
    );
    assert!(
        Store
            .Read(&CallArtifacts("call_3"), &Artifact, 1024)
            .await
            .is_err()
    );
    assert!(
        Store
            .Read(&SessionArtifacts("call_1"), &Artifact, 1024)
            .await
            .is_err()
    );
    assert_eq!(
        Store
            .Publish(&CallArtifacts("absent"), b"x", "text/plain", json!({}))
            .await
            .unwrap_err()
            .Code,
        "Call.NotFound"
    );

    assert_eq!(
        Store
            .ModelCallLineage("alice", "call_1")
            .await
            .unwrap_err()
            .Code,
        "Call.NotCompleted"
    );
    assert!(Store.StartModelCall("call_1").await.unwrap());
    assert!(!Store.StartModelCall("call_1").await.unwrap());
    let Done = Store.SettleModelCall("call_1", &Completed()).await.unwrap();
    assert_eq!(Done.Status, ModelCallStatus::Completed);
    let mut Cancelled = Completed();
    Cancelled.Status = ModelCallStatus::Cancelled;
    assert_eq!(
        Store
            .SettleModelCall("call_1", &Cancelled)
            .await
            .unwrap()
            .Status,
        ModelCallStatus::Completed
    );
    let Kinds: Vec<_> = Store
        .ModelCallEvents("alice", "call_1", 0)
        .await
        .unwrap()
        .into_iter()
        .map(|Event| Event.Kind)
        .collect();
    assert_eq!(Kinds, ["Call.Accepted", "Call.Accepted", "Call.Completed"]);
    assert_eq!(
        Store
            .ModelCallEvents("alice", "call_1", 2)
            .await
            .unwrap()
            .len(),
        1
    );
    let Lineage = Store.ModelCallLineage("alice", "call_1").await.unwrap();
    assert_eq!(Lineage.len(), 1);
    assert_eq!(Lineage[0].Reply.Blocks[0].Text.as_deref(), Some("Done"));
    assert_eq!(
        Store
            .ModelCallLineage("bob", "call_1")
            .await
            .unwrap_err()
            .Code,
        "Call.NotFound"
    );

    for Index in 0..3 {
        Store
            .AcceptModelCall(
                &format!("call_a{Index}"),
                &Caller("alice"),
                &format!("k{Index}"),
                "pool",
                &Request("hi"),
                &Target(),
            )
            .await
            .unwrap();
    }
    let Page = Store.ModelCalls("alice", None, 2).await.unwrap();
    assert_eq!(Page.Items.len(), 2);
    assert_eq!(Page.Items[0].Id, "call_a2");
    let Rest = Store
        .ModelCalls("alice", Page.Next.as_deref(), 10)
        .await
        .unwrap();
    assert_eq!(
        Rest.Items
            .iter()
            .map(|Call| Call.Id.as_str())
            .collect::<Vec<_>>(),
        ["call_a0", "call_1"]
    );
    assert!(Rest.Next.is_none());
}
