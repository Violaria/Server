use ArmillaryProtocol::*;
use ArmillaryServerPorts::MemoryArchiveAccess::MemoryArchive;
use ArmillaryStore::{EntryOrigin, Store};
use serde_json::json;

fn Space() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({
        "Id":"archive-a","Identity":{"Authority":"host-a","SpaceId":"project-a"},"Revision":1,
        "Scope":{"Kind":"Project","Key":"a"},"WorkspaceIds":["a"],
        "MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":50,
    }))
    .unwrap()
}
fn Entry(Content: &str, Replaces: Option<(&str, u64)>) -> MemoryEntryWrite {
    MemoryEntryWrite {
        Content: Content.into(),
        Replaces: Replaces.map(|(Entry, ExpectedRevision)| MemoryEntryReplace {
            Entry: Entry.into(),
            ExpectedRevision,
        }),
        Kind: None,
        Tools: None,
    }
}
fn Origin(Call: &str) -> Option<EntryOrigin<'_>> {
    Some(EntryOrigin {
        SessionId: "session-a",
        RunId: "run-a",
        CallId: Call,
        Agent: Some("Recipe"),
    })
}

#[tokio::test]
async fn AnEntryIsOneShortSourceWithItsWriter() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Written = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-1",
            &Entry("The user prefers tabs.", None),
            Origin("call-1"),
        )
        .await
        .unwrap();
    assert!(Written.Entry.SourceId.starts_with("Entry:"));
    assert!(Written.Replaced.is_none());
    let Document = Store
        .ReadSource(&Space, "a", &Written.Entry)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Document.Content, "The user prefers tabs.");
    assert_eq!(
        Document.Version.Provenance.Kind,
        MemorySourceKind::CuratedNote
    );
    assert_eq!(
        Document.Version.Provenance.SessionId.as_deref(),
        Some("session-a")
    );
    assert_eq!(Document.Version.Actor, MemorySourceActor::Derived);
    // A repeated call returns what it did.
    let Again = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-1",
            &Entry("The user prefers tabs.", None),
            Origin("call-1"),
        )
        .await
        .unwrap();
    assert_eq!(Again, Written);
    // The same fact from another call is the same source.
    let Same = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-2",
            &Entry("The user prefers tabs.", None),
            Origin("call-2"),
        )
        .await
        .unwrap();
    assert_eq!(Same.Entry, Written.Entry);
    let Long = "x".repeat(2049);
    assert_eq!(
        Store
            .WriteMemoryEntry(&Space, "a", "op-3", &Entry(&Long, None), Origin("call-3"))
            .await
            .unwrap_err()
            .Code,
        "Memory.EntryTooLarge"
    );
}

#[tokio::test]
async fn ReplacingAndForgettingFollowTheReadRevision() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Old = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-1",
            &Entry("Port 8642.", None),
            Origin("call-1"),
        )
        .await
        .unwrap()
        .Entry;
    let Stale = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-2",
            &Entry("Port 8643.", Some((&Old.SourceId, 2))),
            Origin("call-2"),
        )
        .await
        .unwrap_err();
    assert_eq!(Stale.Code, "Memory.RevisionConflict");
    let New = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "op-3",
            &Entry("Port 8643.", Some((&Old.SourceId, Old.Revision))),
            Origin("call-3"),
        )
        .await
        .unwrap();
    assert_eq!(New.Replaced.as_ref().unwrap().SourceId, Old.SourceId);
    let Head = Store
        .SourceHead(&Space, "a", &Old.SourceId)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Head.State, MemorySourceState::Deleted);
    // The operator writes without a Session.
    let Console = Store
        .WriteMemoryEntry(&Space, "a", "console-1", &Entry("Port 8644.", None), None)
        .await
        .unwrap();
    let Document = Store
        .ReadSource(&Space, "a", &Console.Entry)
        .await
        .unwrap()
        .unwrap();
    assert!(Document.Version.Provenance.SessionId.is_none());
    assert_eq!(Document.Version.Actor, MemorySourceActor::User);
    let Forgotten = Store
        .ForgetMemoryEntry(&Space, "a", "op-4", &New.Entry.SourceId, New.Entry.Revision)
        .await
        .unwrap();
    assert_eq!(Forgotten.SourceId, New.Entry.SourceId);
    assert_eq!(
        Store
            .ForgetMemoryEntry(&Space, "a", "op-5", &New.Entry.SourceId, New.Entry.Revision)
            .await
            .unwrap_err()
            .Code,
        "Memory.RevisionConflict"
    );
}

#[tokio::test]
async fn VerificationCountsEachOperationOnceAndFlagsConflictingEvidence() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Space = Space();
    let Written = Store
        .WriteMemoryEntry(
            &Space,
            "a",
            "write",
            &Entry("Use tabs.", None),
            Origin("call"),
        )
        .await
        .unwrap();
    let mut Input = MemoryVerifyInput {
        Memory: Space.Id.clone(),
        Entry: Written.Entry.SourceId,
        Held: true,
        Note: Some("Checked".into()),
    };
    let Verify = async |Id: &str, Input: &MemoryVerifyInput| {
        Store
            .VerifyMemoryEntry(
                &Space,
                "a",
                Id,
                Input,
                Some(ArmillaryStore::VerifyOrigin {
                    SessionId: "session-a",
                    RunId: "run-a",
                }),
            )
            .await
            .unwrap()
    };
    let First = Verify("verified", &Input).await;
    assert_eq!((First.Held, First.Failed, First.Review), (1, 0, false));
    assert!(First.VerifiedAt.is_some());
    assert_eq!(Verify("verified", &Input).await, First);
    Input.Held = false;
    Input.Note = None;
    let Failed = Verify("disputed", &Input).await;
    assert_eq!((Failed.Held, Failed.Failed, Failed.Review), (1, 1, true));
    assert_eq!(Failed.VerifiedAt, First.VerifiedAt);
}
