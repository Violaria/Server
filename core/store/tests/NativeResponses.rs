use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Native::{self, ArtifactReader, NativeResponses},
    *,
};
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::sync::Arc;

const Format: &str = "Fixture.Native";
async fn Setup() -> (tempfile::TempDir, Store, SessionContext) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot=serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":30}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"opaque","ContextTokens":8192,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"Fixture","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]})).unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "foreign",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "start",
            &serde_json::from_value(json!({"Input":"question"})).unwrap(),
        )
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        SessionId: "s".into(),
        RunId: Run.Id,
        WorkspaceId: "w".into(),
        Snapshot,
        ModelControls: None,
        Control: Arc::new(Control::default()),
    };
    (Dir, Store, Context)
}
fn Payload() -> NativeResponsePayload {
    serde_json::from_value(json!({"Version":"1","Events":[{"Event":"signed_delta","Id":"e1","Data":"{\"opaque_signature\":\"private-signature\",\"unknown_number\":1.0000000000000000001}"},{"Data":"[DONE]"}],
        "Continuation":{"Signature":"private-signature","encrypted":"private-ciphertext","Tools":[{"Id":"Call","Name":"Read","Arguments":{"Path":"test"}}]},
        "Response":"{\"usage\":{\"input\":17,\"output\":3,\"cached\":9,\"future\":false},\"finish_reason\":\"tool_calls\",\"logprobs\":[]}"})).unwrap()
}
async fn Captured(Store: &Store, Context: &SessionContext) -> Message {
    NativeResponses::New(Arc::new(Store.clone()))
        .Capture(
            &Context.Inference(),
            TextMessage("Assistant", "visible reply"),
            Format,
            &Payload(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn MediaDescriptorsRequirePublicationAndSurviveStoreReopen() {
    let (Dir, Store, Context) = Setup().await;
    let Native = NativeResponses::New(Arc::new(Store.clone()));
    let Artifact = Native
        .PublishMedia(
            &Context.Inference(),
            b"image bytes",
            "image/png",
            Format,
            &json!("img1"),
        )
        .await
        .unwrap();
    let mut Message = TextMessage("Assistant", "");
    Message.Blocks =
        vec![serde_json::from_value(json!({"Kind":"Artifact","Artifact":Artifact})).unwrap()];
    let Message = Native
        .Capture(&Context.Inference(), Message, Format, &Payload())
        .await
        .unwrap();
    Store
        .Journal("s", &Context.RunId)
        .AppendMessage(&Message)
        .await
        .unwrap();
    let mut Forged = Message.clone();
    Forged.Id = Id();
    Forged.Blocks[0].Artifact.as_mut().unwrap().Sha256 = Digest(b"not the image");
    Forged.Native = None;
    let Forged = Native
        .Capture(&Context.Inference(), Forged, Format, &Payload())
        .await
        .unwrap();
    assert!(
        Store
            .Journal("s", &Context.RunId)
            .AppendMessage(&Forged)
            .await
            .is_err()
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        ArtifactReader::Read(
            &Store,
            &ArmillaryServerPorts::SessionArtifacts("s"),
            &Artifact,
            1024
        )
        .await
        .unwrap(),
        b"image bytes"
    );
    assert!(
        ArtifactReader::Read(
            &Store,
            &ArmillaryServerPorts::SessionArtifacts("foreign"),
            &Artifact,
            1024
        )
        .await
        .is_err()
    );
    Store.Close().await;
}

#[tokio::test]
async fn NativeBytesSurviveJournalEventsBackupRestoreAndNextRun() {
    let (_Dir, Store, mut Context) = Setup().await;
    let Message = Captured(&Store, &Context).await;
    Store
        .Journal("s", &Context.RunId)
        .AppendMessage(&Message)
        .await
        .unwrap();
    let Snapshot = Store.Snapshot("s").await.unwrap();
    assert!(!Snapshot.to_string().contains("private-signature"));
    let Events = Store.Events("s", 0, 256).await.unwrap();
    assert!(!json!(Events).to_string().contains("private-ciphertext"));
    let Backup = tempfile::tempdir().unwrap();
    let Dest = tempfile::tempdir().unwrap();
    Store.Backup(&Backup.path().join("backup")).await.unwrap();
    Store::Restore(&Backup.path().join("backup"), &Dest.path().join("restored"))
        .await
        .unwrap();
    let Restored = Store::Open(&Dest.path().join("restored")).await.unwrap();
    let Loaded: Message =
        serde_json::from_value(Restored.Snapshot("s").await.unwrap()["Messages"][1].clone())
            .unwrap();
    assert_eq!(Loaded, Message);
    Context.RunId = "new-run".into();
    let Replay = NativeResponses::New(Arc::new(Restored.clone()))
        .Replay(&Context.Inference(), &Loaded, Format)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Replay, Payload());
    Restored.Close().await;
    Store.Close().await;
}

#[tokio::test]
async fn ForeignScopeTamperingAndMissingArtifactsNeverBecomeContinuations() {
    let (Dir, Store, Context) = Setup().await;
    let Message = Captured(&Store, &Context).await;
    let Native = NativeResponses::New(Arc::new(Store.clone()));
    let mut Foreign = Context.clone();
    Foreign.SessionId = "foreign".into();
    assert_eq!(
        Native
            .Replay(&Foreign.Inference(), &Message, Format)
            .await
            .unwrap_err()
            .Code,
        "Model.NativeOwner"
    );
    for Field in ["driver", "Model", "profile"] {
        let mut Target = Context.clone();
        match Field {
            "driver" => Target.Snapshot.Instance.Driver = "other".into(),
            "Model" => Target.Snapshot.Binding.ProviderModel = "other".into(),
            _ => Target.Snapshot.Binding.Recipe.as_mut().unwrap().Profile = "other".into(),
        }
        assert_eq!(
            Native
                .Replay(&Target.Inference(), &Message, Format)
                .await
                .unwrap_err()
                .Code,
            "Model.NativeIncompatible"
        );
    }
    // A new revision of the instance or binding leaves the answering model unchanged.
    for Field in ["Instance", "Binding"] {
        let mut Target = Context.clone();
        match Field {
            "Instance" => Target.Snapshot.Instance.Revision = 2,
            _ => Target.Snapshot.Binding.Revision = 2,
        }
        assert!(
            Native
                .Replay(&Target.Inference(), &Message, Format)
                .await
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(
        Native
            .Replay(&Context.Inference(), &Message, "different@1")
            .await
            .unwrap_err()
            .Code,
        "Model.NativeIncompatible"
    );
    let mut Changed = Message.clone();
    Changed.Blocks[0].Text = Some("altered".into());
    assert_eq!(
        Store
            .Journal("s", &Context.RunId)
            .AppendMessage(&Changed)
            .await
            .unwrap_err()
            .Code,
        "Model.NativeProjection"
    );
    let mut Absent = Message.clone();
    Absent.Native.as_mut().unwrap().Artifact.Id = "unpublished".into();
    assert_eq!(
        Store
            .Journal("s", &Context.RunId)
            .AppendMessage(&Absent)
            .await
            .unwrap_err()
            .Code,
        "Artifact.Reference"
    );
    let Artifact = &Message.Native.as_ref().unwrap().Artifact;
    std::fs::write(
        Dir.path().join("artifacts").join(&Artifact.Sha256),
        b"altered",
    )
    .unwrap();
    assert_eq!(
        Native
            .Replay(&Context.Inference(), &Message, Format)
            .await
            .unwrap_err()
            .Code,
        "Artifact.Corrupt"
    );
    std::fs::remove_file(Dir.path().join("artifacts").join(&Artifact.Sha256)).unwrap();
    assert_eq!(
        Native
            .Replay(&Context.Inference(), &Message, Format)
            .await
            .unwrap_err()
            .Code,
        "Artifact.Missing"
    );
    Store.Close().await;
}

#[tokio::test]
async fn ForkSummaryAndImportProjectionKeepSourceAndNeverInventSignedText() {
    let (_Dir, Store, Context) = Setup().await;
    let Message = Captured(&Store, &Context).await;
    let Native = NativeResponses::New(Arc::new(Store.clone()));
    let Fork = Agents::ForkContext(std::slice::from_ref(&Message), 65536).unwrap();
    assert_eq!(
        Fork[0].Native.as_ref().unwrap().ProjectionReason.as_deref(),
        Some("Fork")
    );
    let mut Target = Context.clone();
    Target.SessionId = "Fork".into();
    Target.Snapshot.Binding.ProviderModel = "different".into();
    assert!(
        Native
            .Replay(&Target.Inference(), &Fork[0], Format)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Fork[0].Native.as_ref().unwrap().Artifact,
        Message.Native.as_ref().unwrap().Artifact
    );
    for Reason in ["Summary", "Import"] {
        let Projected = Native::Project(std::slice::from_ref(&Message), Reason).unwrap();
        assert!(
            Native
                .Replay(&Target.Inference(), &Projected[0], Format)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(Projected[0].Blocks, Message.Blocks);
    }
    let Fragments =
        ChunkedCompaction::SerializedPrefix(std::slice::from_ref(&Message), 65536).unwrap();
    assert!(!Fragments.contains("native"));
    assert!(!Fragments.contains("private-signature"));
    assert_eq!(Message.Native.as_ref().unwrap().Replay, "Exact");
    assert!(
        Native
            .Replay(&Context.Inference(), &Message, Format)
            .await
            .unwrap()
            .is_some()
    );
    Store.Close().await;
}

#[tokio::test]
async fn PayloadLimitsFailBeforePublishingAndArtifactReadsAreBounded() {
    let (_Dir, Store, Context) = Setup().await;
    let Native = NativeResponses::New(Arc::new(Store.clone()));
    let mut Oversized = Payload();
    Oversized.Response = Some("x".repeat(Native::MaxPayload));
    assert_eq!(
        Native
            .Capture(
                &Context.Inference(),
                TextMessage("Assistant", "reply"),
                Format,
                &Oversized
            )
            .await
            .unwrap_err()
            .Code,
        "Model.NativeLimit"
    );
    let mut Event = Payload();
    Event.Events[0].Data = "界".repeat(400_000);
    assert_eq!(
        Native
            .Capture(
                &Context.Inference(),
                TextMessage("Assistant", "reply"),
                Format,
                &Event
            )
            .await
            .unwrap_err()
            .Code,
        "Model.NativeLimit"
    );
    let Message = Captured(&Store, &Context).await;
    assert_eq!(
        ArmillaryServerPorts::Native::ArtifactReader::Read(
            &Store,
            &ArmillaryServerPorts::SessionArtifacts("s"),
            &Message.Native.as_ref().unwrap().Artifact,
            1
        )
        .await
        .unwrap_err()
        .Code,
        "Artifact.Reference"
    );
    let Row = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        _Dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    let Count: i64 = sqlx::query_scalar("SELECT count(*) FROM Artifacts")
        .fetch_one(&Row)
        .await
        .unwrap();
    assert_eq!(Count, 1);
    Row.close().await;
    Store.Close().await;
}

#[tokio::test]
async fn ArchiveImportRejectsForgedNativeProjectionEvenWithUpdatedDatabaseChecksum() {
    let (_Dir, Store, Context) = Setup().await;
    let Message = Captured(&Store, &Context).await;
    Store
        .Journal("s", &Context.RunId)
        .AppendMessage(&Message)
        .await
        .unwrap();
    let Dir = tempfile::tempdir().unwrap();
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Database = Backup.join("armillarium.sqlite3");
    let Pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", Database.display()))
        .await
        .unwrap();
    sqlx::query("UPDATE Messages SET Body=json_set(Body,'$.Blocks[0].Text','changed') WHERE Id=?")
        .bind(&Message.Id)
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let mut Manifest: Value =
        serde_json::from_slice(&std::fs::read(Backup.join("backup.json")).unwrap()).unwrap();
    Manifest["DatabaseSha256"] = json!(Digest(&std::fs::read(&Database).unwrap()));
    std::fs::write(
        Backup.join("backup.json"),
        ArmillaryServerPorts::StableJson::ToVec(&Manifest).unwrap(),
    )
    .unwrap();
    let Error = Store::Restore(&Backup, &Dir.path().join("restored"))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Model.NativeProjection");
    assert!(!Dir.path().join("restored").exists());
    Store.Close().await;
}
