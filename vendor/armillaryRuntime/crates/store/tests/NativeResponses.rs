use ArmillaryCore::{
    Native::{self, ArtifactReader, NativeResponses},
    *,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::sync::Arc;

const FORMAT: &str = "fixture.native";
async fn setup() -> (tempfile::TempDir, Store, SessionContext) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot=serde_json::from_value(json!({"recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":30}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"opaque","contextTokens":8192,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"fixture","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]})).unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "foreign",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "start",
            &serde_json::from_value(json!({"input":"question"})).unwrap(),
        )
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        sessionId: "s".into(),
        runId: run.id,
        workspaceId: "w".into(),
        snapshot,
        modelControls: None,
        control: Arc::new(Control::default()),
    };
    (dir, store, context)
}
fn payload() -> NativeResponsePayload {
    serde_json::from_value(json!({"version":"1","events":[{"event":"signed_delta","id":"e1","data":"{\"opaque_signature\":\"private-signature\",\"unknown_number\":1.0000000000000000001}"},{"data":"[DONE]"}],
        "continuation":{"signature":"private-signature","encrypted":"private-ciphertext","tools":[{"id":"call","name":"Read","arguments":{"path":"test"}}]},
        "response":"{\"usage\":{\"input\":17,\"output\":3,\"cached\":9,\"future\":false},\"finish_reason\":\"tool_calls\",\"logprobs\":[]}"})).unwrap()
}
async fn captured(store: &Store, context: &SessionContext) -> Message {
    NativeResponses::new(Arc::new(store.clone()))
        .capture(
            &context.inference(),
            textMessage("assistant", "visible reply"),
            FORMAT,
            &payload(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn mediaDescriptorsRequirePublicationAndSurviveStoreReopen() {
    let (dir, store, context) = setup().await;
    let native = NativeResponses::new(Arc::new(store.clone()));
    let artifact = native
        .publishMedia(
            &context.inference(),
            b"image bytes",
            "image/png",
            FORMAT,
            &json!("img1"),
        )
        .await
        .unwrap();
    let mut message = textMessage("assistant", "");
    message.blocks =
        vec![serde_json::from_value(json!({"kind":"artifact","artifact":artifact})).unwrap()];
    let message = native
        .capture(&context.inference(), message, FORMAT, &payload())
        .await
        .unwrap();
    store
        .journal("s", &context.runId)
        .appendMessage(&message)
        .await
        .unwrap();
    let mut forged = message.clone();
    forged.id = id();
    forged.blocks[0].artifact.as_mut().unwrap().sha256 = digest(b"not the image");
    forged.native = None;
    let forged = native
        .capture(&context.inference(), forged, FORMAT, &payload())
        .await
        .unwrap();
    assert!(
        store
            .journal("s", &context.runId)
            .appendMessage(&forged)
            .await
            .is_err()
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        ArtifactReader::read(
            &store,
            &ArmillaryCore::sessionArtifacts("s"),
            &artifact,
            1024
        )
        .await
        .unwrap(),
        b"image bytes"
    );
    assert!(
        ArtifactReader::read(
            &store,
            &ArmillaryCore::sessionArtifacts("foreign"),
            &artifact,
            1024
        )
        .await
        .is_err()
    );
    store.close().await;
}

#[tokio::test]
async fn nativeBytesSurviveJournalEventsBackupRestoreAndNextRun() {
    let (_dir, store, mut context) = setup().await;
    let message = captured(&store, &context).await;
    store
        .journal("s", &context.runId)
        .appendMessage(&message)
        .await
        .unwrap();
    let snapshot = store.snapshot("s").await.unwrap();
    assert!(!snapshot.to_string().contains("private-signature"));
    let events = store.events("s", 0, 256).await.unwrap();
    assert!(!json!(events).to_string().contains("private-ciphertext"));
    let backup = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    store.backup(&backup.path().join("backup")).await.unwrap();
    Store::restore(&backup.path().join("backup"), &dest.path().join("restored"))
        .await
        .unwrap();
    let restored = Store::open(&dest.path().join("restored")).await.unwrap();
    let loaded: Message =
        serde_json::from_value(restored.snapshot("s").await.unwrap()["messages"][1].clone())
            .unwrap();
    assert_eq!(loaded, message);
    context.runId = "new-run".into();
    let replay = NativeResponses::new(Arc::new(restored.clone()))
        .replay(&context.inference(), &loaded, FORMAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replay, payload());
    restored.close().await;
    store.close().await;
}

#[tokio::test]
async fn foreignScopeTamperingAndMissingArtifactsNeverBecomeContinuations() {
    let (dir, store, context) = setup().await;
    let message = captured(&store, &context).await;
    let native = NativeResponses::new(Arc::new(store.clone()));
    let mut foreign = context.clone();
    foreign.sessionId = "foreign".into();
    assert_eq!(
        native
            .replay(&foreign.inference(), &message, FORMAT)
            .await
            .unwrap_err()
            .code,
        "model.nativeOwner"
    );
    for field in ["driver", "model", "profile"] {
        let mut target = context.clone();
        match field {
            "driver" => target.snapshot.instance.driver = "other".into(),
            "model" => target.snapshot.binding.providerModel = "other".into(),
            _ => target.snapshot.binding.recipe.as_mut().unwrap().profile = "other".into(),
        }
        assert_eq!(
            native
                .replay(&target.inference(), &message, FORMAT)
                .await
                .unwrap_err()
                .code,
            "model.nativeIncompatible"
        );
    }
    // A new revision of the instance or binding leaves the answering model unchanged.
    for field in ["instance", "binding"] {
        let mut target = context.clone();
        match field {
            "instance" => target.snapshot.binding.instance.revision = 2,
            _ => target.snapshot.binding.revision = 2,
        }
        assert!(
            native
                .replay(&target.inference(), &message, FORMAT)
                .await
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(
        native
            .replay(&context.inference(), &message, "different@1")
            .await
            .unwrap_err()
            .code,
        "model.nativeIncompatible"
    );
    let mut changed = message.clone();
    changed.blocks[0].text = Some("altered".into());
    assert_eq!(
        store
            .journal("s", &context.runId)
            .appendMessage(&changed)
            .await
            .unwrap_err()
            .code,
        "model.nativeProjection"
    );
    let mut absent = message.clone();
    absent.native.as_mut().unwrap().artifact.id = "unpublished".into();
    assert_eq!(
        store
            .journal("s", &context.runId)
            .appendMessage(&absent)
            .await
            .unwrap_err()
            .code,
        "artifact.reference"
    );
    let artifact = &message.native.as_ref().unwrap().artifact;
    std::fs::write(
        dir.path().join("artifacts").join(&artifact.sha256),
        b"altered",
    )
    .unwrap();
    assert_eq!(
        native
            .replay(&context.inference(), &message, FORMAT)
            .await
            .unwrap_err()
            .code,
        "artifact.corrupt"
    );
    std::fs::remove_file(dir.path().join("artifacts").join(&artifact.sha256)).unwrap();
    assert_eq!(
        native
            .replay(&context.inference(), &message, FORMAT)
            .await
            .unwrap_err()
            .code,
        "artifact.missing"
    );
    store.close().await;
}

#[tokio::test]
async fn forkSummaryAndImportProjectionKeepSourceAndNeverInventSignedText() {
    let (_dir, store, context) = setup().await;
    let message = captured(&store, &context).await;
    let native = NativeResponses::new(Arc::new(store.clone()));
    let fork = Agents::forkContext(std::slice::from_ref(&message), 65536).unwrap();
    assert_eq!(
        fork[0].native.as_ref().unwrap().projectionReason.as_deref(),
        Some("fork")
    );
    let mut target = context.clone();
    target.sessionId = "fork".into();
    target.snapshot.binding.providerModel = "different".into();
    assert!(
        native
            .replay(&target.inference(), &fork[0], FORMAT)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fork[0].native.as_ref().unwrap().artifact,
        message.native.as_ref().unwrap().artifact
    );
    for reason in ["summary", "import"] {
        let projected = Native::project(std::slice::from_ref(&message), reason).unwrap();
        assert!(
            native
                .replay(&target.inference(), &projected[0], FORMAT)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(projected[0].blocks, message.blocks);
    }
    let fragments =
        ChunkedCompaction::serializedPrefix(std::slice::from_ref(&message), 65536).unwrap();
    assert!(!fragments.contains("native"));
    assert!(!fragments.contains("private-signature"));
    assert_eq!(message.native.as_ref().unwrap().replay, "exact");
    assert!(
        native
            .replay(&context.inference(), &message, FORMAT)
            .await
            .unwrap()
            .is_some()
    );
    store.close().await;
}

#[tokio::test]
async fn payloadLimitsFailBeforePublishingAndArtifactReadsAreBounded() {
    let (_dir, store, context) = setup().await;
    let native = NativeResponses::new(Arc::new(store.clone()));
    let mut oversized = payload();
    oversized.response = Some("x".repeat(Native::MAX_PAYLOAD));
    assert_eq!(
        native
            .capture(
                &context.inference(),
                textMessage("assistant", "reply"),
                FORMAT,
                &oversized
            )
            .await
            .unwrap_err()
            .code,
        "model.nativeLimit"
    );
    let mut event = payload();
    event.events[0].data = "界".repeat(400_000);
    assert_eq!(
        native
            .capture(
                &context.inference(),
                textMessage("assistant", "reply"),
                FORMAT,
                &event
            )
            .await
            .unwrap_err()
            .code,
        "model.nativeLimit"
    );
    let message = captured(&store, &context).await;
    assert_eq!(
        ArmillaryCore::Native::ArtifactReader::read(
            &store,
            &ArmillaryCore::sessionArtifacts("s"),
            &message.native.as_ref().unwrap().artifact,
            1
        )
        .await
        .unwrap_err()
        .code,
        "artifact.reference"
    );
    let row = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        _dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM Artifacts")
        .fetch_one(&row)
        .await
        .unwrap();
    assert_eq!(count, 1);
    row.close().await;
    store.close().await;
}

#[tokio::test]
async fn archiveImportRejectsForgedNativeProjectionEvenWithUpdatedDatabaseChecksum() {
    let (_dir, store, context) = setup().await;
    let message = captured(&store, &context).await;
    store
        .journal("s", &context.runId)
        .appendMessage(&message)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let database = backup.join("armillarium.sqlite3");
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", database.display()))
        .await
        .unwrap();
    sqlx::query("UPDATE Messages SET Body=json_set(Body,'$.blocks[0].text','changed') WHERE Id=?")
        .bind(&message.id)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(backup.join("backup.json")).unwrap()).unwrap();
    manifest["databaseSha256"] = json!(digest(&std::fs::read(&database).unwrap()));
    std::fs::write(
        backup.join("backup.json"),
        ArmillaryCore::StableJson::toVec(&manifest).unwrap(),
    )
    .unwrap();
    let error = Store::restore(&backup, &dir.path().join("restored"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "model.nativeProjection");
    assert!(!dir.path().join("restored").exists());
    store.close().await;
}
