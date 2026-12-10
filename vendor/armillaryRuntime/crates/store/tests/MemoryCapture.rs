use ArmillaryCore::{Journal, MemoryArchiveAccess::MemoryArchive, textMessage};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

fn archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"a","revision":1,"identity":{"authority":"host","spaceId":"project"},"scope":{"kind":"project","key":"project"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap()
}

fn snapshot(archive: &MemoryArchiveDefinition, enabled: bool) -> SessionSnapshot {
    let mut value = json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":10}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":8192,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
        "prompts":{},"toolDefinitions":[]
    });
    if enabled {
        value["recipe"]["sourceMemory"] = json!({"bindings":{"project":{"archive":{"id":archive.id,"revision":archive.revision},"policy":{"revision":1,"visibleMessages":true,"assistantText":true,"toolResults":true,"maxRecordBytes":65536}}}});
        value["memoryArchives"] = json!({"project":archive});
    }
    serde_json::from_value(value).unwrap()
}

async fn seed(store: &Store, archive: &MemoryArchiveDefinition, enabled: bool) -> String {
    store
        .createSession(
            "s",
            "w",
            &snapshot(archive, enabled),
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "first",
            &serde_json::from_value(json!({"input":"原始用户内容 8642"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    run.id
}

async fn database(dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("armillarium.sqlite3"))
            .foreign_keys(true),
    )
    .await
    .unwrap()
}

async fn drain(store: &Store, now: u64) {
    for _ in 0..100 {
        let Some(lease) = store.claimMemoryCapture(now, 1000).await.unwrap() else {
            return;
        };
        assert_eq!(
            store
                .completeMemoryCapture(&lease, now)
                .await
                .unwrap()
                .state,
            MemoryCaptureState::Captured
        );
    }
    panic!("Capture queue did not drain");
}

#[tokio::test]
async fn journalCaptureIsOptInAndPreservesVisibleBlocksWithoutModelWrites() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    let run = seed(&store, &archive, true).await;
    assert_eq!(
        store
            .memoryCaptures(&archive, "w")
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    let message: Message=serde_json::from_value(json!({"id":"reply","role":"assistant","blocks":[{"kind":"text","text":"exact first\n"},{"kind":"text","text":"星月 second"},{"kind":"artifact","artifact":{"id":"opaque","owner":{"kind":"session","id":"s"},"metadata":{},"mediaType":"application/octet-stream","size":"5","sha256":"opaque"}}]})).unwrap();
    // No artifact content is dereferenced or indexed by capture.
    store
        .journal("s", &run)
        .appendMessage(&message)
        .await
        .unwrap();
    drain(&store, 0).await;
    let jobs = store.memoryCaptures(&archive, "w").await.unwrap().items;
    assert_eq!(jobs.len(), 3);
    let mut texts = Vec::new();
    for job in jobs {
        texts.push(
            store
                .readSource(&archive, "w", job.source.as_ref().unwrap())
                .await
                .unwrap()
                .unwrap()
                .content,
        );
    }
    assert!(texts.contains(&"原始用户内容 8642".to_string()));
    assert!(texts.contains(&"exact first\n".to_string()));
    assert!(texts.contains(&"星月 second".to_string()));
    let legacy = tempfile::tempdir().unwrap();
    let old = Store::open(legacy.path()).await.unwrap();
    seed(&old, &archive, false).await;
    assert!(old.claimMemoryCapture(0, 1000).await.unwrap().is_none());
}

#[tokio::test]
async fn committedToolResultSurvivesRestartAndClosedSessionWithoutReexecution() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    let run = seed(&store, &archive, true).await;
    let journal = store.journal("s", &run);
    let call = ToolCall {
        id: "c".into(),
        name: "Probe".into(),
        arguments: json!({"query":"original"}),
    };
    let result:ToolResult=serde_json::from_value(json!({"callId":"c","name":"Probe","content":{"observed":"tool original 7341"},"isError":false,"artifacts":[]})).unwrap();
    assert!(
        journal
            .beginCall(
                &call,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name)
            )
            .await
            .unwrap()
            .is_none()
    );
    journal.recordCallResult(&result).await.unwrap();
    assert_eq!(
        store
            .memoryCaptures(&archive, "w")
            .await
            .unwrap()
            .items
            .len(),
        2
    );
    journal.transition(RunState::Completed, None).await.unwrap();
    store
        .setSessionState("s", SessionState::Closing)
        .await
        .unwrap();
    store
        .setSessionState("s", SessionState::Closed)
        .await
        .unwrap();
    drop(journal);
    store.close().await;
    drop(store);
    let reopened = Store::open(dir.path()).await.unwrap();
    drain(&reopened, 10).await;
    let jobs = reopened.memoryCaptures(&archive, "w").await.unwrap().items;
    let job = jobs
        .iter()
        .find(|job| job.provenance.kind == MemorySourceKind::ToolResult)
        .unwrap();
    let source = reopened
        .readSource(&archive, "w", job.source.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let group: serde_json::Value = serde_json::from_str(&source.content).unwrap();
    assert_eq!(group["call"]["arguments"]["query"], "original");
    assert_eq!(group["result"]["content"]["observed"], "tool original 7341");
    // Recovery reuses a committed result instead of returning a dispatch permit.
    assert_eq!(
        reopened
            .journal("s", &run)
            .beginCall(
                &call,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name)
            )
            .await
            .unwrap(),
        Some(result)
    );
}

#[tokio::test]
async fn onlyResultsOfToolsDeclaringCaptureAreCollected() {
    use ArmillaryCore::ToolAttributeRules;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    let run = seed(&store, &archive, true).await;
    let journal = store.journal("s", &run);
    let result = |name: &str, isError| ToolResult {
        callId: name.into(),
        name: name.into(),
        content: json!({"source":"a payload its tool may keep out of memory"}),
        isError,
        artifacts: vec![],
        receipt: None,
        skill: None,
    };
    // The declaration decides in both directions; the tool name decides nothing.
    for (name, attributes) in [
        (
            "Read",
            ArmillaryCore::ToolAttributePolicy::plain("Read").uncaptured(),
        ),
        (
            "WebSearch",
            ArmillaryCore::ToolAttributePolicy::plain("WebSearch"),
        ),
    ] {
        let call = ToolCall {
            id: name.into(),
            name: name.into(),
            arguments: json!({}),
        };
        let result = result(name, false);
        journal
            .beginCall(&call, &SideEffect::None, &attributes)
            .await
            .unwrap();
        journal.recordCallResult(&result).await.unwrap();
        assert_eq!(journal.savedCall(&call).await.unwrap(), Some(result));
    }
    // A rejection is recorded under the same declaration as a dispatched call.
    for (name, attributes) in [
        (
            "Edit",
            ArmillaryCore::ToolAttributePolicy::plain("Edit").uncaptured(),
        ),
        ("WebFetch", ArmillaryCore::ToolAttributePolicy::plain("WebFetch")),
    ] {
        let call = ToolCall {
            id: name.into(),
            name: name.into(),
            arguments: json!({}),
        };
        journal
            .recordRejection(&call, &result(name, true), &attributes)
            .await
            .unwrap();
    }
    let captured = |items: Vec<MemoryCaptureView>| {
        let mut calls: Vec<_> = items
            .into_iter()
            .filter_map(|item| item.provenance.callId)
            .collect();
        calls.sort();
        calls
    };
    let captures = store.memoryCaptures(&archive, "w").await.unwrap().items;
    assert_eq!(captures.len(), 3); // The initial user message and the two captured results.
    assert_eq!(captured(captures), ["WebFetch", "WebSearch"]);
    // Backfill reads the declaration saved with each call: an archive bound
    // later selects the same two results.
    let later: MemoryArchiveDefinition = serde_json::from_value(json!({"id":"later","revision":1,"identity":{"authority":"host","spaceId":"later"},"scope":{"kind":"project","key":"later"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap();
    let request:MemoryBackfillRequest=serde_json::from_value(json!({"operationId":"declared","sessionId":"s","policy":{"revision":1,"visibleMessages":false,"assistantText":false,"toolResults":true,"maxRecordBytes":65536},"limit":20})).unwrap();
    let backfill = store.backfillMemory(&later, "w", &request).await.unwrap();
    assert_eq!(backfill.captureIds.len(), 2);
    assert!(!backfill.remaining);
    assert_eq!(
        captured(store.memoryCaptures(&later, "w").await.unwrap().items),
        ["WebFetch", "WebSearch"]
    );
}

#[tokio::test]
async fn expiredLeaseCannotPublishAndPendingSourceIsRetentionPinned() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    seed(&store, &archive, true).await;
    let first = store.claimMemoryCapture(0, 100).await.unwrap().unwrap();
    assert!(store.claimMemoryCapture(99, 100).await.unwrap().is_none());
    let second = store.claimMemoryCapture(100, 100).await.unwrap().unwrap();
    assert!(second.epoch > first.epoch);
    assert_eq!(
        store
            .completeMemoryCapture(&first, 101)
            .await
            .unwrap_err()
            .code,
        "memory.captureLease"
    );
    let pool = database(dir.path()).await;
    assert!(
        sqlx::query("DELETE FROM Messages WHERE SessionId='s'")
            .execute(&pool)
            .await
            .is_err()
    );
    let view = store.completeMemoryCapture(&second, 101).await.unwrap();
    assert_eq!(view.state, MemoryCaptureState::Captured);
    sqlx::query("DELETE FROM Messages WHERE SessionId='s'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .readSource(&archive, "w", view.source.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap()
            .content,
        "原始用户内容 8642"
    );
}

#[tokio::test]
async fn archiveFailureRollsBackPartialSourceAndRetriesWithoutToolReplay() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    seed(&store, &archive, true).await;
    let pool = database(dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER rejectSource BEFORE INSERT ON MemorySourceVersions BEGIN SELECT RAISE(ABORT,'simulated interrupted archive write'); END;").execute(&pool).await.unwrap();
    let lease = store.claimMemoryCapture(0, 1000).await.unwrap().unwrap();
    let failed = store.completeMemoryCapture(&lease, 1).await.unwrap();
    assert_eq!(failed.state, MemoryCaptureState::Pending);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM MemorySourceHeads")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM Messages")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    sqlx::query("DROP TRIGGER rejectSource")
        .execute(&pool)
        .await
        .unwrap();
    assert!(store.claimMemoryCapture(10, 1000).await.unwrap().is_none());
    drain(&store, 3000).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM MemorySourceVersions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn quotaFailureIsObservableAndExplicitRetryUsesCurrentAuthorizedLimits() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut archive = archive();
    archive.maxVersions = 1;
    let first:MemorySourceWrite=serde_json::from_value(json!({"operationId":"import","sourceId":"prior","expectedRevision":0,"actor":"external","provenance":{"kind":"document","recordId":"prior"},"mediaType":"text/plain","content":"preexisting"})).unwrap();
    store.writeSource(&archive, "w", &first).await.unwrap();
    seed(&store, &archive, true).await;
    let lease = store.claimMemoryCapture(0, 1000).await.unwrap().unwrap();
    let failed = store.completeMemoryCapture(&lease, 1).await.unwrap();
    assert_eq!(failed.state, MemoryCaptureState::Failed);
    assert_eq!(failed.errorCode.as_deref(), Some("memory.quota"));
    archive.revision = 2;
    archive.maxVersions = 10;
    assert_eq!(
        store
            .retryMemoryCapture(&archive, "other", &failed.id, failed.leaseEpoch)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    store
        .retryMemoryCapture(&archive, "w", &failed.id, failed.leaseEpoch)
        .await
        .unwrap();
    assert!(
        store
            .retryMemoryCapture(&archive, "w", &failed.id, failed.leaseEpoch)
            .await
            .is_err()
    );
    drain(&store, 2).await;
}

#[tokio::test]
async fn backupRestoresQueuedEvidenceAndExpiredWorkWithoutResampling() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    seed(&store, &archive, true).await;
    let old = store.claimMemoryCapture(0, 100).await.unwrap().unwrap();
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let restored = Store::open(&restored).await.unwrap();
    let lease = restored
        .claimMemoryCapture(101, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.id, lease.id);
    assert!(lease.epoch > old.epoch);
    let saved = restored.completeMemoryCapture(&lease, 102).await.unwrap();
    assert!(saved.source.is_some());
    assert!(
        restored
            .claimMemoryCapture(103, 1000)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn duplicateAliasesAndForeignWorkspacesFailBeforeCapture() {
    let archive = archive();
    let mut snapshot = snapshot(&archive, true);
    assert!(
        ArmillaryCore::MemoryCapture::validatePolicy(&snapshot, Some("w"), Some("other-host"))
            .is_err()
    );
    assert!(
        ArmillaryCore::MemoryCapture::validatePolicy(&snapshot, Some("other-work"), Some("host"))
            .is_err()
    );
    let binding = snapshot.recipe.sourceMemory.as_ref().unwrap().bindings["project"].clone();
    snapshot
        .recipe
        .sourceMemory
        .as_mut()
        .unwrap()
        .bindings
        .insert("second".into(), binding);
    snapshot
        .memoryArchives
        .as_mut()
        .unwrap()
        .insert("second".into(), archive);
    assert!(
        ArmillaryCore::MemoryCapture::validatePolicy(&snapshot, Some("w"), Some("host")).is_err()
    );
    // Extraction itself never uses invisible provider continuation data.
    let message = textMessage("assistant", "visible");
    assert!(ArmillaryCore::MemoryCapture::messageSource("s", "r", &message, 1).is_none());
}

#[tokio::test]
async fn permissionRevocationAndCancellationFenceOldWorkersAndOriginalReads() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    store
        .publishConfig("memoryArchives", 0, json!(archive))
        .await
        .unwrap();
    let mut alias = archive.clone();
    alias.id = "shadow".into();
    assert!(
        store
            .publishConfig("memoryArchives", 0, json!(alias))
            .await
            .is_err()
    );
    let run = seed(&store, &archive, true).await;
    drain(&store, 0).await;
    let saved = store.memoryCaptures(&archive, "w").await.unwrap().items[0]
        .source
        .clone()
        .unwrap();
    store
        .journal("s", &run)
        .appendMessage(&textMessage("assistant", "later original"))
        .await
        .unwrap();
    let old = store.claimMemoryCapture(1, 1000).await.unwrap().unwrap();
    let mut revoked = archive.clone();
    revoked.revision = 2;
    revoked.workspaceIds = vec!["new-workspace".into()];
    store
        .publishConfig("memoryArchives", 1, json!(revoked))
        .await
        .unwrap();
    let failed = store.completeMemoryCapture(&old, 2).await.unwrap();
    assert_eq!(failed.state, MemoryCaptureState::Failed);
    assert_eq!(failed.errorCode.as_deref(), Some("memory.workspace"));
    assert_eq!(
        store
            .readSource(&archive, "w", &saved)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert_eq!(
        store.memoryCaptures(&archive, "w").await.unwrap_err().code,
        "memory.workspace"
    );
    let cancelled = store
        .cancelMemoryCapture(&revoked, "new-workspace", &failed.id, failed.leaseEpoch)
        .await
        .unwrap();
    assert_eq!(cancelled.state, MemoryCaptureState::Cancelled);
    assert!(store.completeMemoryCapture(&old, 3).await.is_err());
    let mut moved = revoked.clone();
    moved.revision = 3;
    moved.identity.spaceId = "new-name".into();
    assert!(
        store
            .publishConfig("memoryArchives", 2, json!(moved))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn explicitBackfillCheckpointsBatchesAndNeverReselectsCancelledSources() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let archive = archive();
    let run = seed(&store, &archive, false).await;
    store
        .journal("s", &run)
        .appendMessage(&textMessage("assistant", "historical response"))
        .await
        .unwrap();
    let call = ToolCall {
        id: "call-old".into(),
        name: "Probe".into(),
        arguments: json!({}),
    };
    let result:ToolResult=serde_json::from_value(json!({"callId":call.id,"name":call.name,"content":{"exact":73},"isError":false,"artifacts":[]})).unwrap();
    store
        .journal("s", &run)
        .beginCall(
            &call,
            &SideEffect::None,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    store
        .journal("s", &run)
        .recordCallResult(&result)
        .await
        .unwrap();
    let mut request:MemoryBackfillRequest=serde_json::from_value(json!({"operationId":"first","sessionId":"s","policy":{"revision":1,"visibleMessages":true,"assistantText":true,"toolResults":true,"maxRecordBytes":65536},"limit":1})).unwrap();
    let first = store.backfillMemory(&archive, "w", &request).await.unwrap();
    assert_eq!(first.captureIds.len(), 1);
    assert!(first.remaining);
    assert_eq!(
        store.backfillMemory(&archive, "w", &request).await.unwrap(),
        first
    );
    request.limit = 2;
    assert_eq!(
        store
            .backfillMemory(&archive, "w", &request)
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
    request.limit = 1;
    store
        .cancelMemoryCapture(&archive, "w", &first.captureIds[0], 0)
        .await
        .unwrap();
    request.operationId = "second".into();
    let second = store.backfillMemory(&archive, "w", &request).await.unwrap();
    assert_eq!(second.captureIds.len(), 1);
    assert!(second.remaining);
    request.operationId = "third".into();
    let third = store.backfillMemory(&archive, "w", &request).await.unwrap();
    assert_eq!(third.captureIds.len(), 1);
    assert!(!third.remaining);
    request.operationId = "fourth".into();
    let fourth = store.backfillMemory(&archive, "w", &request).await.unwrap();
    assert!(fourth.captureIds.is_empty());
    assert!(!fourth.remaining);
    assert_eq!(
        store
            .backfillMemory(&archive, "other", &request)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    store.close().await;
    drop(store);
    let reopened = Store::open(dir.path()).await.unwrap();
    drain(&reopened, 0).await;
    let items = reopened.memoryCaptures(&archive, "w").await.unwrap().items;
    assert_eq!(
        items
            .iter()
            .filter(|items| items.state == MemoryCaptureState::Captured)
            .count(),
        2
    );
    assert_eq!(
        items
            .iter()
            .filter(|items| items.state == MemoryCaptureState::Cancelled)
            .count(),
        1
    );
}
