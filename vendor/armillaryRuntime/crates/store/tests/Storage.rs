use ArmillaryCore::{EventSink, Journal};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

#[tokio::test]
async fn walInitializationRemainsPersistentWithoutReconfiguringPoolConnections() {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let options = SqliteConnectOptions::new().filename(dir.path().join("armillarium.sqlite3"));
    let mut writer = SqliteConnection::connect_with(&options).await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut writer)
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    let reopened = tokio::time::timeout(Duration::from_secs(2), Store::open(dir.path()))
        .await
        .unwrap()
        .unwrap();
    assert!(reopened.ready().await);
    sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
    reopened.close().await;
    writer.close().await.unwrap();
    store.close().await;
}

async fn seed(store: &Store) -> SessionSnapshot {
    for (kind, value) in [
        (
            "instances",
            json!({"id":"local","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "prompts",
            json!({"id":"main","revision":1,"content":"Workspace {{workspaceId}}.","variables":["workspaceId"]}),
        ),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelBinding":{"id":"brain","revision":1},"prompts":{"system":{"mode":"reference","reference":{"id":"main","revision":1}}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        store.publishConfig(kind, 0, value).await.unwrap();
    }
    store
        .resolve(
            &VersionRef {
                id: "agent".into(),
                revision: 1,
            },
            &BTreeMap::from([("workspaceId".into(), "a".into())]),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn completedResultSurvivesBeforeOrderedMessagesAndSiblingCompletion() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "k",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "batch".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    let calls: Vec<_> = ["slow", "fast"]
        .into_iter()
        .map(|id| ToolCall {
            id: id.into(),
            name: "Read".into(),
            arguments: json!({}),
        })
        .collect();
    journal
        .appendMessage(&Message {
            native: None,
            skill: None,
            source: None,
            id: "assistant".into(),
            role: "assistant".into(),
            blocks: calls
                .iter()
                .map(|call| ContentBlock {
                    kind: "toolCall".into(),
                    text: None,
                    toolCall: Some(call.clone()),
                    toolResult: None,
                    artifact: None,
                    nativeTool: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    for call in &calls {
        journal
            .beginCall(
                call,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
            )
            .await
            .unwrap();
    }
    let fast = ToolResult {
        skill: None,
        callId: "fast".into(),
        name: "Read".into(),
        content: json!({"text":"saved-before-crash"}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    };
    journal.recordCallResult(&fast).await.unwrap();
    journal.recordCallResult(&fast).await.unwrap();
    let mut conflict = fast.clone();
    conflict.content = json!({"text":"different"});
    assert_eq!(
        journal.recordCallResult(&conflict).await.unwrap_err().code,
        "tool.resultConflict"
    );
    assert!(
        !store.snapshot("s").await.unwrap()["messages"]
            .to_string()
            .contains("saved-before-crash")
    );
    // Simulate loss of the running batch, with only the second result persisted.
    store.recover().await.unwrap();
    let messages = journal.messages().await.unwrap();
    let results: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolResult.as_ref())
        .collect();
    assert_eq!(
        results
            .iter()
            .map(|result| result.callId.as_str())
            .collect::<Vec<_>>(),
        vec!["slow", "fast"]
    );
    assert!(results[0].isError);
    assert_eq!(results[1], &fast);
    let events = store.events("s", 0, 256).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "tool.result" && event.callId.as_deref() == Some("fast"))
            .count(),
        1
    );
}
#[tokio::test]
async fn immutableConfigurationPromptAbsenceAndMissingRevisions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    assert_eq!(snapshot.prompts["system"].content, "Workspace a.");
    let mut recipe = serde_json::to_value(&snapshot.recipe).unwrap();
    assert_eq!(
        store
            .publishConfig("recipes", 0, recipe.clone())
            .await
            .unwrap_err()
            .code,
        "config.revisionConflict"
    );
    recipe["revision"] = json!(2);
    recipe["prompts"] = json!({});
    store
        .publishConfig("recipes", 1, recipe.clone())
        .await
        .unwrap();
    assert_eq!(
        store
            .resolve(
                &VersionRef {
                    id: "agent".into(),
                    revision: 2
                },
                &BTreeMap::new()
            )
            .await
            .unwrap_err()
            .code,
        "prompt.required"
    );
    recipe["revision"] = json!(3);
    recipe["prompts"] = json!({"system":{"mode":"none"}});
    store.publishConfig("recipes", 2, recipe).await.unwrap();
    assert!(
        store
            .resolve(
                &VersionRef {
                    id: "agent".into(),
                    revision: 3
                },
                &BTreeMap::new()
            )
            .await
            .unwrap()
            .prompts
            .is_empty()
    );
    let mut prompt = store.config("prompts", "main", 1).await.unwrap();
    prompt["revision"] = json!(2);
    prompt["content"] = json!("Changed");
    store.publishConfig("prompts", 1, prompt).await.unwrap();
    assert_eq!(snapshot.prompts["system"].content, "Workspace a.");
    assert_eq!(
        store.config("prompts", "main", 99).await.unwrap_err().code,
        "config.missing"
    );
}
#[tokio::test]
async fn acceptanceEventsCursorAndRecoveryAreDurable() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        workflow: None,
        input: "hello".into(),
        attemptOf: None,
        attachments: None,
    };
    let (run, true) = store.acceptRun("s", "key", &request).await.unwrap() else {
        panic!("new acceptance")
    };
    let (same, false) = store.acceptRun("s", "key", &request).await.unwrap() else {
        panic!("retry")
    };
    assert_eq!(run.id, same.id);
    assert_eq!(
        store
            .acceptRun(
                "s",
                "key",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "different".into(),
                    attemptOf: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "idempotency.conflict"
    );
    assert_eq!(
        store
            .acceptRun("s", "other", &request)
            .await
            .unwrap_err()
            .code,
        "run.active"
    );
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    journal
        .emit("model.text", json!({"text":"partial"}))
        .await
        .unwrap();
    let cursor = store.session("s").await.unwrap().cursor.parse().unwrap();
    store.close().await;
    drop(journal);
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    let recovered = store.recover().await.unwrap();
    assert_eq!(recovered[0].state, RunState::Interrupted);
    let events = store.events("s", 0, 256).await.unwrap();
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.sequence, (index + 1).to_string());
    }
    assert_eq!(store.events("s", cursor, 256).await.unwrap().len(), 1);
    let view = store.snapshot("s").await.unwrap();
    assert_eq!(view["cursor"], events.last().unwrap().sequence);
    store.pruneEvents("s", cursor).await.unwrap();
    assert_eq!(
        store.events("s", 0, 10).await.unwrap_err().code,
        "events.resetRequired"
    );
    assert!(store.events("s", cursor, 10).await.is_ok());
}
#[tokio::test]
async fn unknownEffectIsNotRepeatedAndSuccessfulResultIsReusable() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "k",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "write".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    let read = ToolCall {
        id: "r".into(),
        name: "Read".into(),
        arguments: json!({"path":"x"}),
    };
    assert!(
        journal
            .beginCall(
                &read,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&read.name)
            )
            .await
            .unwrap()
            .is_none()
    );
    let result = ToolResult {
        skill: None,
        callId: "r".into(),
        name: "Read".into(),
        content: json!({"text":"saved"}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    };
    journal.finishCall(&result).await.unwrap();
    assert_eq!(
        journal
            .beginCall(
                &read,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&read.name)
            )
            .await
            .unwrap(),
        Some(result)
    );
    let write = ToolCall {
        id: "w".into(),
        name: "fixture.write".into(),
        arguments: json!({}),
    };
    journal
        .beginCall(
            &write,
            &SideEffect::Reconcile,
            &ArmillaryCore::ToolAttributePolicy::plain(&write.name),
        )
        .await
        .unwrap();
    // External effect happens, then the process dies before storing its result.
    std::fs::write(dir.path().join("external-effect"), "once").unwrap();
    let recovered = store.recover().await.unwrap();
    assert_eq!(recovered[0].state, RunState::ReconcileRequired);
    assert_eq!(
        journal
            .beginCall(
                &write,
                &SideEffect::Reconcile,
                &ArmillaryCore::ToolAttributePolicy::plain(&write.name)
            )
            .await
            .unwrap_err()
            .code,
        "tool.pendingEffect"
    );
    store.resolveRun(&run.id, "unknown", None).await.unwrap();
    let receipt = store.runEffect(&run.id, "w").await.unwrap();
    assert!(receipt.result.unwrap().isError);
    assert_eq!(receipt.attempts.len(), 1);
    assert_eq!(receipt.attempts[0].state, EffectAttemptState::Uncertain);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("external-effect")).unwrap(),
        "once"
    );
}
#[tokio::test]
async fn artifactsBackupCorruptionOwnershipAndNewSchema() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let artifact = store
        .publishArtifact("s", b"known bytes", "text/plain", json!({}))
        .await
        .unwrap();
    assert_eq!(
        store
            .artifact("wrong", &artifact.id)
            .await
            .unwrap_err()
            .code,
        "artifact.notFound"
    );
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restorePath = dir.path().join("restored");
    Store::restore(&backup, &restorePath).await.unwrap();
    assert_eq!(
        Store::restore(&backup, &restorePath)
            .await
            .unwrap_err()
            .code,
        "backup.exists"
    );
    let restored = Store::open(&restorePath).await.unwrap();
    assert_eq!(
        restored.artifact("s", &artifact.id).await.unwrap().1,
        b"known bytes"
    );
    assert!(restored.recover().await.unwrap().is_empty());
    restored.close().await;
    std::fs::write(backup.join("artifacts").join(&artifact.sha256), "broken").unwrap();
    let corruptRestore = dir.path().join("corrupt-restore");
    assert_eq!(
        Store::restore(&backup, &corruptRestore)
            .await
            .unwrap_err()
            .code,
        "artifact.corrupt"
    );
    assert!(!corruptRestore.exists());
    std::fs::write(backup.join("armillarium.sqlite3"), "broken database").unwrap();
    assert_eq!(
        Store::restore(&backup, &corruptRestore)
            .await
            .unwrap_err()
            .code,
        "backup.corrupt"
    );
    std::fs::write(
        dir.path().join("artifacts").join(&artifact.sha256),
        "corrupted",
    )
    .unwrap();
    assert_eq!(
        store.artifact("s", &artifact.id).await.unwrap_err().code,
        "artifact.corrupt"
    );
    std::fs::write(dir.path().join("staging/orphan"), "orphan").unwrap();
    assert_eq!(store.collectOrphans(Duration::ZERO).await.unwrap(), 1);
    store.close().await;
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("PRAGMA user_version=999")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    match Store::open(dir.path()).await {
        Err(error) => assert_eq!(error.code, "storage.incompatible"),
        Ok(_) => panic!("new schema accepted"),
    }
    let _: Value = json!({});
}

#[tokio::test]
async fn processCrashPreservesAcceptanceEventsAndRequiresEffectReconciliation() {
    const ENV: &str = "ARMILLARIUM_CRASH_TEST_DIRECTORY";
    if let Some(path) = std::env::var_os(ENV) {
        let path = std::path::PathBuf::from(path);
        let store = Store::open(&path).await.unwrap();
        let snapshot = seed(&store).await;
        store
            .createSession(
                "crashed",
                "a",
                &snapshot,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
        let (run, _) = store
            .acceptRun(
                "crashed",
                "lost-response",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "write".into(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        let journal = store.journal("crashed", &run.id);
        journal.transition(RunState::Running, None).await.unwrap();
        journal
            .beginCall(
                &ToolCall {
                    id: "effect".into(),
                    name: "fixture.write".into(),
                    arguments: json!({}),
                },
                &SideEffect::Reconcile,
                &ArmillaryCore::ToolAttributePolicy::plain("tool"),
            )
            .await
            .unwrap();
        std::fs::write(path.join("external-effect"), "exactly once").unwrap();
        // Abrupt process termination: no Drop handlers, HTTP response or SSE publication.
        std::process::exit(73);
    }
    let directory = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "processCrashPreservesAcceptanceEventsAndRequiresEffectReconciliation",
            "--nocapture",
        ])
        .env(ENV, directory.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let store = Store::open(directory.path()).await.unwrap();
    let recovered = store.recover().await.unwrap();
    assert_eq!(recovered.len(), 1);
    let run = &recovered[0];
    assert_eq!(run.state, RunState::ReconcileRequired);
    let (same, accepted) = store
        .acceptRun(
            "crashed",
            "lost-response",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "write".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    assert!(!accepted);
    assert_eq!(same.id, run.id);
    let receipt = store.runEffect(&same.id, "effect").await.unwrap();
    assert_eq!(receipt.attempts.len(), 1);
    assert_eq!(receipt.attempts[0].runId, run.id);
    assert_eq!(receipt.attempts[0].state, EffectAttemptState::Uncertain);
    assert!(receipt.result.is_none());
    assert_eq!(receipt, store.runEffect(&run.id, "effect").await.unwrap());
    let events = store.events("crashed", 0, 128).await.unwrap();
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.sequence, (index + 1).to_string());
    }
    let result = ToolResult {
        skill: None,
        callId: "effect".into(),
        name: "fixture.write".into(),
        content: json!({"verified":"exactly once"}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    };
    assert_eq!(
        store
            .reconcile(&run.id, &result, "")
            .await
            .unwrap_err()
            .code,
        "run.reconcileNote"
    );
    assert_eq!(
        store
            .reconcile(
                &run.id,
                &result,
                "Verified external file after process failure"
            )
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    assert!(
        store
            .acceptRun(
                "crashed",
                "implicit-retry",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "continue".into(),
                    attemptOf: None,
                    attachments: None,
                }
            )
            .await
            .is_err()
    );
    assert!(
        store
            .acceptRun(
                "crashed",
                "explicit-attempt",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "continue".into(),
                    attemptOf: Some(run.id.clone()),
                    attachments: None,
                }
            )
            .await
            .unwrap()
            .1
    );
    assert_eq!(
        std::fs::read_to_string(directory.path().join("external-effect")).unwrap(),
        "exactly once"
    );
}

struct BatchModel;
#[async_trait::async_trait]
impl ArmillaryCore::LanguageModel for BatchModel {
    async fn generate(
        &self,
        _: &ArmillaryCore::SessionContext,
        _: &[Message],
        _: &[ToolDefinition],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ArmillaryCore::ModelOutput> {
        Ok(ArmillaryCore::ModelOutput {
            message: Message {
                native: None,
                skill: None,
                source: None,
                id: "batch".into(),
                role: "assistant".into(),
                blocks: ["slow", "fast"]
                    .map(|id| ContentBlock {
                        kind: "toolCall".into(),
                        text: None,
                        toolCall: Some(ToolCall {
                            id: id.into(),
                            name: "Read".into(),
                            arguments: json!({}),
                        }),
                        toolResult: None,
                        artifact: None,
                        nativeTool: None,
                    })
                    .into(),
            },
            outputTokens: 1,
        })
    }
}
struct DelayedTools;
#[async_trait::async_trait]
impl ArmillaryCore::ToolHost for DelayedTools {
    fn describe(&self) -> Vec<ToolDefinition> {
        vec![]
    }
    fn validate(&self, _: &ToolCall) -> ArmillaryCore::Result<ToolDefinition> {
        Ok(serde_json::from_value(json!({"name":"Read","attributes":ArmillaryCore::ToolAttributePolicy::plain("Read"),"description":"Read fixture","inputSchema":{"type":"object"},"outputSchema":{},"sideEffect":"none","implementationDigest":"fixture"})).unwrap())
    }
    async fn invoke(
        &self,
        _: &ArmillaryCore::SessionContext,
        call: &ToolCall,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ToolResult> {
        if call.id == "slow" {
            std::future::pending::<()>().await;
        }
        Ok(ToolResult {
            skill: None,
            callId: call.id.clone(),
            name: call.name.clone(),
            content: json!({"text":"fast-result"}),
            isError: false,
            artifacts: vec![],
            receipt: None,
        })
    }
}
#[tokio::test]
async fn runtimeSavesFastResultWhileSiblingIsPendingAndRecoveryKeepsOrder() {
    use ArmillaryCore::{Control, Runtime, SessionContext};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut snapshot = seed(&store).await;
    snapshot.toolDefinitions = vec![
        ArmillaryCore::ToolHost::validate(
            &DelayedTools,
            &ToolCall {
                id: "pin".into(),
                name: "Read".into(),
                arguments: json!({}),
            },
        )
        .unwrap(),
    ];
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "batch",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "batch".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: run.id.clone(),
        workspaceId: "a".into(),
        snapshot,
        control: Arc::new(Control::default()),
    };
    let task = tokio::spawn(async move {
        Runtime {
            model: Arc::new(BatchModel),
            tools: Arc::new(DelayedTools),
            hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
        }
        .run(context, journal)
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if store
                .events("s", 0, 256)
                .await
                .unwrap()
                .iter()
                .any(|event| event.r#type == "tool.result" && event.payload["callId"] == "fast")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!task.is_finished());
    assert!(
        store
            .journal("s", &run.id)
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "tool")
    );
    task.abort();
    let _ = task.await;
    store.recover().await.unwrap();
    let messages = store.journal("s", &run.id).messages().await.unwrap();
    let results: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolResult.as_ref())
        .collect();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].callId, "slow");
    assert!(results[0].isError);
    assert_eq!(results[1].callId, "fast");
    assert_eq!(results[1].content, json!({"text":"fast-result"}));
}

#[tokio::test]
async fn contextObservationSurvivesReopenAndIsSessionScoped() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let config = seed(&store).await;
    for session in ["metered", "untouched"] {
        store
            .createSession(
                session,
                "a",
                &config,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
    }
    let (run, _) = store
        .acceptRun(
            "metered",
            "m",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "中文".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let before = store.snapshot("metered").await.unwrap();
    let measurement =
        ArmillaryCore::Context::measurement(&config.binding, "vllmRender", 123, Some(1000), 40)
            .unwrap();
    let composition = json!({"requestId": measurement.requestId, "systemBytes": 3,
        "messageBytes": 6, "toolExchangeBytes": 9, "toolDefinitionBytes": 12});
    let journal = store.journal("metered", &run.id);
    journal
        .emit(
            ArmillaryCore::Context::INPUT_COMPOSITION_EVENT,
            composition.clone(),
        )
        .await
        .unwrap();
    journal
        .emit("extension.context.measured", json!(measurement))
        .await
        .unwrap();
    assert!(
        store
            .snapshot("untouched")
            .await
            .unwrap()
            .get("contextMeasurement")
            .is_none()
    );
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    let after = store.snapshot("metered").await.unwrap();
    assert_eq!(after["messages"], before["messages"]);
    assert_eq!(after["contextMeasurement"], json!(measurement));
    assert_eq!(after["contextInputComposition"], composition);
    assert_eq!(
        after["cursor"].as_str().unwrap().parse::<u64>().unwrap(),
        before["cursor"].as_str().unwrap().parse::<u64>().unwrap() + 2
    );
    let other =
        ArmillaryCore::Context::measurement(&config.binding, "vllmRender", 50, None, 10).unwrap();
    store
        .journal("metered", &run.id)
        .emit("extension.context.measured", json!(other))
        .await
        .unwrap();
    let latest = store.snapshot("metered").await.unwrap();
    assert_eq!(latest["contextMeasurement"], json!(other));
    assert!(latest.get("contextInputComposition").is_none());
}

fn input(text: &str) -> RunRequest {
    RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        workflow: None,
        input: text.into(),
        attemptOf: None,
        attachments: None,
    }
}
async fn connect(dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn finishedRunRejectsLateTransitionsAndAnExpiredApprovalIsACancellation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store.acceptRun("s", "k", &input("ask")).await.unwrap();
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let waiting = tokio::spawn({
        let journal = journal.clone();
        async move {
            journal
                .approval(
                    &ToolCall {
                        id: "call".into(),
                        name: "fixture.write".into(),
                        arguments: json!({}),
                    },
                    None,
                    &ArmillaryCore::ToolAttributePolicy::plain("tool"),
                    None,
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while store.run(&run.id).await.unwrap().state != RunState::AwaitingPermission {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // Another owner finishes the Run while its approval is still undecided.
    store
        .journal("s", &run.id)
        .transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome.unwrap_err().code, "run.cancelled");
    assert_eq!(store.run(&run.id).await.unwrap().state, RunState::Cancelled);
    for late in [
        RunState::Running,
        RunState::Completed,
        RunState::Interrupted,
        RunState::Queued,
    ] {
        assert_eq!(
            journal.transition(late, None).await.unwrap_err().code,
            "run.invalidTransition"
        );
    }
    assert_eq!(store.run(&run.id).await.unwrap().state, RunState::Cancelled);
    let states: Vec<_> = store
        .events("s", 0, 256)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.r#type == "run.state")
        .map(|event| event.payload["state"].clone())
        .collect();
    assert_eq!(
        states,
        [
            json!("running"),
            json!("awaitingPermission"),
            json!("cancelled")
        ]
    );
}

#[tokio::test]
async fn concurrentOpenersApplyASchemaStepOnce() {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
    let dir = tempfile::tempdir().unwrap();
    // Both openers start against the same empty WAL database.
    let options = SqliteConnectOptions::new()
        .filename(dir.path().join("armillarium.sqlite3"))
        .create_if_missing(true);
    let mut empty = SqliteConnection::connect_with(&options).await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
        .fetch_one(&mut empty)
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    empty.close().await.unwrap();
    let (first, second) = tokio::join!(Store::open(dir.path()), Store::open(dir.path()));
    let (first, second) = (first.unwrap(), second.unwrap());
    first.close().await;
    second.close().await;
    let pool = connect(dir.path()).await;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, ArmillaryStore::SCHEMA_VERSION as i64);
    pool.close().await;
}

#[tokio::test]
async fn databaseOutsideTheKnownSchemaRangeIsRefused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path()).unwrap();
    // Tables without a schema version predate the baseline.
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.path().join("armillarium.sqlite3"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql("CREATE TABLE Sessions(Id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let fault = Store::open(dir.path()).await.err().unwrap();
    assert_eq!(fault.code, "storage.incompatible");
    let pool = connect(dir.path()).await;
    let tables: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type='table'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(tables, 1);
    sqlx::raw_sql(&format!(
        "PRAGMA user_version={}",
        ArmillaryStore::SCHEMA_VERSION + 1
    ))
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    assert_eq!(
        Store::open(dir.path()).await.err().unwrap().code,
        "storage.incompatible"
    );
}

#[tokio::test]
async fn scopedLookupsUseIndexesAndCancellationFindsOwnedProviderWork() {
    use sqlx::Row;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store.acceptRun("s", "k", &input("ask")).await.unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let pool = connect(dir.path()).await;
    for (query, index) in [
        (
            "SELECT Body FROM Messages WHERE SessionId='s' AND Ordinal>0 ORDER BY Ordinal",
            "MessageSession",
        ),
        (
            "SELECT Body FROM Messages WHERE RunId='r' ORDER BY Ordinal",
            "MessageRun",
        ),
        (
            "SELECT Payload FROM Events WHERE SessionId='s' AND Kind='k' ORDER BY Sequence DESC LIMIT 1",
            "EventSessionKind",
        ),
        (
            "SELECT 1 FROM Runs WHERE EXISTS(SELECT 1 FROM GatewayCalls c JOIN GatewayAttempts a ON a.CallId=c.Id WHERE c.OwnerRun=Runs.Id AND a.State IN ('dispatched','streaming','uncertain'))",
            "GatewayCallOwnerRun",
        ),
    ] {
        let plan: Vec<String> = sqlx::query(&format!("EXPLAIN QUERY PLAN {query}"))
            .fetch_all(&pool)
            .await
            .unwrap()
            .iter()
            .map(|row| row.get("detail"))
            .collect();
        assert!(
            plan.iter().any(|step| step.contains(index)),
            "{query}: {plan:?}"
        );
    }
    let intents = || async {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM RunCancelIntents WHERE RunId=?")
            .bind(&run.id)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    // An Agent's provider call names the same Run but is not owned by it.
    for (call, owner) in [
        ("foreign", json!({"kind":"agent","runId":run.id})),
        (
            "owned",
            json!({"kind":"run","sessionId":"s","runId":run.id}),
        ),
    ] {
        sqlx::query(
            "INSERT INTO GatewayCalls(Id,Request,Body,Consumer,CreatedMs) VALUES(?,'{}',?,'c',1)",
        )
        .bind(call)
        .bind(json!({"spec":{"intent":{"owner":owner}}}).to_string())
        .execute(&pool)
        .await
        .unwrap();
    }
    let owners: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT Id,OwnerRun FROM GatewayCalls ORDER BY Id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        owners,
        [
            ("foreign".into(), None),
            ("owned".into(), Some(run.id.clone()))
        ]
    );
    let dispatch = |call: &'static str| {
        sqlx::query("INSERT INTO GatewayAttempts(Id,CallId,Number,State,InstanceId,Consumer,CreatedMs,Admission,Body) VALUES(?,?,1,'dispatched','i','c',1,'{}','{}')")
            .bind(format!("attempt-{call}"))
            .bind(call)
            .execute(&pool)
    };
    dispatch("foreign").await.unwrap();
    store.requestRunCancel(&run.id).await.unwrap();
    assert_eq!(intents().await, 0);
    dispatch("owned").await.unwrap();
    store.requestRunCancel(&run.id).await.unwrap();
    assert_eq!(intents().await, 1);
    pool.close().await;
}

#[tokio::test]
async fn reconciliationChecksArtifactOwnershipWithoutReadingContent() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "other",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .publishArtifact("absent", b"evidence", "text/plain", json!({}))
            .await
            .unwrap_err()
            .code,
        "session.notFound"
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join("artifacts"))
            .unwrap()
            .count()
            + std::fs::read_dir(dir.path().join("staging"))
                .unwrap()
                .count(),
        0
    );
    let (run, _) = store.acceptRun("s", "k", &input("write")).await.unwrap();
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let call = ToolCall {
        id: "effect".into(),
        name: "fixture.write".into(),
        arguments: json!({}),
    };
    journal
        .beginCall(
            &call,
            &SideEffect::Reconcile,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    journal
        .transition(RunState::Interrupted, None)
        .await
        .unwrap();
    assert_eq!(
        store.run(&run.id).await.unwrap().state,
        RunState::ReconcileRequired
    );
    let foreign = store
        .publishArtifact("other", b"foreign", "text/plain", json!({}))
        .await
        .unwrap();
    let owned = store
        .publishArtifact("s", b"evidence", "text/plain", json!({}))
        .await
        .unwrap();
    assert_eq!(store.artifact("s", &owned.id).await.unwrap().1, b"evidence");
    {
        use tokio::io::AsyncReadExt;
        let (reference, mut file) = store.openArtifact("s", &owned.id).await.unwrap();
        assert_eq!(reference, owned);
        let mut content = Vec::new();
        file.read_to_end(&mut content).await.unwrap();
        assert_eq!(content, b"evidence");
    }
    let openFault = |id: &str| {
        let (store, id) = (store.clone(), id.to_owned());
        async move {
            store
                .openArtifact("s", &id)
                .await
                .err()
                .map(|error| error.code)
        }
    };
    assert_eq!(
        openFault(&foreign.id).await.as_deref(),
        Some("artifact.notFound")
    );
    let result = |artifact: &ArtifactRef| ToolResult {
        skill: None,
        callId: "effect".into(),
        name: "fixture.write".into(),
        content: json!({"verified":true}),
        isError: false,
        artifacts: vec![artifact.clone()],
        receipt: None,
    };
    assert_eq!(
        store
            .reconcile(&run.id, &result(&foreign), "checked")
            .await
            .unwrap_err()
            .code,
        "artifact.notFound"
    );
    let content = dir.path().join("artifacts").join(&owned.sha256);
    std::fs::remove_file(&content).unwrap();
    assert_eq!(
        store
            .reconcile(&run.id, &result(&owned), "checked")
            .await
            .unwrap_err()
            .code,
        "artifact.missing"
    );
    assert_eq!(
        openFault(&owned.id).await.as_deref(),
        Some("artifact.missing")
    );
    std::fs::write(&content, b"short").unwrap();
    assert_eq!(
        openFault(&owned.id).await.as_deref(),
        Some("artifact.corrupt")
    );
    assert_eq!(
        store
            .reconcile(&run.id, &result(&owned), "checked")
            .await
            .unwrap_err()
            .code,
        "artifact.corrupt"
    );
    // Reconciliation checks the record and the stored size, never the content.
    std::fs::write(&content, b"EVIDENCE").unwrap();
    assert_eq!(openFault(&owned.id).await, None);
    assert_eq!(
        store
            .reconcile(&run.id, &result(&owned), "checked")
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    assert_eq!(
        store.artifact("s", &owned.id).await.unwrap_err().code,
        "artifact.corrupt"
    );
}

#[tokio::test]
async fn subscriptionsReportCommittedChangesOfTheirTopicAndLeaveNoEntryBehind() {
    use ArmillaryStore::Topic;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "other",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .subscribe(Topic::Session("absent".into()))
            .await
            .err()
            .unwrap()
            .code,
        "session.notFound"
    );
    assert_eq!(store.subscribedTopics(), 0);
    let mut session = store.subscribe(Topic::Session("s".into())).await.unwrap();
    let mut second = store.subscribe(Topic::Session("s".into())).await.unwrap();
    let mut approvals = store.subscribe(Topic::Approvals).await.unwrap();
    assert_eq!(store.subscribedTopics(), 2);
    let mut runs = store.subscribe(Topic::Runs).await.unwrap();
    let mut inputs = store.subscribe(Topic::SessionInputs).await.unwrap();
    let quiet = Duration::from_millis(150);

    // Another Session's change is not this topic's change.
    store
        .setSessionState("other", SessionState::Pausing)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(quiet, session.changed())
            .await
            .is_err()
    );

    // A queued Run cannot await permission: the approval row is written and
    // then rolled back with its transaction, so nothing is reported.
    let (run, _) = store.acceptRun("s", "k", &input("ask")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), session.changed())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), runs.changed())
        .await
        .unwrap();
    assert!(tokio::time::timeout(quiet, inputs.changed()).await.is_err());
    store
        .enqueueInput(
            "s",
            "queued",
            &serde_json::from_value(json!({"input":"later","priority":"next"})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), inputs.changed())
        .await
        .unwrap();
    assert!(tokio::time::timeout(quiet, runs.changed()).await.is_err());
    tokio::time::timeout(Duration::from_secs(3), session.changed())
        .await
        .unwrap();
    drop((runs, inputs));
    let call = ToolCall {
        id: "call".into(),
        name: "fixture.write".into(),
        arguments: json!({}),
    };
    assert_eq!(
        store
            .journal("s", &run.id)
            .approval(
                &call,
                None,
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
                None,
                &tokio_util::sync::CancellationToken::new()
            )
            .await
            .unwrap_err()
            .code,
        "run.invalidTransition"
    );
    assert!(
        tokio::time::timeout(quiet, approvals.changed())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(quiet, session.changed())
            .await
            .is_err()
    );

    // Changes committed before the wait are not missed, and several of them
    // complete one wait.
    let journal = store.journal("s", &run.id);
    journal.emit("extension.one", json!({})).await.unwrap();
    journal.emit("extension.two", json!({})).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), session.changed())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(quiet, session.changed())
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(3), second.changed())
        .await
        .unwrap();

    // Pause is a change of the Session record.
    store
        .setSessionState("s", SessionState::Pausing)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), session.changed())
        .await
        .unwrap();

    drop(session);
    assert_eq!(store.subscribedTopics(), 2);
    drop(second);
    assert_eq!(store.subscribedTopics(), 1);
    drop(approvals);
    assert_eq!(store.subscribedTopics(), 0);
}

/// Polls `operation` until it has returned pending `polls` times, then drops it.
async fn abandonAfter<T>(operation: impl Future<Output = T>, polls: usize) {
    let mut operation = std::pin::pin!(operation);
    let mut remaining = polls;
    std::future::poll_fn(|context| {
        if operation.as_mut().poll(context).is_pending() {
            remaining -= 1;
            if remaining > 0 {
                return std::task::Poll::Pending;
            }
        }
        std::task::Poll::Ready(())
    })
    .await
}

#[tokio::test]
async fn writeAbandonedAtAnySuspensionLeavesTheNextWriterUnblockedAndItsCommitReported() {
    use ArmillaryCore::Gateway::Ledger::GatewayLedger;
    use ArmillaryStore::Topic;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    store
        .createSession(
            "s",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "other",
            "a",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let mut watched = store.subscribe(Topic::Session("s".into())).await.unwrap();
    let toggled = |state: &SessionState| match state {
        SessionState::Active => SessionState::Paused,
        _ => SessionState::Active,
    };
    for polls in 1..=24 {
        let before = store.session("s").await.unwrap().state;
        // A transaction that takes the write lock when it opens, and one that
        // reads before it writes, each dropped at the same depth.
        abandonAfter(store.recoverGatewayAttempts(2000), polls).await;
        abandonAfter(store.setSessionState("s", toggled(&before)), polls).await;
        // The next writer reads before it writes, so it fails at once if a
        // transaction of this Store still holds the write lock.
        let other = store.session("other").await.unwrap().state;
        store
            .setSessionState("other", toggled(&other))
            .await
            .unwrap_or_else(|fault| panic!("write after {polls} polls: {fault:?}"));
        // The abandoned write has ended by now: either it never committed, or
        // its commit is visible and was reported.
        if store.session("s").await.unwrap().state != before {
            tokio::time::timeout(Duration::from_secs(3), watched.changed())
                .await
                .unwrap_or_else(|_| {
                    panic!("commit abandoned after {polls} polls was not reported")
                });
        }
    }
    store.close().await;
}

#[tokio::test]
async fn historySearchAdvancesAcrossAnEmptyWindowAndDoesNotRepeatNewMessages() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    for session in ["history", "unrelated"] {
        store
            .createSession(
                session,
                "a",
                &snapshot,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
    }
    let request: RunRequest = serde_json::from_value(json!({"input":"fixture"})).unwrap();
    let (run, _) = store.acceptRun("history", "run", &request).await.unwrap();
    let (other, _) = store.acceptRun("unrelated", "run", &request).await.unwrap();
    let journal = store.journal("history", &run.id);
    let message = |index: &str, value: &str| {
        let mut message = ArmillaryCore::textMessage("user", value);
        message.id = format!("message-{index}");
        message
    };
    journal
        .appendMessage(&message("original", &format!("{}查找", "甲".repeat(450))))
        .await
        .unwrap();
    for index in 0..160 {
        journal
            .appendMessage(&message(&index.to_string(), "a regular message"))
            .await
            .unwrap();
    }
    store
        .journal("unrelated", &other.id)
        .appendMessage(&message("unrelated", "查找"))
        .await
        .unwrap();

    let empty = store.sessionHistory("history", None, "查找").await.unwrap();
    assert!(empty.items.is_empty());
    let second = store
        .sessionHistory(
            "history",
            Some(empty.before.unwrap().parse().unwrap()),
            "查找",
        )
        .await
        .unwrap();
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].messageId, "message-original");
    assert!(second.items[0].preview.ends_with("查找") && second.items[0].truncated);
    assert!(second.before.is_none());

    let first = store.sessionHistory("history", None, "").await.unwrap();
    assert_eq!(first.items.len(), 40);
    journal
        .appendMessage(&message("new", "newly arrived"))
        .await
        .unwrap();
    let older = store
        .sessionHistory("history", Some(first.before.unwrap().parse().unwrap()), "")
        .await
        .unwrap();
    assert_eq!(older.items[0].messageId, "message-119");
    assert!(older.items.iter().all(|item| {
        first
            .items
            .iter()
            .all(|prior| prior.ordinal != item.ordinal)
    }));
    store.close().await;
}

#[tokio::test]
async fn sessionBranchCopiesTheSelectedPrefixWithoutCreatingOrReplayingRuns() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    let terms = ArmillaryStore::SessionTerms::persistent();
    store
        .createSession("history", "a", &snapshot, &terms)
        .await
        .unwrap();
    let source = store.session("history").await.unwrap();
    let request: RunRequest = serde_json::from_value(json!({"input":"initial question"})).unwrap();
    let (run, _) = store.acceptRun(&source.id, "run", &request).await.unwrap();
    let journal = store.journal(&source.id, &run.id);
    let cut = ArmillaryCore::textMessage("assistant", "selected answer");
    let later = ArmillaryCore::textMessage("user", "after the boundary");
    journal.appendMessage(&cut).await.unwrap();
    journal.appendMessage(&later).await.unwrap();

    let boundary = SessionBranchRequest {
        throughMessageId: cut.id.clone(),
    };
    let (first, second) = tokio::join!(
        store.createBranch("child", &source, &boundary, snapshot.clone(), &terms),
        store.createBranch("child", &source, &boundary, snapshot.clone(), &terms),
    );
    let first = first.unwrap();
    assert_eq!(first, second.unwrap());
    assert_eq!(first.lineage.parentSessionId, source.id);
    assert_eq!(first.lineage.throughMessageId, cut.id);
    assert_eq!(first.lineage.messageCount, 2);
    assert_eq!(
        store
            .createBranch(
                "child",
                &source,
                &SessionBranchRequest {
                    throughMessageId: later.id
                },
                snapshot,
                &terms,
            )
            .await
            .unwrap_err()
            .code,
        "idempotency.conflict"
    );
    let child = store.snapshot("child").await.unwrap();
    assert_eq!(child["runs"], json!([]));
    assert_eq!(child["messages"].as_array().unwrap().len(), 2);
    assert_eq!(child["messages"][1]["blocks"][0]["text"], "selected answer");
    assert_ne!(child["messages"][1]["id"], cut.id);
    assert_eq!(
        store.snapshot("history").await.unwrap()["messages"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    store.close().await;
}

#[tokio::test]
async fn identicalHistoryArtifactsReuseTheReceiptWithinOneSession() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    for session in ["history", "isolated"] {
        store
            .createSession(
                session,
                "a",
                &snapshot,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
    }
    let bytes = br#"{"fixture":"original"}"#;
    let (first, retry) = tokio::join!(
        store.publishArtifactOnce("history", bytes, "application/json", json!({})),
        store.publishArtifactOnce("history", bytes, "application/json", json!({})),
    );
    let first = first.unwrap();
    assert_eq!(retry.unwrap(), first);
    assert!(store.artifact("isolated", &first.id).await.is_err());
    store.close().await;
    let reopened = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        reopened.artifact("history", &first.id).await.unwrap().1,
        bytes
    );
    reopened.close().await;
}

#[tokio::test]
async fn languageSelectionsAreAtomicExactAndFrozen() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let legacy = seed(&store).await;
    assert_eq!(legacy.prompts["system"].reference.language, None);
    let def = json!({"id":"review","revision":1,"x-editor-note":"retain","variables":["path"],"variants":{
        "EN":"Describe the observed failure.","la":"Describe the observed failure.","zh-cn":"列出 {{path}} 的触发条件。"}});
    let accepted = store
        .publishConfig("prompts", 0, def.clone())
        .await
        .unwrap();
    assert_eq!(accepted["x-editor-note"], "retain");
    assert_eq!(accepted["variants"]["zh-CN"], def["variants"]["zh-cn"]);
    for bad in [
        json!({"EN":"a","en":"b"}),
        json!({"x-toolongsubtag":"a"}),
        json!({"bad-tag-!":"a"}),
        json!({"en":"{{other}}"}),
        json!({"en":"{{path"}),
        json!({"en":" "}),
        json!({}),
    ] {
        let mut next = accepted.clone();
        next["revision"] = 2.into();
        next["variants"] = bad;
        assert!(store.publishConfig("prompts", 1, next).await.is_err());
    }
    assert_eq!(
        store
            .latestConfig("prompts", "review")
            .await
            .unwrap()
            .revision,
        1
    );
    let slot = json!({"mode":"reference","reference":{"id":"review","revision":1,"language":"en"}});
    let mut recipe = serde_json::to_value(&legacy.recipe).unwrap();
    {
        let obj = recipe.as_object_mut().unwrap();
        obj.remove("id");
        obj.remove("revision");
    }
    recipe["prompts"] = json!({"system":slot,"compact":slot});
    let family = json!({"id":"check","revision":1,"root":recipe,"branches":{"cn":{"prompts":{"system":{"reference":{"language":"ZH-cn"}}}},"latin":{"prompts":{"system":{"reference":{"language":"la"}}}}}});
    store
        .publishConfig("recipeFamilies", 0, family.clone())
        .await
        .unwrap();
    for tag in [Value::Null, json!("zh")] {
        let mut rejected = family.clone();
        rejected["revision"] = 2.into();
        rejected["branches"]["cn"]["prompts"]["system"]["reference"]["language"] = tag;
        let error = store
            .publishConfig("recipeFamilies", 1, rejected)
            .await
            .unwrap_err();
        assert_eq!(error.params["purpose"], "system");
        assert_eq!(error.params["available"], json!(["en", "la", "zh-CN"]));
    }
    let key = |id: &str| VersionRef {
        id: id.into(),
        revision: 1,
    };
    let empty = BTreeMap::new();
    let en = store.resolve(&key("check"), &empty).await.unwrap();
    let la = store.resolve(&key("check@latin"), &empty).await.unwrap();
    assert_eq!(en.prompts["system"].sha256, la.prompts["system"].sha256);
    assert_ne!(
        en.prompts["system"].reference,
        la.prompts["system"].reference
    );
    assert_eq!(
        store
            .resolve(&key("check@cn"), &empty)
            .await
            .unwrap_err()
            .code,
        "prompt.missingVariable"
    );
    let cn = store
        .resolve(
            &key("check@cn"),
            &BTreeMap::from([("path".into(), "src".into())]),
        )
        .await
        .unwrap();
    assert_eq!(cn.prompts["system"].content, "列出 src 的触发条件。");
    assert_eq!(
        cn.prompts["system"].reference.language.as_deref(),
        Some("zh-CN")
    );
    assert_eq!(cn.prompts["compact"], en.prompts["compact"]);
    let mut next = accepted.clone();
    next["revision"] = 2.into();
    next["variants"]["en"] = "Revised".into();
    store.publishConfig("prompts", 1, next).await.unwrap();
    assert_eq!(
        store.resolve(&key("check"), &empty).await.unwrap().prompts,
        en.prompts
    );
    assert_eq!(
        store
            .publishConfig("prompts", 0, def)
            .await
            .unwrap_err()
            .code,
        "config.revisionConflict"
    );
}

#[tokio::test]
async fn KeyStatusSurvivesIssueLookupAndRevocation() {
    use ArmillaryProtocol::{KeyCreate, KeyStatus, PrincipalCreate};
    let Directory = tempfile::tempdir().unwrap();
    let Store = Store::open(Directory.path()).await.unwrap();
    let Grant = json!({"kind":"ids","ids":[]});
    let Access = serde_json::from_value(
        json!({"scopes":[],"grants":{"models":Grant,"recipes":Grant,"workspaces":Grant}}),
    )
    .unwrap();
    let Principal = PrincipalCreate {
        id: "owner".into(),
        name: "Owner".into(),
        access: Access,
    };
    Store.createPrincipal(&Principal, None).await.unwrap();
    let Create = KeyCreate {
        name: "fixture".into(),
        access: Principal.access,
        expiresAt: None,
    };
    let Key = Store
        .createKey("owner", "k1", "test-verifier", &Create, None)
        .await
        .unwrap();
    assert_eq!(Key.status, KeyStatus::Active);
    assert_eq!(Store.keys("owner", None, 5).await.unwrap().items[0], Key);
    assert_eq!(
        Store.storedKey("k1").await.unwrap().unwrap().verifier,
        "test-verifier"
    );
    assert_eq!(
        Store.revokeKey("owner", "k1").await.unwrap().status,
        KeyStatus::Revoked
    );
}
