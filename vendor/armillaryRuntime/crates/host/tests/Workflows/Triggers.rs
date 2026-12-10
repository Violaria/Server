use super::*;
use ArmillaryHost::TriggerConfig;
use ArmillaryStore::TriggerAdmission;
#[path = "TriggerBoundaries.rs"]
mod Boundaries;

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn flow() -> Value {
    definition(
        vec![node("result", json!({"$input":""}), json!({}))],
        json!({"$step":"result","pointer":""}),
    )
}
fn eventDefinition(id: &str) -> TriggerDefinition {
    serde_json::from_value(json!({"id":id,"revision":1,"recipe":{"id":"r","revision":1},"workspaceId":"work",
        "schedule":{"kind":"event","name":"ready","payloadSchema":{"type":"object","required":["value"]}},
        "action":{"kind":"workflow","workflow":"flow","input":{},"eventPayload":true},"overlap":"defer","expiresAtUnixMs":0})).unwrap()
}
fn delivery(key: &str) -> TriggerEventRequest {
    TriggerEventRequest {
        revision: 1,
        name: "ready".into(),
        idempotencyKey: key.into(),
        payload: json!({"value":"星"}),
    }
}
async fn publish(host: &Arc<Host>, definition: TriggerDefinition) -> TriggerView {
    host.publishTrigger(
        &ArmillaryHost::Caller::LocalOwner,
        &TriggerPublishRequest {
            expectedVersion: 0,
            definition,
        },
    )
    .await
    .unwrap()
}
async fn enable(host: &Arc<Host>, view: &TriggerView) -> TriggerView {
    host.setTriggerState(
        &ArmillaryHost::Caller::LocalOwner,
        &view.definition.id,
        &TriggerStateRequest {
            expectedVersion: view.version,
            state: "enabled".into(),
        },
    )
    .await
    .unwrap()
}
async fn fireState(host: &Host, id: &str, fire: &str, state: &str) -> TriggerFireView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let view = host.triggerFire(id, fire).await.unwrap();
            if view.state == state {
                break view;
            }
            assert_ne!(view.state, "failed", "{view:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn approve(host: &Host, session: &str, decision: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                .await
                .unwrap();
            if let Some(approval) = snapshot["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|approval| approval["status"] == "pending")
            {
                assert_eq!(approval["call"]["name"], "StartJob");
                assert_eq!(approval["preview"]["job"]["kind"], "escapement");
                host.decidePreparedApproval(
                    &ArmillaryHost::Caller::LocalOwner,
                    approval["id"].as_str().unwrap(),
                    decision,
                    approval["preview"]["digest"].as_str(),
                )
                .await
                .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn runState(host: &Host, run: &str, state: RunState) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while host
            .run(&ArmillaryHost::Caller::LocalOwner, run)
            .await
            .unwrap()
            .state
            != state
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn assertTriggersAreUnavailableUntilTheServiceStarts(fixture: &Fixture) {
    assert_eq!(
        fixture.host.triggers().await.unwrap_err().code,
        "trigger.unavailable"
    );
    assert!(
        !fixture
            .host
            .meta()
            .features
            .contains(&"serviceTriggers".into())
    );
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
}

async fn assertInterruptedRunRetriesOnlyWithItsWorkflowSelector(
    fixture: &Fixture,
    session: &str,
    run: &str,
) {
    assert_eq!(
        fixture
            .host
            .run(&ArmillaryHost::Caller::LocalOwner, run)
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    let selector = fixture
        .host
        .run(&ArmillaryHost::Caller::LocalOwner, run)
        .await
        .unwrap()
        .workflow;
    assert!(selector.is_some());
    assert_eq!(
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                &id(),
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    input: "retry".into(),
                    attemptOf: Some(run.into()),
                    workflow: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "workflow.attemptSelector"
    );
    let retry = fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            session,
            &id(),
            RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                input: "retry".into(),
                attemptOf: Some(run.into()),
                workflow: selector,
                attachments: None,
            },
        )
        .await
        .unwrap();
    runState(&fixture.host, &retry.id, RunState::Completed).await;
    assert_eq!(
        fixture
            .host
            .jobs(&ArmillaryHost::Caller::LocalOwner, session, None)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(fixture.probe.calls.lock().await["result"], 1);
}

async fn assertDeniedApprovalSubmitsNoJob(fixture: &Fixture) {
    let denied = fixture
        .host
        .deliverTriggerEvent(
            &ArmillaryHost::Caller::LocalOwner,
            "event",
            &delivery("denied"),
        )
        .await
        .unwrap();
    let denied = fireState(&fixture.host, "event", &denied.id, "submitted").await;
    approve(&fixture.host, denied.sessionId.as_deref().unwrap(), "deny").await;
    runState(
        &fixture.host,
        denied.runId.as_deref().unwrap(),
        RunState::Failed,
    )
    .await;
    assert!(
        fixture
            .host
            .jobs(
                &ArmillaryHost::Caller::LocalOwner,
                denied.sessionId.as_deref().unwrap(),
                None
            )
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

async fn assertDeletedTriggerReplaysOnlyKnownDeliveries(
    fixture: &Fixture,
    activeVersion: u64,
    receiptId: &str,
) {
    fixture
        .host
        .setTriggerState(
            &ArmillaryHost::Caller::LocalOwner,
            "event",
            &TriggerStateRequest {
                expectedVersion: activeVersion,
                state: "deleted".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &delivery("one")
            )
            .await
            .unwrap()
            .id,
        receiptId
    );
    assert!(
        fixture
            .host
            .deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &delivery("new")
            )
            .await
            .is_err()
    );
    assert_eq!(
        fixture
            .host
            .triggerHistory("event", None)
            .await
            .unwrap()
            .items
            .len(),
        2
    );
}

#[tokio::test]
async fn eventDeliveryIsOwnedIdempotentAndUsesRealWorkflowApprovalPath() {
    let mut fixture = Fixture::new(flow()).await;
    fixture.model.abort(); // A selected workflow must not ask a model to reinterpret its action.
    assertTriggersAreUnavailableUntilTheServiceStarts(&fixture).await;
    let paused = publish(&fixture.host, eventDefinition("event")).await;
    assert_eq!(paused.state, "paused");
    assert!(
        fixture
            .host
            .deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &delivery("one")
            )
            .await
            .is_err()
    );
    let active = enable(&fixture.host, &paused).await;
    assert!(
        fixture
            .host
            .setTriggerState(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &TriggerStateRequest {
                    expectedVersion: 1,
                    state: "paused".into()
                }
            )
            .await
            .is_err()
    );
    let receipt = fixture
        .host
        .deliverTriggerEvent(
            &ArmillaryHost::Caller::LocalOwner,
            "event",
            &delivery("one"),
        )
        .await
        .unwrap();
    let other = publish(&fixture.host, eventDefinition("other")).await;
    assert_eq!(
        fixture
            .host
            .triggerFire(&other.definition.id, &receipt.id)
            .await
            .unwrap_err()
            .code,
        "trigger.notFound"
    );
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &delivery("one")
            )
            .await
            .unwrap()
            .id,
        receipt.id
    );
    let mut conflicting = delivery("one");
    conflicting.payload = json!({"value":2});
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(&ArmillaryHost::Caller::LocalOwner, "event", &conflicting)
            .await
            .unwrap_err()
            .code,
        "trigger.idempotencyConflict"
    );
    let submitted = fireState(&fixture.host, "event", &receipt.id, "submitted").await;
    let session = submitted.sessionId.as_deref().unwrap();
    let run = submitted.runId.as_deref().unwrap();
    let accepted = fixture
        .host
        .run(&ArmillaryHost::Caller::LocalOwner, run)
        .await
        .unwrap();
    assert_eq!(
        json!(accepted.actor),
        json!({"kind":"trigger","triggerId":submitted.triggerId, "revision":submitted.revision,"fireId":submitted.id})
    );
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "event",
                &delivery("busy")
            )
            .await
            .unwrap_err()
            .code,
        "trigger.busy"
    );
    assert!(
        fixture
            .host
            .jobs(&ArmillaryHost::Caller::LocalOwner, session, None)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    approve(&fixture.host, session, "approve").await;
    runState(&fixture.host, run, RunState::Completed).await;
    let job = fixture
        .host
        .jobs(&ArmillaryHost::Caller::LocalOwner, session, None)
        .await
        .unwrap()
        .items[0]
        .id
        .clone();
    let done = fixture.wait(session, &job, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, session, &done).await,
        json!({"value":"星"})
    );
    // An exit after Job acceptance but before the direct Run's final transition
    // leaves the Run recorded as running. Startup recovery interrupts it.
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Runs SET State='running' WHERE Id=?")
        .bind(run)
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    assertInterruptedRunRetriesOnlyWithItsWorkflowSelector(&fixture, session, run).await;
    assertDeniedApprovalSubmitsNoJob(&fixture).await;
    assertDeletedTriggerReplaysOnlyKnownDeliveries(&fixture, active.version, &receipt.id).await;
    fixture.finish().await;
}

async fn forceDue(host: &Host, id: &str, nominal: u64) {
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Triggers SET NextNominalMs=?,NextDueMs=? WHERE Id=?")
        .bind(nominal as i64)
        .bind(nominal as i64)
        .bind(id)
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
}
async fn firstFire(host: &Host, id: &str) -> TriggerFireView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(fire) = host.triggerHistory(id, None).await.unwrap().items.first() {
                break fire.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn missedOneShotRequiresReviewAndRecurringCatchupIsCoalesced() {
    let fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    let mut definition = eventDefinition("review");
    definition.schedule=serde_json::from_value(json!({"kind":"cron","expression":"* * * * *","timezone":"UTC","fold":"first","gap":"skip","recurring":false,"missedPolicy":"review","graceSeconds":1,"jitterSeconds":0})).unwrap();
    let active = enable(
        &fixture.host,
        &publish(&fixture.host, definition.clone()).await,
    )
    .await;
    forceDue(&fixture.host, "review", now() - 600000).await;
    let fire = firstFire(&fixture.host, "review").await;
    assert_eq!(fire.state, "missed");
    assert!(fire.sessionId.is_none());
    fixture
        .host
        .setTriggerState(
            &ArmillaryHost::Caller::LocalOwner,
            "review",
            &TriggerStateRequest {
                expectedVersion: active.version,
                state: "paused".into(),
            },
        )
        .await
        .unwrap();
    fixture
        .host
        .decideTriggerFire(
            &ArmillaryHost::Caller::LocalOwner,
            "review",
            &fire.id,
            &TriggerFireDecision {
                decision: "run".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        fixture
            .host
            .decideTriggerFire(
                &ArmillaryHost::Caller::LocalOwner,
                "review",
                &fire.id,
                &TriggerFireDecision {
                    decision: "skip".into()
                }
            )
            .await
            .is_err()
    );
    let submitted = fireState(&fixture.host, "review", &fire.id, "submitted").await;
    assert_eq!(
        fixture
            .host
            .decideTriggerFire(
                &ArmillaryHost::Caller::LocalOwner,
                "review",
                &fire.id,
                &TriggerFireDecision {
                    decision: "run".into()
                }
            )
            .await
            .unwrap()
            .id,
        fire.id
    );
    fixture
        .host
        .lifecycle(
            &ArmillaryHost::Caller::LocalOwner,
            submitted.sessionId.as_deref().unwrap(),
            "close",
        )
        .await
        .unwrap();
    definition.id = "catchup".into();
    if let TriggerSchedule::Cron(schedule) = &mut definition.schedule {
        schedule.recurring = true;
        schedule.missedPolicy = "once".into();
    }
    enable(&fixture.host, &publish(&fixture.host, definition).await).await;
    forceDue(&fixture.host, "catchup", now() - 86400000).await;
    let caught = firstFire(&fixture.host, "catchup").await;
    fireState(&fixture.host, "catchup", &caught.id, "submitted").await;
    assert_eq!(
        fixture
            .host
            .triggerHistory("catchup", None)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert!(
        fixture
            .host
            .trigger("catchup")
            .await
            .unwrap()
            .nextDueUnixMs
            .unwrap()
            > now()
    );
    fixture.finish().await;
}

#[tokio::test]
async fn publicationPreviewExpirationSchemaAndCapacityAreExplicit() {
    let fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 1 })
        .unwrap();
    let mut definition = eventDefinition("one");
    if let TriggerSchedule::Event(schedule) = &mut definition.schedule {
        schedule.payloadSchema =
            serde_json::from_value(json!({"$ref":"https://example.invalid/schema"})).unwrap();
    }
    assert_eq!(
        fixture
            .host
            .publishTrigger(
                &ArmillaryHost::Caller::LocalOwner,
                &TriggerPublishRequest {
                    expectedVersion: 0,
                    definition: definition.clone()
                }
            )
            .await
            .unwrap_err()
            .code,
        "trigger.schema"
    );
    definition = eventDefinition("one");
    definition.expiresAtUnixMs = now() - 1;
    assert_eq!(
        fixture
            .host
            .publishTrigger(
                &ArmillaryHost::Caller::LocalOwner,
                &TriggerPublishRequest {
                    expectedVersion: 0,
                    definition
                }
            )
            .await
            .unwrap_err()
            .code,
        "trigger.expired"
    );
    let one = enable(
        &fixture.host,
        &publish(&fixture.host, eventDefinition("one")).await,
    )
    .await;
    let two = enable(
        &fixture.host,
        &publish(&fixture.host, eventDefinition("two")).await,
    )
    .await;
    let mut invalid = delivery("invalid");
    invalid.payload = json!({"missing":true});
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(&ArmillaryHost::Caller::LocalOwner, "one", &invalid)
            .await
            .unwrap_err()
            .code,
        "trigger.payload"
    );
    let first = fixture
        .host
        .deliverTriggerEvent(&ArmillaryHost::Caller::LocalOwner, "one", &delivery("one"))
        .await
        .unwrap();
    fireState(&fixture.host, "one", &first.id, "submitted").await;
    assert_eq!(
        fixture
            .host
            .deliverTriggerEvent(&ArmillaryHost::Caller::LocalOwner, "two", &delivery("two"))
            .await
            .unwrap_err()
            .code,
        "trigger.busy"
    );
    // A model prompt template changing only through an explicit revision cannot alter this trigger.
    let mut changed = one.definition.clone();
    changed.revision = 2;
    assert!(
        fixture
            .host
            .publishTrigger(
                &ArmillaryHost::Caller::LocalOwner,
                &TriggerPublishRequest {
                    expectedVersion: one.version,
                    definition: changed
                }
            )
            .await
            .is_err()
    );
    assert_eq!(two.definition.revision, 1);
    fixture.finish().await;
}

#[tokio::test]
async fn triggerRecoveryChild() {
    let Ok(stage) = std::env::var("ARMILLARY_TEST_TRIGGER_STAGE") else {
        return;
    };
    let fixture = Fixture::new(flow()).await;
    let seed = fixture
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "r".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    let trigger = enable(
        &fixture.host,
        &publish(&fixture.host, eventDefinition("crash")).await,
    )
    .await;
    // Stop supervision before constructing each durable crash boundary directly.
    fixture.host.stop().await;
    let request = delivery("crash-event");
    let hash = digest(&ArmillaryCore::StableJson::toVec(&request).unwrap());
    let time = now();
    let fire = fixture
        .host
        .store
        .admitTrigger(TriggerAdmission {
            trigger: &trigger,
            occurrenceKey: "event:crash-event",
            requestHash: &hash,
            payload: &request.payload,
            nominalMs: time,
            nowMs: time,
            state: "pending",
            next: None,
            maxActive: 2,
        })
        .await
        .unwrap()
        .unwrap();
    if stage != "admitted" {
        let pending = fixture
            .host
            .store
            .pendingTriggerFires()
            .await
            .unwrap()
            .pop()
            .unwrap()
            .record
            .unwrap();
        let snapshot = fixture.host.store.sessionSnapshot(&seed.id).await.unwrap();
        let session = fixture
            .host
            .store
            .createTriggerSession(&pending, &snapshot)
            .await
            .unwrap();
        assert_eq!(
            fixture
                .host
                .store
                .createTriggerSession(&pending, &snapshot)
                .await
                .unwrap(),
            session
        );
        if stage == "run" {
            fixture
                .host
                .store
                .acceptRun(
                    &session,
                    &fire.id,
                    &RunRequest {
                        compactionWindow: None,
                        controls: None,
                        compaction: None,
                        skill: None,
                        input: ArmillaryCore::StableJson::toString(&WorkflowRunInput {
                            confirmationDigest: None,
                            candidate: None,
                            workflow: "flow".into(),
                            input: request.payload.clone(),
                        })
                        .unwrap(),
                        attemptOf: None,
                        workflow: Some(WorkflowRunInput {
                            confirmationDigest: None,
                            candidate: None,
                            workflow: "flow".into(),
                            input: request.payload,
                        }),
                        attachments: None,
                    },
                )
                .await
                .unwrap();
        } else if stage == "closed" {
            fixture
                .host
                .store
                .setSessionState(&session, SessionState::Closing)
                .await
                .unwrap();
        }
    }
    std::fs::write(
        std::env::var("ARMILLARY_TEST_TRIGGER_REPORT").unwrap(),
        json!({"config":fixture.host.config,"fire":fire.id,"stage":stage}).to_string(),
    )
    .unwrap();
    std::process::exit(73);
}

#[tokio::test]
async fn actualProcessExitPreservesOccurrenceSessionAndAcceptedRunIdentity() {
    for stage in ["admitted", "session", "run", "closed"] {
        let report = tempfile::NamedTempFile::new().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ServiceTriggerTests::triggerRecoveryChild",
                "--nocapture",
            ])
            .env("ARMILLARY_TEST_TRIGGER_STAGE", stage)
            .env("ARMILLARY_TEST_TRIGGER_REPORT", report.path())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let report: Value = serde_json::from_slice(&std::fs::read(report.path()).unwrap()).unwrap();
        let config: HostConfig = serde_json::from_value(report["config"].clone()).unwrap();
        let path = config.dataDir.parent().unwrap().to_path_buf();
        let host = Host::open(
            config,
            ArmillaryHost::HostExtensions {
                workflowNodes: vec![Probe::new("v1")],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        host.startServiceTriggers(TriggerConfig { maxActive: 2 })
            .unwrap();
        let fire = report["fire"].as_str().unwrap();
        let record = fireState(
            &host,
            "crash",
            fire,
            if stage == "closed" {
                "failed"
            } else {
                "submitted"
            },
        )
        .await;
        assert_eq!(
            host.sessions(&ArmillaryHost::Caller::LocalOwner)
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            host.deliverTriggerEvent(
                &ArmillaryHost::Caller::LocalOwner,
                "crash",
                &delivery("crash-event")
            )
            .await
            .unwrap()
            .id,
            fire
        );
        if stage == "run" {
            assert_eq!(record.run.unwrap().state, RunState::Interrupted);
            assert!(
                host.jobs(
                    &ArmillaryHost::Caller::LocalOwner,
                    record.sessionId.as_deref().unwrap(),
                    None
                )
                .await
                .unwrap()
                .items
                .is_empty()
            );
        } else if stage == "closed" {
            assert_eq!(
                host.store
                    .session(record.sessionId.as_deref().unwrap())
                    .await
                    .unwrap()
                    .state,
                SessionState::Closed
            );
            assert!(record.runId.is_none());
        } else {
            approve(&host, record.sessionId.as_deref().unwrap(), "approve").await;
            runState(&host, record.runId.as_deref().unwrap(), RunState::Completed).await;
            assert_eq!(
                host.jobs(
                    &ArmillaryHost::Caller::LocalOwner,
                    record.sessionId.as_deref().unwrap(),
                    None
                )
                .await
                .unwrap()
                .items
                .len(),
                1
            );
        }
        host.stop().await;
        drop(host);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[tokio::test]
async fn aTriggerKeepsItsRecipeFromDeletion() {
    let fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    publish(&fixture.host, eventDefinition("event")).await;
    let refused = fixture
        .host
        .deleteConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", "r", 1)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "config.inUse");
    assert_eq!(
        refused.params["references"],
        json!([{"kind":"triggers","id":"event"}])
    );
    assert!(
        fixture
            .host
            .configs("recipes")
            .await
            .unwrap()
            .iter()
            .any(|recipe| recipe["id"] == "r")
    );
}
