use super::*;
use ArmillaryServerCore::TriggerConfig;
use ArmillaryStore::TriggerAdmission;
#[path = "TriggerBoundaries.rs"]
mod Boundaries;

fn Now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn Flow() -> Value {
    Definition(
        vec![Node("result", json!({"$Input":""}), json!({}))],
        json!({"$Step":"result","Pointer":""}),
    )
}
fn EventDefinition(Id: &str) -> TriggerDefinition {
    serde_json::from_value(json!({"Id":Id,"Revision":1,"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"work",
        "Schedule":{"Kind":"Event","Name":"Ready","PayloadSchema":{"type":"object","required":["Value"]}},
        "Action":{"Kind":"Workflow","Workflow":"flow","Input":{},"EventPayload":true},"Overlap":"Defer","ExpiresAtUnixMs":0})).unwrap()
}
fn Delivery(Key: &str) -> TriggerEventRequest {
    TriggerEventRequest {
        Revision: 1,
        Name: "Ready".into(),
        IdempotencyKey: Key.into(),
        Payload: json!({"Value":"星"}),
    }
}
async fn Publish(Host: &Arc<Host>, Definition: TriggerDefinition) -> TriggerView {
    Host.PublishTrigger(
        &ArmillaryServerCore::Caller::LocalOwner,
        &TriggerPublishRequest {
            ExpectedVersion: 0,
            Definition,
        },
    )
    .await
    .unwrap()
}
async fn Enable(Host: &Arc<Host>, View: &TriggerView) -> TriggerView {
    Host.SetTriggerState(
        &ArmillaryServerCore::Caller::LocalOwner,
        &View.Definition.Id,
        &TriggerStateRequest {
            ExpectedVersion: View.Version,
            State: "Enabled".into(),
        },
    )
    .await
    .unwrap()
}
async fn FireState(Host: &Host, Id: &str, Fire: &str, State: &str) -> TriggerFireView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let View = Host.TriggerFire(Id, Fire).await.unwrap();
            if View.State == State {
                break View;
            }
            assert_ne!(View.State, "Failed", "{View:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn Approve(Host: &Host, Session: &str, Decision: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Snapshot = Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                .await
                .unwrap();
            if let Some(Approval) = Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|Approval| Approval["Status"] == "Pending")
            {
                assert_eq!(Approval["Call"]["Name"], "StartJob");
                assert_eq!(Approval["Preview"]["Job"]["Kind"], "Escapement");
                Host.DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Approval["Id"].as_str().unwrap(),
                    Decision,
                    Approval["Preview"]["Digest"].as_str(),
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
async fn RunState(Host: &Host, Run: &str, State: RunState) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
            .await
            .unwrap()
            .State
            != State
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn AssertTriggersAreUnavailableUntilTheServiceStarts(Fixture: &Fixture) {
    assert_eq!(
        Fixture.Host.Triggers().await.unwrap_err().Code,
        "Trigger.Unavailable"
    );
    assert!(
        !Fixture
            .Host
            .Meta()
            .Features
            .contains(&"ServiceTriggers".into())
    );
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
}

async fn AssertInterruptedRunRetriesOnlyWithItsWorkflowSelector(
    Fixture: &Fixture,
    Session: &str,
    Run: &str,
) {
    assert_eq!(
        Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    let Selector = Fixture
        .Host
        .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
        .await
        .unwrap()
        .Workflow;
    assert!(Selector.is_some());
    assert_eq!(
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                &Id(),
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: "Retry".into(),
                    AttemptOf: Some(Run.into()),
                    Driven: None,
                    Workflow: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.AttemptSelector"
    );
    let Retry = Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            &Id(),
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Input: "Retry".into(),
                AttemptOf: Some(Run.into()),
                Driven: None,
                Workflow: Selector,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    RunState(&Fixture.Host, &Retry.Id, RunState::Completed).await;
    assert_eq!(
        Fixture
            .Host
            .Jobs(&ArmillaryServerCore::Caller::LocalOwner, Session, None)
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    assert_eq!(Fixture.Probe.Calls.lock().await["result"], 1);
}

async fn AssertDeniedApprovalSubmitsNoJob(Fixture: &Fixture) {
    let Denied = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Event",
            &Delivery("Denied"),
        )
        .await
        .unwrap();
    let Denied = FireState(&Fixture.Host, "Event", &Denied.Id, "Submitted").await;
    Approve(&Fixture.Host, Denied.SessionId.as_deref().unwrap(), "Deny").await;
    RunState(
        &Fixture.Host,
        Denied.RunId.as_deref().unwrap(),
        RunState::Failed,
    )
    .await;
    assert!(
        Fixture
            .Host
            .Jobs(
                &ArmillaryServerCore::Caller::LocalOwner,
                Denied.SessionId.as_deref().unwrap(),
                None
            )
            .await
            .unwrap()
            .Items
            .is_empty()
    );
}

async fn AssertDeletedTriggerReplaysOnlyKnownDeliveries(
    Fixture: &Fixture,
    ActiveVersion: u64,
    ReceiptId: &str,
) {
    Fixture
        .Host
        .SetTriggerState(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Event",
            &TriggerStateRequest {
                ExpectedVersion: ActiveVersion,
                State: "Deleted".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Delivery("one")
            )
            .await
            .unwrap()
            .Id,
        ReceiptId
    );
    assert!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Delivery("new")
            )
            .await
            .is_err()
    );
    assert_eq!(
        Fixture
            .Host
            .TriggerHistory("Event", None)
            .await
            .unwrap()
            .Items
            .len(),
        2
    );
}

#[tokio::test]
async fn EventDeliveryIsOwnedIdempotentAndUsesRealWorkflowApprovalPath() {
    let mut Fixture = Fixture::New(Flow()).await;
    Fixture.Model.abort(); // A selected workflow must not ask a model to reinterpret its action.
    AssertTriggersAreUnavailableUntilTheServiceStarts(&Fixture).await;
    let Paused = Publish(&Fixture.Host, EventDefinition("Event")).await;
    assert_eq!(Paused.State, "Paused");
    assert!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Delivery("one")
            )
            .await
            .is_err()
    );
    let Active = Enable(&Fixture.Host, &Paused).await;
    assert!(
        Fixture
            .Host
            .SetTriggerState(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &TriggerStateRequest {
                    ExpectedVersion: 1,
                    State: "Paused".into()
                }
            )
            .await
            .is_err()
    );
    let Receipt = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Event",
            &Delivery("one"),
        )
        .await
        .unwrap();
    let Other = Publish(&Fixture.Host, EventDefinition("other")).await;
    assert_eq!(
        Fixture
            .Host
            .TriggerFire(&Other.Definition.Id, &Receipt.Id)
            .await
            .unwrap_err()
            .Code,
        "Trigger.NotFound"
    );
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Delivery("one")
            )
            .await
            .unwrap()
            .Id,
        Receipt.Id
    );
    let mut Conflicting = Delivery("one");
    Conflicting.Payload = json!({"Value":2});
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Conflicting
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.IdempotencyConflict"
    );
    let Submitted = FireState(&Fixture.Host, "Event", &Receipt.Id, "Submitted").await;
    let Session = Submitted.SessionId.as_deref().unwrap();
    let Run = Submitted.RunId.as_deref().unwrap();
    let Accepted = Fixture
        .Host
        .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
        .await
        .unwrap();
    assert_eq!(
        json!(Accepted.Actor),
        json!({"Kind":"Trigger","TriggerId":Submitted.TriggerId, "Revision":Submitted.Revision,"FireId":Submitted.Id})
    );
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Event",
                &Delivery("busy")
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.Busy"
    );
    assert!(
        Fixture
            .Host
            .Jobs(&ArmillaryServerCore::Caller::LocalOwner, Session, None)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Approve(&Fixture.Host, Session, "Approve").await;
    RunState(&Fixture.Host, Run, RunState::Completed).await;
    let Job = Fixture
        .Host
        .Jobs(&ArmillaryServerCore::Caller::LocalOwner, Session, None)
        .await
        .unwrap()
        .Items[0]
        .Id
        .clone();
    let Done = Fixture.Wait(Session, &Job, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, Session, &Done).await,
        json!({"Value":"星"})
    );
    // An exit after Job acceptance but before the direct Run's final transition
    // leaves the Run recorded as running. Startup recovery interrupts it.
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Runs SET State='Running' WHERE Id=?")
        .bind(Run)
        .execute(&Database)
        .await
        .unwrap();
    Database.close().await;
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    AssertInterruptedRunRetriesOnlyWithItsWorkflowSelector(&Fixture, Session, Run).await;
    AssertDeniedApprovalSubmitsNoJob(&Fixture).await;
    AssertDeletedTriggerReplaysOnlyKnownDeliveries(&Fixture, Active.Version, &Receipt.Id).await;
    Fixture.Finish().await;
}

async fn ForceDue(Host: &Host, Id: &str, Nominal: u64) {
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Triggers SET NextNominalMs=?,NextDueMs=? WHERE Id=?")
        .bind(Nominal as i64)
        .bind(Nominal as i64)
        .bind(Id)
        .execute(&Database)
        .await
        .unwrap();
    Database.close().await;
}
async fn FirstFire(Host: &Host, Id: &str) -> TriggerFireView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Fire) = Host.TriggerHistory(Id, None).await.unwrap().Items.first() {
                break Fire.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn MissedOneShotRequiresReviewAndRecurringCatchupIsCoalesced() {
    let Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    // Keep the next real tick clear of both asynchronous submissions, even at a minute boundary.
    const MinuteMs: u64 = 60_000;
    const HourMs: u64 = 60 * MinuteMs;
    let Next = (Now() / MinuteMs + 30) * MinuteMs;
    let Expression = format!("{} * * * *", Next / MinuteMs % 60);
    let mut Definition = EventDefinition("Review");
    Definition.Schedule = serde_json::from_value(json!({
        "Kind":"Cron", "Expression":Expression, "Timezone":"UTC", "Fold":"First", "Gap":"Skip",
        "Recurring":false, "MissedPolicy":"Review", "GraceSeconds":1, "JitterSeconds":0
    }))
    .unwrap();
    let Active = Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, Definition.clone()).await,
    )
    .await;
    ForceDue(&Fixture.Host, "Review", Next - HourMs).await;
    let Fire = FirstFire(&Fixture.Host, "Review").await;
    assert_eq!(Fire.NominalUnixMs, Next - HourMs);
    assert_eq!(Fire.State, "Missed");
    assert!(Fire.SessionId.is_none());
    Fixture
        .Host
        .SetTriggerState(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Review",
            &TriggerStateRequest {
                ExpectedVersion: Active.Version,
                State: "Paused".into(),
            },
        )
        .await
        .unwrap();
    Fixture
        .Host
        .DecideTriggerFire(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Review",
            &Fire.Id,
            &TriggerFireDecision {
                Decision: "Run".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        Fixture
            .Host
            .DecideTriggerFire(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Review",
                &Fire.Id,
                &TriggerFireDecision {
                    Decision: "Skip".into()
                }
            )
            .await
            .is_err()
    );
    let Submitted = FireState(&Fixture.Host, "Review", &Fire.Id, "Submitted").await;
    assert_eq!(
        Fixture
            .Host
            .DecideTriggerFire(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Review",
                &Fire.Id,
                &TriggerFireDecision {
                    Decision: "Run".into()
                }
            )
            .await
            .unwrap()
            .Id,
        Fire.Id
    );
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            Submitted.SessionId.as_deref().unwrap(),
            "close",
        )
        .await
        .unwrap();
    Definition.Id = "catchup".into();
    if let TriggerSchedule::Cron(Schedule) = &mut Definition.Schedule {
        Schedule.Recurring = true;
        Schedule.MissedPolicy = "Once".into();
    }
    Enable(&Fixture.Host, &Publish(&Fixture.Host, Definition).await).await;
    let Missed = Next - 24 * HourMs;
    ForceDue(&Fixture.Host, "catchup", Missed).await;
    let Caught = FirstFire(&Fixture.Host, "catchup").await;
    assert_eq!(Caught.NominalUnixMs, Missed);
    FireState(&Fixture.Host, "catchup", &Caught.Id, "Submitted").await;
    assert_eq!(
        Fixture
            .Host
            .TriggerHistory("catchup", None)
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    assert_eq!(
        Fixture.Host.Trigger("catchup").await.unwrap().NextDueUnixMs,
        Some(Next)
    );
    Fixture.Finish().await;
}

#[tokio::test]
async fn PublicationPreviewExpirationSchemaAndCapacityAreExplicit() {
    let Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 1 })
        .unwrap();
    let mut Definition = EventDefinition("one");
    if let TriggerSchedule::Event(Schedule) = &mut Definition.Schedule {
        Schedule.PayloadSchema =
            serde_json::from_value(json!({"$ref":"https://example.invalid/schema"})).unwrap();
    }
    assert_eq!(
        Fixture
            .Host
            .PublishTrigger(
                &ArmillaryServerCore::Caller::LocalOwner,
                &TriggerPublishRequest {
                    ExpectedVersion: 0,
                    Definition: Definition.clone()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.Schema"
    );
    Definition = EventDefinition("one");
    Definition.ExpiresAtUnixMs = Now() - 1;
    assert_eq!(
        Fixture
            .Host
            .PublishTrigger(
                &ArmillaryServerCore::Caller::LocalOwner,
                &TriggerPublishRequest {
                    ExpectedVersion: 0,
                    Definition
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.Expired"
    );
    let One = Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, EventDefinition("one")).await,
    )
    .await;
    let Two = Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, EventDefinition("two")).await,
    )
    .await;
    let mut Invalid = Delivery("Invalid");
    Invalid.Payload = json!({"missing":true});
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(&ArmillaryServerCore::Caller::LocalOwner, "one", &Invalid)
            .await
            .unwrap_err()
            .Code,
        "Trigger.Payload"
    );
    let First = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "one",
            &Delivery("one"),
        )
        .await
        .unwrap();
    FireState(&Fixture.Host, "one", &First.Id, "Submitted").await;
    assert_eq!(
        Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "two",
                &Delivery("two")
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.Busy"
    );
    // A model prompt template changing only through an explicit revision cannot alter this trigger.
    let mut Changed = One.Definition.clone();
    Changed.Revision = 2;
    assert!(
        Fixture
            .Host
            .PublishTrigger(
                &ArmillaryServerCore::Caller::LocalOwner,
                &TriggerPublishRequest {
                    ExpectedVersion: One.Version,
                    Definition: Changed
                }
            )
            .await
            .is_err()
    );
    assert_eq!(Two.Definition.Revision, 1);
    Fixture.Finish().await;
}

#[tokio::test]
async fn TriggerRecoveryChild() {
    let Ok(Stage) = std::env::var("ARMILLARY_TEST_TRIGGER_STAGE") else {
        return;
    };
    let Fixture = Fixture::New(Flow()).await;
    let Seed = Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "r".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    let Trigger = Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, EventDefinition("crash")).await,
    )
    .await;
    // Stop supervision before constructing each durable crash boundary directly.
    Fixture.Host.Stop().await;
    let Request = Delivery("crash-event");
    let Hash = Digest(&ArmillaryServerPorts::StableJson::ToVec(&Request).unwrap());
    let Time = Now();
    let Fire = Fixture
        .Host
        .Store
        .AdmitTrigger(TriggerAdmission {
            Trigger: &Trigger,
            OccurrenceKey: "event:crash-event",
            RequestHash: &Hash,
            Payload: &Request.Payload,
            NominalMs: Time,
            NowMs: Time,
            State: "Pending",
            Next: None,
            MaxActive: 2,
        })
        .await
        .unwrap()
        .unwrap();
    if Stage != "admitted" {
        let Pending = Fixture
            .Host
            .Store
            .PendingTriggerFires()
            .await
            .unwrap()
            .pop()
            .unwrap()
            .Record
            .unwrap();
        let Snapshot = Fixture.Host.Store.SessionSnapshot(&Seed.Id).await.unwrap();
        let Session = Fixture
            .Host
            .Store
            .CreateTriggerSession(&Pending, &Snapshot)
            .await
            .unwrap();
        assert_eq!(
            Fixture
                .Host
                .Store
                .CreateTriggerSession(&Pending, &Snapshot)
                .await
                .unwrap(),
            Session
        );
        if Stage == "Run" {
            Fixture
                .Host
                .Store
                .AcceptRun(
                    &Session,
                    &Fire.Id,
                    &RunRequest {
                        TimeZone: None,
                        CompactionWindow: None,
                        Controls: None,
                        Compaction: None,
                        Skill: None,
                        Input: ArmillaryServerPorts::StableJson::ToString(&WorkflowRunInput {
                            ConfirmationDigest: None,
                            Candidate: None,
                            Workflow: "flow".into(),
                            Input: Request.Payload.clone(),
                        })
                        .unwrap(),
                        AttemptOf: None,
                        Driven: None,
                        Workflow: Some(WorkflowRunInput {
                            ConfirmationDigest: None,
                            Candidate: None,
                            Workflow: "flow".into(),
                            Input: Request.Payload,
                        }),
                        Attachments: None,
                    },
                )
                .await
                .unwrap();
        } else if Stage == "Closed" {
            Fixture
                .Host
                .Store
                .SetSessionState(&Session, SessionState::Closing)
                .await
                .unwrap();
        }
    }
    std::fs::write(
        std::env::var("ARMILLARY_TEST_TRIGGER_REPORT").unwrap(),
        json!({"Config":Fixture.Host.Config,"fire":Fire.Id,"Stage":Stage}).to_string(),
    )
    .unwrap();
    std::process::exit(73);
}

#[tokio::test]
async fn ActualProcessExitPreservesOccurrenceSessionAndAcceptedRunIdentity() {
    for Stage in ["admitted", "Session", "Run", "Closed"] {
        let Report = tempfile::NamedTempFile::new().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ServiceTriggerTests::TriggerRecoveryChild",
                "--nocapture",
            ])
            .env("ARMILLARY_TEST_TRIGGER_STAGE", Stage)
            .env("ARMILLARY_TEST_TRIGGER_REPORT", Report.path())
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(73));
        let Report: Value = serde_json::from_slice(&std::fs::read(Report.path()).unwrap()).unwrap();
        let Config: HostConfig = serde_json::from_value(Report["Config"].clone()).unwrap();
        let Path = Config.DataDir.parent().unwrap().to_path_buf();
        let Host =
            Host::Open(
                Config,
                ArmillaryServerCore::HostExtensions {
                    WorkflowNodes: vec![Probe::New("v1")],
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
        Host.StartServiceTriggers(TriggerConfig { MaxActive: 2 })
            .unwrap();
        let Fire = Report["fire"].as_str().unwrap();
        let Record = FireState(
            &Host,
            "crash",
            Fire,
            if Stage == "Closed" {
                "Failed"
            } else {
                "Submitted"
            },
        )
        .await;
        assert_eq!(
            Host.Sessions(&ArmillaryServerCore::Caller::LocalOwner)
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            Host.DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "crash",
                &Delivery("crash-event")
            )
            .await
            .unwrap()
            .Id,
            Fire
        );
        if Stage == "Run" {
            assert_eq!(Record.Run.unwrap().State, RunState::Interrupted);
            assert!(
                Host.Jobs(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Record.SessionId.as_deref().unwrap(),
                    None
                )
                .await
                .unwrap()
                .Items
                .is_empty()
            );
        } else if Stage == "Closed" {
            assert_eq!(
                Host.Store
                    .Session(Record.SessionId.as_deref().unwrap())
                    .await
                    .unwrap()
                    .State,
                SessionState::Closed
            );
            assert!(Record.RunId.is_none());
        } else {
            Approve(&Host, Record.SessionId.as_deref().unwrap(), "Approve").await;
            RunState(&Host, Record.RunId.as_deref().unwrap(), RunState::Completed).await;
            assert_eq!(
                Host.Jobs(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Record.SessionId.as_deref().unwrap(),
                    None
                )
                .await
                .unwrap()
                .Items
                .len(),
                1
            );
        }
        Host.Stop().await;
        drop(Host);
        std::fs::remove_dir_all(Path).unwrap();
    }
}

#[tokio::test]
async fn ATriggerKeepsItsRecipeFromDeletion() {
    let Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    Publish(&Fixture.Host, EventDefinition("Event")).await;
    let Refused = Fixture
        .Host
        .DeleteConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes", "r", 1)
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Config.InUse");
    assert_eq!(
        Refused.Params["References"],
        json!([{"Kind":"Triggers","Id":"Event"}])
    );
    assert!(
        Fixture
            .Host
            .Configs("Recipes")
            .await
            .unwrap()
            .iter()
            .any(|Recipe| Recipe["Id"] == "r")
    );
}
