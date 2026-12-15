#[path = "Ledger/Book.rs"]
mod Book;
#[path = "Ledger/Candidates.rs"]
mod Candidates;
#[path = "Ledger/Operations.rs"]
mod Operations;
#[path = "Ledger/Selection.rs"]
mod Selection;
#[path = "Ledger/SelectorSampling.rs"]
mod SelectorSampling;
use ArmillaryGateway::*;
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Gateway::{GatewayConfigurationStore, Ledger::*},
    InferenceJournal, ModelOutput, RunJournal, SamplingJournal, SamplingKind, SamplingReservation,
    TextMessage, TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn Snapshot(Strategy: &str) -> GatewayRouteSnapshot {
    let Policy = json!({"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16});
    let mut Candidates = Vec::new();
    let mut Targets = Vec::new();
    for (Id, Weight, Priority) in [("a", 2, 1), ("b", 1, 0)] {
        let Reference = json!({"Id":Id});
        let Binding = json!({"Id":Id,"Revision":1,"Instance":Reference,"ProviderModel":"same-model","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{"native_extension":{"opaque":true}},"Recipe":{"Version":"1","Profile":"Agent"}});
        let Instance = json!({"Id":Id,"Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:8000","SecretRef":Id,"ResourceGroup":"shared-gpu","MaxConcurrency":1,"Parameters":{"contextMeter":"Utf8Estimate"}});
        Candidates.push(json!({"Id":Id,"Target":{"Kind":"Model","Reference":Reference},"Weight":Weight,"Priority":Priority}));
        Targets.push(json!({"Id":Id,"Kind":"Model","Model":{"Binding":Binding,"Instance":Instance},"DriverDigest":"a".repeat(64),"InstancePolicy":{"Id":Id,"Revision":1,"Instance":Reference,"Enabled":true}}));
    }
    serde_json::from_value(json!({"Route":{"Id":"main","Revision":1,"Enabled":true,"Aliases":["brain"],"Strategy":Strategy,"Policy":{"Id":"local","Revision":1},"Requirements":{"Capabilities":["Chat"],"Profiles":[],"ContinuationFormats":[]},"Candidates":Candidates},"Policy":Policy,"Targets":Targets})).unwrap()
}

fn Admissions() -> Vec<CandidateAdmission> {
    ["a", "b"]
        .into_iter()
        .map(|Id| CandidateAdmission {
            Id: Id.into(),
            Rejection: None,
        })
        .collect()
}

fn Publish(Operation: &str, Kind: &str, Value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"OperationId":Operation,"ExpectedRevision":Value["Revision"].as_u64().unwrap()-1,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()
}
async fn Setup(Strategy: &str, Quota: bool) -> (tempfile::TempDir, Store, GatewayRouteSnapshot) {
    SetupModel(Strategy, Quota, "vLLM", "same-model").await
}
async fn SetupModel(
    Strategy: &str,
    Quota: bool,
    Driver: &str,
    Model: &str,
) -> (tempfile::TempDir, Store, GatewayRouteSnapshot) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Snapshot = Snapshot(Strategy);
    if Quota {
        Store.PublishGatewayConfiguration(&Publish("Quota","Quotas",json!({"Id":"shared","Revision":1,"Enabled":true,"Limits":[{"Id":"Output","Metric":"Output","Unit":"Token","Limit":"100","PeriodSeconds":60,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}))).await.unwrap();
    }
    Store
        .PublishGatewayConfiguration(&Publish("policy", "Policies", json!(Snapshot.Policy)))
        .await
        .unwrap();
    for Target in &mut Snapshot.Targets {
        let GatewayFrozenTarget::Model(Target) = Target else {
            unreachable!()
        };
        Target.Model.Instance.Driver = Driver.into();
        Target.Model.Binding.ProviderModel = Model.into();
        Store
            .PublishConfig("Instances", 0, json!(Target.Model.Instance))
            .await
            .unwrap();
        Store
            .PublishConfig("Bindings", 0, json!(Target.Model.Binding))
            .await
            .unwrap();
        if Quota {
            Target.InstancePolicy.QuotaGroup = Some(ConfigRef {
                Id: "shared".into(),
            });
        }
        Store
            .PublishGatewayConfiguration(&Publish(
                &format!("instance-{}", Target.Id),
                "InstancePolicies",
                json!(Target.InstancePolicy),
            ))
            .await
            .unwrap();
    }
    Store
        .PublishGatewayConfiguration(&Publish("route", "Routes", json!(Snapshot.Route)))
        .await
        .unwrap();
    (Dir, Store, Snapshot)
}
fn Spec(Snapshot: &GatewayRouteSnapshot, Id: &str) -> CallSpec {
    CallSpec{SelectionId: None,Intent:serde_json::from_value(json!({"CallId":Id,"Owner":{"Kind":"Host","OperationId":Id},"Consumer":"main","Purpose":"Generate","RequestDigest":"b".repeat(64),"CreatedAtUnixMs":1000})).unwrap(),Route:Some(Snapshot.clone()),FixedTarget:None}
}
async fn Prepare(
    Store: &Store,
    Spec: &CallSpec,
    Estimate: Option<&str>,
    Execution: Option<ExecutionReservation>,
) -> ArmillaryServerPorts::Result<GatewayAttempt> {
    let Id = format!("attempt:{}", Spec.Intent.CallId);
    PrepareRoutedCall(
        Store,
        Spec,
        RoutedAdmission {
            Bound: None,
            EffectiveRequestDigests: Default::default(),
            AttemptId: &Id,
            Candidates: &Admissions(),
            Estimates: Estimate
                .map(|Quantity| {
                    vec![QuotaEstimate {
                        Group: VersionRef {
                            Id: "shared".into(),
                            Revision: 1,
                        },
                        LimitId: "Output".into(),
                        Quantity: Quantity.into(),
                    }]
                })
                .unwrap_or_default(),
            Execution,
            NowUnixMs: Spec.Intent.CreatedAtUnixMs,
        },
    )
    .await
}
fn Response(Attempt: &GatewayAttempt, Payload: Value, Amount: Option<&str>) -> AcceptedResponse {
    AcceptedResponse {
        Settlement: GatewaySettlement {
            OperationId: format!("settle:{}", Attempt.AttemptId),
            AttemptId: Attempt.AttemptId.clone(),
            State: "Settled".into(),
            DispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            Usage: GatewayUsage {
                ReportedTier: None,
                Quantities: vec![GatewayUsageQuantity {
                    Metric: "Output".into(),
                    Unit: "Token".into(),
                    Quantity: Amount.map(str::to_string),
                    Provenance: if Amount.is_some() {
                        GatewayUsageProvenance::Reported
                    } else {
                        GatewayUsageProvenance::Unavailable
                    },
                    IncludedIn: None,
                }],
                Raw: None,
            },
            Costs: vec![],
            ResultDigest: Some(ResponseDigest(&Payload).unwrap()),
            ErrorCode: None,
            SettledAtUnixMs: 1100,
        },
        Payload,
    }
}
fn Query() -> GatewayUsageQuery {
    serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":200}))
        .unwrap()
}
async fn Run(Store: &Store) -> RunView {
    SessionRun(Store, "s", None).await
}
async fn SessionRun(Store: &Store, Session: &str, Principal: Option<&str>) -> RunView {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Budget.MaxOutputTokens = 200;
    Store
        .CreateSession(
            Session,
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms {
                PrincipalId: Principal.map(str::to_owned),
                ..ArmillaryStore::SessionTerms::Persistent()
            },
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRunSelected(
            Session,
            "root",
            &serde_json::from_value(json!({"Input":"root"})).unwrap(),
            ArmillaryStore::RunAdmission {
                Caller: Some(&ArmillaryServerPorts::Principals::Caller::LocalOwner),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    Store
        .Journal(Session, &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    Run
}
fn RunSpec(Snapshot: &GatewayRouteSnapshot, Run: &RunView, Id: &str) -> CallSpec {
    let mut Call = Spec(Snapshot, Id);
    Call.Intent.Owner =
        serde_json::from_value(json!({"Kind":"Run","SessionId":"s","RunId":Run.Id})).unwrap();
    Call
}
#[tokio::test]
async fn DurableOrdinalsFreezeAllStrategiesAndReplayIgnoresNewHealth() {
    for Strategy in ["Priority", "RoundRobin", "Weighted"] {
        let (Dir, Store, Snapshot) = Setup(Strategy, false).await;
        let Attempt = Prepare(&Store, &Spec(&Snapshot, "First"), None, None)
            .await
            .unwrap();
        let SecondAttempt = Prepare(&Store, &Spec(&Snapshot, "Second"), None, None)
            .await
            .unwrap();
        assert_eq!(Attempt.Decision.SelectionOrdinal, 0);
        assert_eq!(SecondAttempt.Decision.SelectionOrdinal, 1);
        Store.Close().await;
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Replay = PrepareRoutedCall(
            &Store,
            &Spec(&Snapshot, "First"),
            RoutedAdmission {
                Bound: None,
                EffectiveRequestDigests: Default::default(),
                AttemptId: &Attempt.AttemptId,
                Candidates: &[],
                Estimates: vec![],
                Execution: None,
                NowUnixMs: 9999,
            },
        )
        .await
        .unwrap();
        assert_eq!(Replay, Attempt);
        let mut Altered = Spec(&Snapshot, "First");
        Altered.Intent.RequestDigest = "c".repeat(64);
        assert_eq!(
            Store.AcceptGatewayCall(&Altered).await.unwrap_err().Code,
            "Gateway.CallConflict"
        );
        let ThirdAttempt = Prepare(&Store, &Spec(&Snapshot, "third"), None, None)
            .await
            .unwrap();
        assert_eq!(ThirdAttempt.Decision.SelectionOrdinal, 2);
        let Expected = if Strategy == "Priority" {
            vec!["b", "b", "b"]
        } else if Strategy == "Weighted" {
            vec!["a", "a", "b"]
        } else {
            vec!["a", "b", "a"]
        };
        assert_eq!(
            [Attempt, SecondAttempt, ThirdAttempt]
                .iter()
                .map(|Attempt| Attempt.Decision.Target.Instance.Id.as_str())
                .collect::<Vec<_>>(),
            Expected
        );
    }
}
#[tokio::test]
async fn IndependentConnectionsShareQuotaWithoutMergingSameUrlIdentities() {
    let (Dir, Store, Snapshot) = Setup("RoundRobin", true).await;
    let Other = Store::Open(Dir.path()).await.unwrap();
    let One = Spec(&Snapshot, "one");
    let Two = Spec(&Snapshot, "two");
    let (First, Second) = tokio::join!(
        Prepare(&Store, &One, Some("60"), None),
        Prepare(&Other, &Two, Some("60"), None)
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    assert_eq!(
        First.err().or(Second.err()).unwrap().Code,
        "Gateway.QuotaExceeded"
    );
    assert_eq!(Store.GatewayUsage(&Query()).await.unwrap().Items.len(), 1);
}
#[tokio::test]
async fn PreparedRefundsButDispatchedSurvivesRestartAndPeriodRollover() {
    let (Dir, Store, Snapshot) = Setup("RoundRobin", true).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "unsent"), Some("60"), None)
        .await
        .unwrap();
    assert_eq!(Store.RecoverGatewayAttempts(1100).await.unwrap(), 1);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "sent"), Some("60"), None)
        .await
        .unwrap();
    assert!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
            .await
            .unwrap()
    );
    assert!(
        !Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1051)
            .await
            .unwrap()
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(Store.RecoverGatewayAttempts(2000).await.unwrap(), 1);
    assert_eq!(Store.RecoverGatewayAttempts(2001).await.unwrap(), 0);
    assert!(
        !Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 2002)
            .await
            .unwrap()
    );
    let mut Next = Spec(&Snapshot, "Next");
    Next.Intent.CreatedAtUnixMs = 61000;
    assert_eq!(
        Prepare(&Store, &Next, Some("1"), None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaUncertain"
    );
    let mut Lie = Response(&Attempt, json!({}), Some("0")).Settlement;
    Lie.State = "Cancelled".into();
    Lie.DispatchEvidence = GatewayDispatchEvidence::NotSent;
    Lie.ResultDigest = None;
    Lie.SettledAtUnixMs = 3000;
    assert_eq!(
        Store.SettleGatewayAttempt(&Lie).await.unwrap_err().Code,
        "Gateway.Evidence"
    );
}
#[tokio::test]
async fn JournalAndGatewayCommitOnceAndFailedAdmissionRollsBackRunBudget() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Run = Run(&Store).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Reserve = || {
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        })
    };
    let Attempt = Prepare(
        &Store,
        &RunSpec(&Snapshot, &Run, "First"),
        Some("60"),
        Reserve(),
    )
    .await
    .unwrap();
    assert_eq!(
        Prepare(
            &Store,
            &RunSpec(&Snapshot, &Run, "Second"),
            Some("60"),
            Reserve()
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.QuotaExceeded"
    );
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 60);
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Output = ModelOutput {
        Message: TextMessage("Assistant", "answer"),
        OutputTokens: 10,
    };
    let Result = Response(
        &Attempt,
        json!({"Result":{"Kind":"Message","Message":Output.Message},"OutputTokens":10}),
        Some("10"),
    );
    Store.AcceptGatewayResponse(&Result).await.unwrap();
    assert_eq!(
        Store
            .SettleGatewayAttempt(&Result.Settlement)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ExecutionPending"
    );
    let Sample = SamplingReservation {
        Id: Attempt
            .ExecutionBudget
            .as_ref()
            .unwrap()
            .ReservationId
            .clone(),
        Tokens: 60,
    };
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 10);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        Store
            .SettleGatewayAttempt(&Result.Settlement)
            .await
            .unwrap(),
        Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap()
    );
    assert_eq!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .filter(|Message| Message.Role == "Assistant")
            .count(),
        1
    );
}
#[tokio::test]
async fn ResultsAreDurableBeforeStatisticsAndRecoveryDoesNotSend() {
    let (Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "result"), Some("60"), None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Result = Response(&Attempt, json!({"Answer":"saved"}), Some("10"));
    Store.AcceptGatewayResponse(&Result).await.unwrap();
    Store.AcceptGatewayResponse(&Result).await.unwrap();
    let mut Conflict = Result.clone();
    Conflict.Payload = json!({"Answer":"different"});
    Conflict.Settlement.ResultDigest = Some(ResponseDigest(&Conflict.Payload).unwrap());
    assert_eq!(
        Store
            .AcceptGatewayResponse(&Conflict)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ResultConflict"
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.RecoverGatewayAttempts(1200).await.unwrap();
    assert_eq!(
        Store.GatewayResponse(&Attempt.AttemptId).await.unwrap(),
        Some(Result)
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    assert!(
        !Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1300)
            .await
            .unwrap()
    );
}

async fn Database(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}
#[tokio::test]
async fn StatisticsFailurePreservesTheAcceptedJournalAndCanBeRepaired() {
    let (Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Run = Run(&Store).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Attempt = Prepare(
        &Store,
        &RunSpec(&Snapshot, &Run, "repair"),
        Some("60"),
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Output = ModelOutput {
        Message: TextMessage("Assistant", "Durable"),
        OutputTokens: 10,
    };
    let Result = Response(
        &Attempt,
        json!({"Result":{"Kind":"Message","Message":Output.Message},"OutputTokens":10}),
        Some("10"),
    );
    Store.AcceptGatewayResponse(&Result).await.unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("CREATE TRIGGER failProjection BEFORE INSERT ON GatewayUsageFacts BEGIN SELECT RAISE(ABORT,'fixture statistics failure'); END").execute(&Pool).await.unwrap();
    let Sample = SamplingReservation {
        Id: Attempt.AttemptId.clone(),
        Tokens: 60,
    };
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 10);
    assert_eq!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .filter(|Message| Message.Role == "Assistant")
            .count(),
        1
    );
    let Pending = Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap();
    assert_eq!(
        Pending.ErrorCode.as_deref(),
        Some("Gateway.AccountingPending")
    );
    assert_eq!(
        Store.GatewayResponse(&Attempt.AttemptId).await.unwrap(),
        Some(Result)
    );
    assert!(
        !Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1200)
            .await
            .unwrap()
    );
    sqlx::query("DROP TRIGGER failProjection")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    assert_eq!(Store.RecoverGatewayAttempts(1300).await.unwrap(), 1);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 10);
}
#[tokio::test]
async fn UnsentRunRefundAndSentRunHoldAreRecoveredBeforeClosingAccounts() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Run = Run(&Store).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Attempt = Prepare(
        &Store,
        &RunSpec(&Snapshot, &Run, "unsent"),
        None,
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    let SentAttempt = Prepare(
        &Store,
        &RunSpec(&Snapshot, &Run, "sent"),
        None,
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&SentAttempt.AttemptId, 1050)
        .await
        .unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 120);
    Store.Recover().await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 60);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
    assert_eq!(
        Store
            .GatewayAttempt(&SentAttempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Uncertain
    );
    assert_eq!(Store.RecoverGatewayAttempts(2000).await.unwrap(), 0);
}
#[tokio::test]
async fn PaginationProjectionAndBackupPreserveTruth() {
    let (Dir, Store, Snapshot) = Setup("RoundRobin", false).await;
    for Id in ["one", "two", "three"] {
        let Attempt = Prepare(&Store, &Spec(&Snapshot, Id), None, None)
            .await
            .unwrap();
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
            .await
            .unwrap();
        let Response = Response(&Attempt, json!({"Id":Id}), Some("0.000000000000000001"));
        Store.AcceptGatewayResponse(&Response).await.unwrap();
        Store
            .SettleGatewayAttempt(&Response.Settlement)
            .await
            .unwrap();
    }
    let mut SecondQuery = Query();
    SecondQuery.Limit = 2;
    let First = Store.GatewayUsage(&SecondQuery).await.unwrap();
    assert_eq!(First.Items.len(), 2);
    SecondQuery.AfterSequence = First.NextSequence;
    let Last = Store.GatewayUsage(&SecondQuery).await.unwrap();
    assert_eq!(Last.Items.len(), 1);
    assert!(Last.NextSequence.is_none());
    assert!(First.Items[1].Sequence < Last.Items[0].Sequence);
    let Pool = Database(Dir.path()).await;
    sqlx::query("DELETE FROM GatewayUsageFacts")
        .execute(&Pool)
        .await
        .unwrap();
    let Cursor = Store.RebuildGatewayUsage(0, 2).await.unwrap().unwrap();
    assert!(
        Store
            .RebuildGatewayUsage(Cursor, 2)
            .await
            .unwrap()
            .is_none()
    );
    let Count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM GatewayUsageFacts WHERE Quantity='0.000000000000000001'",
    )
    .fetch_one(&Pool)
    .await
    .unwrap();
    assert_eq!(Count, 3);
    Pool.close().await;
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Copy = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Copy.GatewayUsage(&Query()).await.unwrap(),
        Store.GatewayUsage(&Query()).await.unwrap()
    );
    Copy.Close().await;
}
#[tokio::test]
async fn OldKnownMetricsExpireButUnknownMetricsAndTightenedPolicyDoNotDisappear() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "one"), Some("60"), None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Response = Response(&Attempt, json!({}), Some("60"));
    Store.AcceptGatewayResponse(&Response).await.unwrap();
    Store
        .SettleGatewayAttempt(&Response.Settlement)
        .await
        .unwrap();
    let mut Next = Spec(&Snapshot, "Next");
    Next.Intent.CreatedAtUnixMs = 61000;
    let Attempt = Prepare(&Store, &Next, Some("60"), None).await.unwrap();
    Store.PublishGatewayConfiguration(&Publish("tighten","Quotas",json!({"Id":"shared","Revision":2,"Enabled":true,"Limits":[{"Id":"Output","Metric":"Output","Unit":"Token","Limit":"50","PeriodSeconds":60,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}))).await.unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 61001)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaExceeded"
    );
    let mut Forged = Spec(&Snapshot, "forged");
    if let GatewayFrozenTarget::Model(Target) = &mut Forged.Route.as_mut().unwrap().Targets[0] {
        Target.Model.Instance.Endpoint = "http://127.0.0.1:9999".into();
    }
    assert!(Store.AcceptGatewayCall(&Forged).await.is_err());
}

#[tokio::test]
async fn AgentBudgetLinksDoNotDoubleChargeParentAndUnsentRefundsActivity() {
    use ArmillaryServerPorts::AgentJournal;
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Run = Run(&Store).await;
    let Request:AgentStartRequest=serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Run.Id},"Budget":{"MaxTurns":4,"MaxOutputTokens":100,"MaxTokensPerTurn":60,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Agent = Store.AcceptAgent("s", "Child", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Agent.AgentId, &Agent.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
        .await
        .unwrap();
    for (Id, Sent) in [("unsent-agent", false), ("sent-agent", true)] {
        let Reservation = Journal.ReserveModel(50).await.unwrap();
        let mut Call = Spec(&Snapshot, Id);
        Call.Intent.Owner=serde_json::from_value(json!({"Kind":"Agent","SessionId":"s","AgentId":Agent.AgentId,"ExecutionId":Agent.ExecutionId})).unwrap();
        Call.Intent.ExecutionFence = Journal.GatewayAuthority().Fence;
        let Attempt = Prepare(
            &Store,
            &Call,
            None,
            Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
                AccountId: format!("agent:{}", Agent.ExecutionId),
                ReservationId: Reservation.clone(),
                ReservedOutputTokens: 50,
            })),
        )
        .await
        .unwrap();
        if Sent {
            Store
                .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
                .await
                .unwrap();
            let Output = ModelOutput {
                Message: TextMessage("Assistant", "child result"),
                OutputTokens: 10,
            };
            let Receipt = Response(
                &Attempt,
                json!({"Result":{"Kind":"Message","Message":Output.Message},"OutputTokens":10}),
                Some("10"),
            );
            Store.AcceptGatewayResponse(&Receipt).await.unwrap();
            Journal.CommitModel(&Reservation, &Output).await.unwrap();
            assert_eq!(
                Store
                    .GatewayAttempt(&Attempt.AttemptId)
                    .await
                    .unwrap()
                    .State,
                GatewayAttemptState::Settled
            );
        } else {
            Store.RecoverGatewayAttempts(1100).await.unwrap();
            assert_eq!(Journal.State().await.unwrap().ChargedTokens, 0);
        }
    }
    Journal
        .FinishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        10
    );
}
async fn WorkflowNode(
    Store: &Store,
    Dir: &std::path::Path,
    Session: &str,
    Run: &RunView,
) -> ArmillaryServerPorts::Workflow::NodeContext {
    use ArmillaryServerPorts::{Control, SessionContext, Workflow::NodeContext};
    // Fixture of an already accepted workflow Job. All model activity and receipt
    // operations below use the real workflow journal and its transaction hooks.
    let Pool = Database(Dir).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'workflow-call','{}','None',1)",
    )
    .bind(&Run.Id)
    .execute(&Pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('Job',?,?,'workflow-call','Escapement','Workflow','Running','{}')").bind(Session).bind(&Run.Id).execute(&Pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('Job',8,8192)")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Node:WorkflowNode=serde_json::from_value(json!({"Id":"brain","Kind":"Agent","Config":{},"Input":{"Kind":"Literal","Value":null},"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":1})).unwrap();
    let Step = Store
        .BeginWorkflowStep(Session, "Job", "nested/brain", &Node, &json!(null), false)
        .await
        .unwrap();
    NodeContext {
        Session: SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            SessionId: Session.into(),
            RunId: Run.Id.clone(),
            WorkspaceId: "w".into(),
            Snapshot: Store.SessionSnapshot(Session).await.unwrap(),
            Control: std::sync::Arc::new(Control::default()),
            ModelControls: None,
        },
        WorkflowId: "Job".into(),
        NodeId: "brain".into(),
        StepPath: "nested/brain".into(),
        Attempt: Step.Attempt,
        Deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    }
}

#[tokio::test]
async fn WorkflowLinkChargesItsNestedStepAndParentRun() {
    use ArmillaryServerPorts::AgentJournal;
    let (Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Run = Run(&Store).await;
    let Context = WorkflowNode(&Store, Dir.path(), "s", &Run).await;
    let Journal = Store
        .WorkflowJournal(Context, None, json!({}))
        .await
        .unwrap();
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    let mut Call = Spec(&Snapshot, "Workflow");
    Call.Intent.Owner = serde_json::from_value(
        json!({"Kind":"Workflow","SessionId":"s","JobId":"Job","StepId":"nested/brain"}),
    )
    .unwrap();
    Call.Intent.ExecutionFence = Journal.GatewayAuthority().Fence;
    let Attempt = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            SessionId: "s".into(),
            JobId: "Job".into(),
            StepId: "nested/brain".into(),
            ReservationId: Reservation.clone(),
            ReservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Output = ModelOutput {
        Message: TextMessage("Assistant", "workflow result"),
        OutputTokens: 10,
    };
    let Result = Response(
        &Attempt,
        json!({"Result":{"Kind":"Message","Message":Output.Message},"OutputTokens":10}),
        Some("10"),
    );
    Store.AcceptGatewayResponse(&Result).await.unwrap();
    Journal.CommitModel(&Reservation, &Output).await.unwrap();
    assert_eq!(Journal.State().await.unwrap().ChargedTokens, 10);
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        10
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        Store
            .WorkflowTranscript("s", "Job", "nested/brain")
            .await
            .unwrap()
            .len(),
        1
    );
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    Call.Intent.CallId = "workflow-stale-attempt".into();
    let Stale = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            SessionId: "s".into(),
            JobId: "Job".into(),
            StepId: "nested/brain".into(),
            ReservationId: Reservation,
            ReservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='Job' AND StepPath='nested/brain'",
    )
    .execute(&Pool)
    .await
    .unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Stale.AttemptId, 1200)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ExecutionFence"
    );
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Stale.AttemptId, "Gateway.ExecutionFence", 1300)
            .await
            .unwrap()
    );
}
#[tokio::test]
async fn PageTotalsPreserveExactValuesProvenanceInclusionAndMissingUsage() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "totals"), Some("10"), None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let mut Response = Response(&Attempt, json!({}), None);
    Response.Settlement.Usage.Quantities.push(
        serde_json::from_value(
            json!({"Metric":"Input","Unit":"Token","Quantity":"10","Provenance":"Reported"}),
        )
        .unwrap(),
    );
    Response.Settlement.Usage.Quantities.push(serde_json::from_value(json!({"Metric":"cache","Unit":"Token","Quantity":"4","Provenance":"Reported","IncludedIn":"Input"})).unwrap());
    for (Currency, Amount) in [("USD", "0.000000000000000001"), ("EUR", "2")] {
        Response.Settlement.Costs.push(
            serde_json::from_value(
                json!({"Provenance":"ProviderConfirmed","Currency":Currency,"Amount":Amount,"Prices":[]}),
            )
            .unwrap(),
        );
    }
    Store.AcceptGatewayResponse(&Response).await.unwrap();
    Store
        .SettleGatewayAttempt(&Response.Settlement)
        .await
        .unwrap();
    let Totals = PageTotals(&Store.GatewayUsage(&Query()).await.unwrap()).unwrap();
    assert_eq!(
        Totals
            .iter()
            .find(|Total| Total.Metric == "Output")
            .unwrap()
            .UnknownAttempts,
        1
    );
    assert_eq!(
        Totals
            .iter()
            .find(|Total| Total.Metric == "cache")
            .unwrap()
            .IncludedIn
            .as_deref(),
        Some("Input")
    );
    assert_eq!(
        Totals
            .iter()
            .find(|Total| Total.Currency.as_deref() == Some("USD"))
            .unwrap()
            .KnownQuantity,
        "0.000000000000000001"
    );
    assert_eq!(
        Totals
            .iter()
            .find(|Total| Total.Metric == "Input")
            .unwrap()
            .KnownQuantity,
        "10"
    );
    assert_eq!(
        Prepare(
            &Store,
            &Spec(&Snapshot, "unknown-is-not-zero"),
            Some("1"),
            None
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.QuotaUncertain"
    );
}

#[path = "Ledger/Governance.rs"]
mod Governance;

#[path = "Ledger/Resilience.rs"]
mod Resilience;

#[path = "Ledger/Accounting.rs"]
mod Accounting;
