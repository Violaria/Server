use super::*;
use ArmillaryCore::Gateway::Health::*;

async fn Configured(
    Fallback: bool,
    Quota: bool,
) -> (tempfile::TempDir, Store, GatewayRouteSnapshot) {
    let (Dir, Store, mut Snapshot) = Setup("Priority", Quota).await;
    Snapshot.Policy.Revision = 2;
    Snapshot.Policy.Retry.MaxAttempts = 3;
    Snapshot.Policy.Retry.AllowFallback = Fallback;
    Snapshot.Policy.Retry.BackoffMs = Some(50);
    Snapshot.Route.Revision = 2;
    Snapshot.Route.Policy.Revision = 2;
    Store
        .PublishGatewayConfiguration(&Publish("policy2", "Policies", json!(Snapshot.Policy)))
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Publish("route2", "Routes", json!(Snapshot.Route)))
        .await
        .unwrap();
    for Target in &mut Snapshot.Targets {
        let GatewayFrozenTarget::Model(Target) = Target else {
            unreachable!()
        };
        Target.InstancePolicy.Revision = 2;
        Target.InstancePolicy.Circuit = Some(serde_json::from_value(json!({"Enabled":true,"WindowSeconds":60,"CooldownMs":100,"MinimumSamples":4,"ErrorPercent":50})).unwrap());
        Target.InstancePolicy.Probe =
            Some(serde_json::from_value(json!({"Enabled":true,"IntervalSeconds":60})).unwrap());
        Store
            .PublishGatewayConfiguration(&Publish(
                &format!("{}-p2", Target.Id),
                "InstancePolicies",
                json!(Target.InstancePolicy),
            ))
            .await
            .unwrap();
    }
    (Dir, Store, Snapshot)
}
fn Failure(Kind: FailureKind, Timestamp: u64) -> FailureRecord {
    FailureRecord {
        Evidence: DriverFailure {
            Kind,
            RetryAfterMs: None,
        },
        ErrorCode: "Model.Unavailable".into(),
        AtUnixMs: Timestamp,
    }
}
async fn Retry(
    Store: &Store,
    Call: &CallSpec,
    Id: &str,
    Target: &str,
    Timestamp: u64,
    Quota: bool,
) -> ArmillaryCore::Result<GatewayAttempt> {
    PrepareRoutedRetry(
        Store,
        Call,
        RoutedAdmission {
            Bound: None,
            AttemptId: Id,
            Candidates: &Admissions(),
            Estimates: if Quota {
                vec![QuotaEstimate {
                    Group: VersionRef {
                        Id: "shared".into(),
                        Revision: 1,
                    },
                    LimitId: "Output".into(),
                    Quantity: "20".into(),
                }]
            } else {
                vec![]
            },
            Execution: None,
            NowUnixMs: Timestamp,
            EffectiveRequestDigests: Default::default(),
        },
        Target,
    )
    .await
}
async fn Complete(Store: &Store, Attempt: &GatewayAttempt, Timestamp: u64) {
    let mut Response = Response(Attempt, json!({"Answer":"Ok"}), Some("1"));
    Response.Settlement.SettledAtUnixMs = Timestamp;
    Store.AcceptGatewayResponse(&Response).await.unwrap();
    Store
        .SettleGatewayAttempt(&Response.Settlement)
        .await
        .unwrap();
}

#[tokio::test]
async fn ExplicitRetryRefundsUnsentAndPreservesFrozenTargetsAndAttemptLimit() {
    let (_Dir, Store, Snapshot) = Configured(true, true).await;
    let Call = Spec(&Snapshot, "Retry");
    let Attempt = Prepare(&Store, &Call, Some("20"), None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let Fact = Failure(FailureKind::BeforeRequest, 1100);
    let Done = Store
        .FailGatewayAttempt(&Attempt.AttemptId, &Fact)
        .await
        .unwrap();
    assert_eq!(Done.State, GatewayAttemptState::Settled);
    assert_eq!(Done.DispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(
        Store
            .FailGatewayAttempt(&Attempt.AttemptId, &Fact)
            .await
            .unwrap(),
        Done
    );
    assert_eq!(
        Retry(&Store, &Call, "too-soon", "b", 1149, true)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryBackoff"
    );
    let Retried = Retry(&Store, &Call, "Second", "a", 1150, true)
        .await
        .unwrap();
    assert_eq!(Retried.Number, 2);
    assert_eq!(Retried.Decision.Target.Instance.Id, "a");
    assert_eq!(
        Retry(&Store, &Call, "Second", "b", 1150, true)
            .await
            .unwrap(),
        Retried
    ); // replay freezes the actual decision
    Store
        .DispatchGatewayAttempt(&Retried.AttemptId, 1151)
        .await
        .unwrap();
    Store
        .FailGatewayAttempt(
            &Retried.AttemptId,
            &Failure(FailureKind::BeforeRequest, 1200),
        )
        .await
        .unwrap();
    let Third = Retry(&Store, &Call, "third", "a", 1250, true)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Third.AttemptId, 1251)
        .await
        .unwrap();
    Store
        .FailGatewayAttempt(&Third.AttemptId, &Failure(FailureKind::BeforeRequest, 1300))
        .await
        .unwrap();
    assert_eq!(
        Retry(&Store, &Call, "fourth", "b", 1400, true)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryNotAdmitted"
    );
    let Totals = PageTotals(&Store.GatewayUsage(&Query()).await.unwrap()).unwrap();
    assert!(
        Totals
            .iter()
            .all(|Total| Total.KnownQuantity == "0" && Total.UnknownAttempts == 0)
    );
}

#[tokio::test]
async fn RetryRequiresPolicyAndOnlyOneNewAttemptWinsAcrossConnections() {
    let (Dir, Store, Snapshot) = Configured(false, false).await;
    let Call = Spec(&Snapshot, "race-retry");
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    Store
        .FailGatewayAttempt(
            &Attempt.AttemptId,
            &Failure(FailureKind::BeforeRequest, 1100),
        )
        .await
        .unwrap();
    assert_eq!(
        Retry(&Store, &Call, "illegal-fallback", "a", 1200, false)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryNotAdmitted"
    );
    let Other = Store::Open(Dir.path()).await.unwrap();
    let (Left, Right) = tokio::join!(
        Retry(&Store, &Call, "left", "b", 1200, false),
        Retry(&Other, &Call, "right", "b", 1200, false)
    );
    assert_eq!(u8::from(Left.is_ok()) + u8::from(Right.is_ok()), 1);
    assert_eq!(
        Store
            .LatestGatewayAttempt(&Call.Intent.CallId)
            .await
            .unwrap()
            .unwrap()
            .Number,
        2
    );
    let (_Dir, Fixed, Snapshot) = Setup("Priority", false).await;
    let NoRetry = Spec(&Snapshot, "no-retry");
    let First = Prepare(&Fixed, &NoRetry, None, None).await.unwrap();
    Fixed
        .DispatchGatewayAttempt(&First.AttemptId, 1001)
        .await
        .unwrap();
    Fixed
        .FailGatewayAttempt(&First.AttemptId, &Failure(FailureKind::BeforeRequest, 1100))
        .await
        .unwrap();
    assert_eq!(
        Retry(&Fixed, &NoRetry, "not-enabled", "b", 2000, false)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryNotAdmitted"
    );
}

#[tokio::test]
async fn UnknownStreamCancelAndUnprovenReceiptsNeverAuthorizeRetry() {
    for Case in ["Unknown", "stream", "Cancel", "forged"] {
        let (_Dir, Store, Snapshot) = Configured(true, false).await;
        let Call = Spec(&Snapshot, Case);
        let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
            .await
            .unwrap();
        if Case == "stream" {
            Store
                .StreamGatewayAttempt(&Attempt.AttemptId, 1002)
                .await
                .unwrap();
        }
        let mut Fact = Failure(
            if Case == "Unknown" {
                FailureKind::Unknown
            } else {
                FailureKind::BeforeRequest
            },
            1100,
        );
        if Case == "Cancel" {
            Fact.ErrorCode = "Run.Cancelled".into();
        }
        if Case == "forged" {
            let mut Receipt = Response(&Attempt, json!(null), None).Settlement;
            Receipt.DispatchEvidence = GatewayDispatchEvidence::NotSent;
            Receipt.ResultDigest = None;
            assert_eq!(
                Store.SettleGatewayAttempt(&Receipt).await.unwrap_err().Code,
                "Gateway.Evidence"
            );
        } else {
            Store
                .FailGatewayAttempt(&Attempt.AttemptId, &Fact)
                .await
                .unwrap();
        }
        assert_eq!(
            Retry(&Store, &Call, "unsafe", "a", 1200, false)
                .await
                .unwrap_err()
                .Code,
            "Gateway.RetryNotAdmitted"
        );
    }
}

#[tokio::test]
async fn SharedAccountCooldownSurvivesRestartAndBackupWithoutHealthAliasing() {
    let (Dir, Store, Snapshot) = Configured(true, true).await;
    let Call = Spec(&Snapshot, "Cooldown");
    let Attempt = Prepare(&Store, &Call, Some("20"), None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let mut FailureRecord = Failure(FailureKind::Unknown, 1100);
    FailureRecord.Evidence.RetryAfterMs = Some(10000);
    Store
        .FailGatewayAttempt(&Attempt.AttemptId, &FailureRecord)
        .await
        .unwrap();
    for Id in ["a", "b"] {
        let Health = Store
            .GatewayHealth(
                &VersionRef {
                    Id: Id.into(),
                    Revision: 1,
                },
                1200,
            )
            .await
            .unwrap();
        assert_eq!(Health.CooldownUntilMs, Some(11100));
        assert_eq!(Health.Badge, if Id == "b" { "Degraded" } else { "Unknown" });
    }
    let mut Fresh = Spec(&Snapshot, "other-key");
    Fresh.Intent.CreatedAtUnixMs = 1200;
    assert_eq!(
        Prepare(&Store, &Fresh, Some("20"), None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.NoAdmissibleTarget"
    );
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    Store.Close().await;
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Recovered = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Recovered
            .GatewayHealth(
                &VersionRef {
                    Id: "a".into(),
                    Revision: 1
                },
                1200
            )
            .await
            .unwrap()
            .CooldownUntilMs,
        Some(11100)
    );
    assert_eq!(
        Retry(&Recovered, &Call, "unsafe-after-cooldown", "b", 12000, true)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryNotAdmitted"
    );
}

#[tokio::test]
async fn CircuitHasSampleFloorSingleDurableTrialAndSeparateProbeWindow() {
    let (Dir, Store, Snapshot) = Configured(true, false).await;
    for Index in 0..4 {
        let Call = Spec(&Snapshot, &format!("fail-{Index}"));
        let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
            .await
            .unwrap();
        Store
            .FailGatewayAttempt(
                &Attempt.AttemptId,
                &Failure(FailureKind::BeforeRequest, 1100),
            )
            .await
            .unwrap();
        let Health = Store
            .GatewayHealth(&Attempt.Decision.Target.Instance, 1100)
            .await
            .unwrap();
        assert_eq!(Health.State.OpenUntilMs.is_some(), Index == 3);
    }
    let mut Call = Spec(&Snapshot, "during-open");
    Call.Intent.CreatedAtUnixMs = 1110;
    assert_eq!(
        Prepare(&Store, &Call, None, None)
            .await
            .unwrap()
            .Decision
            .Target
            .Instance
            .Id,
        "a"
    );
    let mut Probe = Spec(&Snapshot, "Probe");
    Probe.Intent.Purpose = GatewayPurpose::Probe;
    // Probes use the same dispatch ledger but do not consume/close the traffic trial.
    let Record = Store.AcceptGatewayCall(&Probe).await.unwrap();
    let Decision = SelectTarget(
        &Snapshot,
        &Admissions(),
        DecisionContext {
            CallId: "Probe",
            AttemptId: "probe1",
            Consumer: "main",
            Ordinal: Record.Ordinal,
            NowUnixMs: 1110,
        },
    )
    .unwrap();
    let ProbeAttempt = Store
        .PrepareGatewayAttempt(&Admission {
            Decision,
            EffectiveRequestDigest: None,
            Estimates: vec![],
            Bound: None,
            Execution: None,
        })
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&ProbeAttempt.AttemptId, 1111)
        .await
        .unwrap();
    Complete(&Store, &ProbeAttempt, 1120).await;
    let Health = Store
        .GatewayHealth(&ProbeAttempt.Decision.Target.Instance, 1120)
        .await
        .unwrap();
    assert_eq!(Health.State.Rates(1120, 60), (0, 4));
    assert!(Health.State.OpenUntilMs.is_some());
    assert_eq!(Health.State.LastProbeOk, Some(true));
    let mut First = Spec(&Snapshot, "trial-one");
    First.Intent.CreatedAtUnixMs = 1200;
    let mut Second = Spec(&Snapshot, "trial-two");
    Second.Intent.CreatedAtUnixMs = 1200;
    let One = Prepare(&Store, &First, None, None).await.unwrap();
    let Two = Prepare(&Store, &Second, None, None).await.unwrap();
    let Other = Store::Open(Dir.path()).await.unwrap();
    Store
        .DispatchGatewayAttempt(&One.AttemptId, 1201)
        .await
        .unwrap();
    assert_eq!(
        Other
            .DispatchGatewayAttempt(&Two.AttemptId, 1201)
            .await
            .unwrap_err()
            .Code,
        "Gateway.CircuitOpen"
    );
    Complete(&Store, &One, 1250).await;
    let Health = Other
        .GatewayHealth(&One.Decision.Target.Instance, 1250)
        .await
        .unwrap();
    assert_eq!(Health.State.OpenUntilMs, None);
    assert_eq!(Health.State.Trial, None);
    assert_eq!(Health.Badge, "Ok");
}

#[tokio::test]
async fn ReopenPreservesDispatchedAttemptAndRecoveryReleasesTrialWithoutResending() {
    let (Dir, Store, Snapshot) = Configured(true, false).await;
    let Call = Spec(&Snapshot, "migration");
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    Store.Close().await;
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Reopened
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Dispatched
    );
    Reopened.RecoverGatewayAttempts(2000).await.unwrap();
    assert_eq!(
        Retry(&Reopened, &Call, "recovered-retry", "a", 2100, false)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RetryNotAdmitted"
    );
}

#[tokio::test]
async fn FailureAndCooldownSurviveProjectionFailureAndRepairNeverSends() {
    let (Dir, Store, Snapshot) = Configured(true, true).await;
    let Call = Spec(&Snapshot, "failure-accounting");
    let Attempt = Prepare(&Store, &Call, Some("20"), None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER failHealth BEFORE INSERT ON GatewayHealthOutcomes BEGIN SELECT RAISE(FAIL,'Unavailable'); END;").execute(&Pool).await.unwrap();
    let mut FailureRecord = Failure(FailureKind::BeforeRequest, 1100);
    FailureRecord.Evidence.RetryAfterMs = Some(5000);
    let Pending = Store
        .FailGatewayAttempt(&Attempt.AttemptId, &FailureRecord)
        .await
        .unwrap();
    assert_eq!(Pending.State, GatewayAttemptState::Dispatched);
    assert_eq!(
        Pending.ErrorCode.as_deref(),
        Some("Gateway.AccountingPending")
    );
    assert_eq!(
        Store
            .GatewayHealth(&Attempt.Decision.Target.Instance, 1200)
            .await
            .unwrap()
            .CooldownUntilMs,
        Some(6100)
    );
    let Visible = Store.GatewayUsage(&Query()).await.unwrap();
    let Status = Visible
        .Items
        .iter()
        .find(|Items| Items.Attempt.AttemptId == Attempt.AttemptId)
        .unwrap()
        .Accounting
        .as_ref()
        .unwrap();
    assert!(Status.Pending);
    assert!(Status.Issue.is_some());
    sqlx::query("DROP TRIGGER failHealth")
        .execute(&Pool)
        .await
        .unwrap();
    Store.RecoverGatewayAttempts(6200).await.unwrap();
    let Done = Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap();
    assert_eq!(Done.State, GatewayAttemptState::Settled);
    assert_eq!(Done.DispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(
        Retry(&Store, &Call, "repair-retry", "a", 6200, true)
            .await
            .unwrap()
            .Number,
        2
    );
}

#[tokio::test]
async fn AcceptedResultSurvivesFailedHealthProjectionWithoutDuplicateSuccess() {
    let (Dir, Store, Snapshot) = Configured(true, false).await;
    let Call = Spec(&Snapshot, "health-result");
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER failHealth BEFORE INSERT ON GatewayHealthOutcomes BEGIN SELECT RAISE(FAIL,'Unavailable'); END;").execute(&Pool).await.unwrap();
    let Response = Response(&Attempt, json!({"saved":"original result"}), Some("1"));
    Store.AcceptGatewayResponse(&Response).await.unwrap();
    assert_eq!(
        Store.GatewayResponse(&Attempt.AttemptId).await.unwrap(),
        Some(Response.clone())
    );
    assert_eq!(
        Store
            .FailGatewayAttempt(
                &Attempt.AttemptId,
                &Failure(FailureKind::BeforeRequest, 1200)
            )
            .await
            .unwrap_err()
            .Code,
        "Gateway.ResultConflict"
    );
    sqlx::query("DROP TRIGGER failHealth")
        .execute(&Pool)
        .await
        .unwrap();
    Store.RecoverGatewayAttempts(2000).await.unwrap();
    Store.RecoverGatewayAttempts(2001).await.unwrap();
    assert_eq!(
        Store
            .GatewayHealth(&Attempt.Decision.Target.Instance, 2001)
            .await
            .unwrap()
            .State
            .Rates(2001, 60),
        (1, 0)
    );
    assert_eq!(
        Store.GatewayResponse(&Attempt.AttemptId).await.unwrap(),
        Some(Response)
    );
}

#[tokio::test]
async fn ProbesAreOptInRateBoundedAndRecoveryReleasesOnlyTheOwnedSlot() {
    let (Dir, Store, Snapshot) = Configured(true, false).await;
    let mut Call = Spec(&Snapshot, "probe-crash");
    Call.Intent.Purpose = GatewayPurpose::Probe;
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let mut Again = Spec(&Snapshot, "probe-again");
    Again.Intent.Purpose = GatewayPurpose::Probe;
    Again.Intent.CreatedAtUnixMs = 2000;
    assert_eq!(
        Prepare(&Store, &Again, None, None).await.unwrap_err().Code,
        "Gateway.ProbeInterval"
    );
    Store.Close().await;
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    Reopened.RecoverGatewayAttempts(2001).await.unwrap();
    let Health = Reopened
        .GatewayHealth(&Attempt.Decision.Target.Instance, 2001)
        .await
        .unwrap();
    assert_eq!(Health.State.Probe, None);
    assert_eq!(Health.State.LastProbeAtMs, Some(1001));
    assert_eq!(Health.State.Rates(2001, 60), (0, 0));
    assert_eq!(
        Prepare(&Reopened, &Again, None, None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ProbeInterval"
    );
    let mut Due = Spec(&Snapshot, "probe-due");
    Due.Intent.Purpose = GatewayPurpose::Probe;
    Due.Intent.CreatedAtUnixMs = 61001;
    assert!(Prepare(&Reopened, &Due, None, None).await.is_ok());
    let (_Dir, Disabled, Snapshot) = Setup("Priority", false).await;
    let mut Call = Spec(&Snapshot, "probe-disabled");
    Call.Intent.Purpose = GatewayPurpose::Probe;
    assert_eq!(
        Prepare(&Disabled, &Call, None, None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ProbeDisabled"
    );
}

#[test]
fn LateTrafficCannotCloseAnotherTrialsCircuit() {
    let Conf: GatewayCircuitPolicy = serde_json::from_value(json!({"Enabled":true,"WindowSeconds":60,"CooldownMs":100,"MinimumSamples":4,"ErrorPercent":50})).unwrap();
    let mut Health = HealthState {
        OpenUntilMs: Some(100),
        Trial: Some("trial".into()),
        ..HealthState::default()
    };
    Health.Outcome("old", Some(true), 200, Some(&Conf));
    assert_eq!(Health.Trial.as_deref(), Some("trial"));
    assert_eq!(Health.OpenUntilMs, Some(100));
    Health.Outcome("trial", Some(false), 201, Some(&Conf));
    assert_eq!(Health.Trial, None);
    assert_eq!(Health.OpenUntilMs, Some(301));
}
