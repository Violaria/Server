use super::*;
use ArmillaryCore::Gateway::Health::*;

async fn configured(
    fallback: bool,
    quota: bool,
) -> (tempfile::TempDir, Store, GatewayRouteSnapshot) {
    let (dir, store, mut snapshot) = setup("priority", quota).await;
    snapshot.policy.revision = 2;
    snapshot.policy.retry.maxAttempts = 3;
    snapshot.policy.retry.allowFallback = fallback;
    snapshot.policy.retry.backoffMs = Some(50);
    snapshot.route.revision = 2;
    snapshot.route.policy.revision = 2;
    store
        .publishGatewayConfiguration(&publish("policy2", "policies", json!(snapshot.policy)))
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&publish("route2", "routes", json!(snapshot.route)))
        .await
        .unwrap();
    for target in &mut snapshot.targets {
        let GatewayFrozenTarget::Model(target) = target else {
            unreachable!()
        };
        target.instancePolicy.revision = 2;
        target.instancePolicy.circuit = Some(serde_json::from_value(json!({"enabled":true,"windowSeconds":60,"cooldownMs":100,"minimumSamples":4,"errorPercent":50})).unwrap());
        target.instancePolicy.probe =
            Some(serde_json::from_value(json!({"enabled":true,"intervalSeconds":60})).unwrap());
        store
            .publishGatewayConfiguration(&publish(
                &format!("{}-p2", target.id),
                "instancePolicies",
                json!(target.instancePolicy),
            ))
            .await
            .unwrap();
    }
    (dir, store, snapshot)
}
fn failure(kind: FailureKind, timestamp: u64) -> FailureRecord {
    FailureRecord {
        evidence: DriverFailure {
            kind,
            retryAfterMs: None,
        },
        errorCode: "model.unavailable".into(),
        atUnixMs: timestamp,
    }
}
async fn retry(
    store: &Store,
    call: &CallSpec,
    id: &str,
    target: &str,
    timestamp: u64,
    quota: bool,
) -> ArmillaryCore::Result<GatewayAttempt> {
    prepareRoutedRetry(
        store,
        call,
        RoutedAdmission {
            bound: None,
            attemptId: id,
            candidates: &admissions(),
            estimates: if quota {
                vec![QuotaEstimate {
                    group: VersionRef {
                        id: "shared".into(),
                        revision: 1,
                    },
                    limitId: "output".into(),
                    quantity: "20".into(),
                }]
            } else {
                vec![]
            },
            execution: None,
            nowUnixMs: timestamp,
            effectiveRequestDigests: Default::default(),
        },
        target,
    )
    .await
}
async fn complete(store: &Store, attempt: &GatewayAttempt, timestamp: u64) {
    let mut response = response(attempt, json!({"answer":"ok"}), Some("1"));
    response.settlement.settledAtUnixMs = timestamp;
    store.acceptGatewayResponse(&response).await.unwrap();
    store
        .settleGatewayAttempt(&response.settlement)
        .await
        .unwrap();
}

#[tokio::test]
async fn explicitRetryRefundsUnsentAndPreservesFrozenTargetsAndAttemptLimit() {
    let (_dir, store, snapshot) = configured(true, true).await;
    let call = spec(&snapshot, "retry");
    let attempt = prepare(&store, &call, Some("20"), None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let fact = failure(FailureKind::BeforeRequest, 1100);
    let done = store
        .failGatewayAttempt(&attempt.attemptId, &fact)
        .await
        .unwrap();
    assert_eq!(done.state, GatewayAttemptState::Settled);
    assert_eq!(done.dispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(
        store
            .failGatewayAttempt(&attempt.attemptId, &fact)
            .await
            .unwrap(),
        done
    );
    assert_eq!(
        retry(&store, &call, "too-soon", "b", 1149, true)
            .await
            .unwrap_err()
            .code,
        "gateway.retryBackoff"
    );
    let retried = retry(&store, &call, "second", "a", 1150, true)
        .await
        .unwrap();
    assert_eq!(retried.number, 2);
    assert_eq!(retried.decision.target.instance.id, "a");
    assert_eq!(
        retry(&store, &call, "second", "b", 1150, true)
            .await
            .unwrap(),
        retried
    ); // replay freezes the actual decision
    store
        .dispatchGatewayAttempt(&retried.attemptId, 1151)
        .await
        .unwrap();
    store
        .failGatewayAttempt(
            &retried.attemptId,
            &failure(FailureKind::BeforeRequest, 1200),
        )
        .await
        .unwrap();
    let third = retry(&store, &call, "third", "a", 1250, true)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&third.attemptId, 1251)
        .await
        .unwrap();
    store
        .failGatewayAttempt(&third.attemptId, &failure(FailureKind::BeforeRequest, 1300))
        .await
        .unwrap();
    assert_eq!(
        retry(&store, &call, "fourth", "b", 1400, true)
            .await
            .unwrap_err()
            .code,
        "gateway.retryNotAdmitted"
    );
    let totals = pageTotals(&store.gatewayUsage(&query()).await.unwrap()).unwrap();
    assert!(
        totals
            .iter()
            .all(|total| total.knownQuantity == "0" && total.unknownAttempts == 0)
    );
}

#[tokio::test]
async fn retryRequiresPolicyAndOnlyOneNewAttemptWinsAcrossConnections() {
    let (dir, store, snapshot) = configured(false, false).await;
    let call = spec(&snapshot, "race-retry");
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    store
        .failGatewayAttempt(
            &attempt.attemptId,
            &failure(FailureKind::BeforeRequest, 1100),
        )
        .await
        .unwrap();
    assert_eq!(
        retry(&store, &call, "illegal-fallback", "a", 1200, false)
            .await
            .unwrap_err()
            .code,
        "gateway.retryNotAdmitted"
    );
    let other = Store::open(dir.path()).await.unwrap();
    let (left, right) = tokio::join!(
        retry(&store, &call, "left", "b", 1200, false),
        retry(&other, &call, "right", "b", 1200, false)
    );
    assert_eq!(u8::from(left.is_ok()) + u8::from(right.is_ok()), 1);
    assert_eq!(
        store
            .latestGatewayAttempt(&call.intent.callId)
            .await
            .unwrap()
            .unwrap()
            .number,
        2
    );
    let (_dir, fixed, snapshot) = setup("priority", false).await;
    let noRetry = spec(&snapshot, "no-retry");
    let first = prepare(&fixed, &noRetry, None, None).await.unwrap();
    fixed
        .dispatchGatewayAttempt(&first.attemptId, 1001)
        .await
        .unwrap();
    fixed
        .failGatewayAttempt(&first.attemptId, &failure(FailureKind::BeforeRequest, 1100))
        .await
        .unwrap();
    assert_eq!(
        retry(&fixed, &noRetry, "not-enabled", "b", 2000, false)
            .await
            .unwrap_err()
            .code,
        "gateway.retryNotAdmitted"
    );
}

#[tokio::test]
async fn unknownStreamCancelAndUnprovenReceiptsNeverAuthorizeRetry() {
    for case in ["unknown", "stream", "cancel", "forged"] {
        let (_dir, store, snapshot) = configured(true, false).await;
        let call = spec(&snapshot, case);
        let attempt = prepare(&store, &call, None, None).await.unwrap();
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1001)
            .await
            .unwrap();
        if case == "stream" {
            store
                .streamGatewayAttempt(&attempt.attemptId, 1002)
                .await
                .unwrap();
        }
        let mut fact = failure(
            if case == "unknown" {
                FailureKind::Unknown
            } else {
                FailureKind::BeforeRequest
            },
            1100,
        );
        if case == "cancel" {
            fact.errorCode = "run.cancelled".into();
        }
        if case == "forged" {
            let mut receipt = response(&attempt, json!(null), None).settlement;
            receipt.dispatchEvidence = GatewayDispatchEvidence::NotSent;
            receipt.resultDigest = None;
            assert_eq!(
                store.settleGatewayAttempt(&receipt).await.unwrap_err().code,
                "gateway.evidence"
            );
        } else {
            store
                .failGatewayAttempt(&attempt.attemptId, &fact)
                .await
                .unwrap();
        }
        assert_eq!(
            retry(&store, &call, "unsafe", "a", 1200, false)
                .await
                .unwrap_err()
                .code,
            "gateway.retryNotAdmitted"
        );
    }
}

#[tokio::test]
async fn sharedAccountCooldownSurvivesRestartAndBackupWithoutHealthAliasing() {
    let (dir, store, snapshot) = configured(true, true).await;
    let call = spec(&snapshot, "cooldown");
    let attempt = prepare(&store, &call, Some("20"), None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let mut failureRecord = failure(FailureKind::Unknown, 1100);
    failureRecord.evidence.retryAfterMs = Some(10000);
    store
        .failGatewayAttempt(&attempt.attemptId, &failureRecord)
        .await
        .unwrap();
    for id in ["a", "b"] {
        let health = store
            .gatewayHealth(
                &VersionRef {
                    id: id.into(),
                    revision: 1,
                },
                1200,
            )
            .await
            .unwrap();
        assert_eq!(health.cooldownUntilMs, Some(11100));
        assert_eq!(health.badge, if id == "b" { "degraded" } else { "unknown" });
    }
    let mut fresh = spec(&snapshot, "other-key");
    fresh.intent.createdAtUnixMs = 1200;
    assert_eq!(
        prepare(&store, &fresh, Some("20"), None)
            .await
            .unwrap_err()
            .code,
        "gateway.noAdmissibleTarget"
    );
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    store.close().await;
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let recovered = Store::open(&restored).await.unwrap();
    assert_eq!(
        recovered
            .gatewayHealth(
                &VersionRef {
                    id: "a".into(),
                    revision: 1
                },
                1200
            )
            .await
            .unwrap()
            .cooldownUntilMs,
        Some(11100)
    );
    assert_eq!(
        retry(&recovered, &call, "unsafe-after-cooldown", "b", 12000, true)
            .await
            .unwrap_err()
            .code,
        "gateway.retryNotAdmitted"
    );
}

#[tokio::test]
async fn circuitHasSampleFloorSingleDurableTrialAndSeparateProbeWindow() {
    let (dir, store, snapshot) = configured(true, false).await;
    for index in 0..4 {
        let call = spec(&snapshot, &format!("fail-{index}"));
        let attempt = prepare(&store, &call, None, None).await.unwrap();
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1001)
            .await
            .unwrap();
        store
            .failGatewayAttempt(
                &attempt.attemptId,
                &failure(FailureKind::BeforeRequest, 1100),
            )
            .await
            .unwrap();
        let health = store
            .gatewayHealth(&attempt.decision.target.instance, 1100)
            .await
            .unwrap();
        assert_eq!(health.state.openUntilMs.is_some(), index == 3);
    }
    let mut call = spec(&snapshot, "during-open");
    call.intent.createdAtUnixMs = 1110;
    assert_eq!(
        prepare(&store, &call, None, None)
            .await
            .unwrap()
            .decision
            .target
            .instance
            .id,
        "a"
    );
    let mut probe = spec(&snapshot, "probe");
    probe.intent.purpose = GatewayPurpose::Probe;
    // Probes use the same dispatch ledger but do not consume/close the traffic trial.
    let record = store.acceptGatewayCall(&probe).await.unwrap();
    let decision = selectTarget(
        &snapshot,
        &admissions(),
        DecisionContext {
            callId: "probe",
            attemptId: "probe1",
            consumer: "main",
            ordinal: record.ordinal,
            nowUnixMs: 1110,
        },
    )
    .unwrap();
    let probeAttempt = store
        .prepareGatewayAttempt(&Admission {
            decision,
            effectiveRequestDigest: None,
            estimates: vec![],
            bound: None,
            execution: None,
        })
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&probeAttempt.attemptId, 1111)
        .await
        .unwrap();
    complete(&store, &probeAttempt, 1120).await;
    let health = store
        .gatewayHealth(&probeAttempt.decision.target.instance, 1120)
        .await
        .unwrap();
    assert_eq!(health.state.rates(1120, 60), (0, 4));
    assert!(health.state.openUntilMs.is_some());
    assert_eq!(health.state.lastProbeOk, Some(true));
    let mut first = spec(&snapshot, "trial-one");
    first.intent.createdAtUnixMs = 1200;
    let mut second = spec(&snapshot, "trial-two");
    second.intent.createdAtUnixMs = 1200;
    let one = prepare(&store, &first, None, None).await.unwrap();
    let two = prepare(&store, &second, None, None).await.unwrap();
    let other = Store::open(dir.path()).await.unwrap();
    store
        .dispatchGatewayAttempt(&one.attemptId, 1201)
        .await
        .unwrap();
    assert_eq!(
        other
            .dispatchGatewayAttempt(&two.attemptId, 1201)
            .await
            .unwrap_err()
            .code,
        "gateway.circuitOpen"
    );
    complete(&store, &one, 1250).await;
    let health = other
        .gatewayHealth(&one.decision.target.instance, 1250)
        .await
        .unwrap();
    assert_eq!(health.state.openUntilMs, None);
    assert_eq!(health.state.trial, None);
    assert_eq!(health.badge, "ok");
}

#[tokio::test]
async fn reopenPreservesDispatchedAttemptAndRecoveryReleasesTrialWithoutResending() {
    let (dir, store, snapshot) = configured(true, false).await;
    let call = spec(&snapshot, "migration");
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    store.close().await;
    let reopened = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        reopened
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Dispatched
    );
    reopened.recoverGatewayAttempts(2000).await.unwrap();
    assert_eq!(
        retry(&reopened, &call, "recovered-retry", "a", 2100, false)
            .await
            .unwrap_err()
            .code,
        "gateway.retryNotAdmitted"
    );
}

#[tokio::test]
async fn failureAndCooldownSurviveProjectionFailureAndRepairNeverSends() {
    let (dir, store, snapshot) = configured(true, true).await;
    let call = spec(&snapshot, "failure-accounting");
    let attempt = prepare(&store, &call, Some("20"), None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER failHealth BEFORE INSERT ON GatewayHealthOutcomes BEGIN SELECT RAISE(FAIL,'unavailable'); END;").execute(&pool).await.unwrap();
    let mut failureRecord = failure(FailureKind::BeforeRequest, 1100);
    failureRecord.evidence.retryAfterMs = Some(5000);
    let pending = store
        .failGatewayAttempt(&attempt.attemptId, &failureRecord)
        .await
        .unwrap();
    assert_eq!(pending.state, GatewayAttemptState::Dispatched);
    assert_eq!(
        pending.errorCode.as_deref(),
        Some("gateway.accountingPending")
    );
    assert_eq!(
        store
            .gatewayHealth(&attempt.decision.target.instance, 1200)
            .await
            .unwrap()
            .cooldownUntilMs,
        Some(6100)
    );
    let visible = store.gatewayUsage(&query()).await.unwrap();
    let status = visible
        .items
        .iter()
        .find(|items| items.attempt.attemptId == attempt.attemptId)
        .unwrap()
        .accounting
        .as_ref()
        .unwrap();
    assert!(status.pending);
    assert!(status.issue.is_some());
    sqlx::query("DROP TRIGGER failHealth")
        .execute(&pool)
        .await
        .unwrap();
    store.recoverGatewayAttempts(6200).await.unwrap();
    let done = store.gatewayAttempt(&attempt.attemptId).await.unwrap();
    assert_eq!(done.state, GatewayAttemptState::Settled);
    assert_eq!(done.dispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(
        retry(&store, &call, "repair-retry", "a", 6200, true)
            .await
            .unwrap()
            .number,
        2
    );
}

#[tokio::test]
async fn acceptedResultSurvivesFailedHealthProjectionWithoutDuplicateSuccess() {
    let (dir, store, snapshot) = configured(true, false).await;
    let call = spec(&snapshot, "health-result");
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER failHealth BEFORE INSERT ON GatewayHealthOutcomes BEGIN SELECT RAISE(FAIL,'unavailable'); END;").execute(&pool).await.unwrap();
    let response = response(&attempt, json!({"saved":"original result"}), Some("1"));
    store.acceptGatewayResponse(&response).await.unwrap();
    assert_eq!(
        store.gatewayResponse(&attempt.attemptId).await.unwrap(),
        Some(response.clone())
    );
    assert_eq!(
        store
            .failGatewayAttempt(
                &attempt.attemptId,
                &failure(FailureKind::BeforeRequest, 1200)
            )
            .await
            .unwrap_err()
            .code,
        "gateway.resultConflict"
    );
    sqlx::query("DROP TRIGGER failHealth")
        .execute(&pool)
        .await
        .unwrap();
    store.recoverGatewayAttempts(2000).await.unwrap();
    store.recoverGatewayAttempts(2001).await.unwrap();
    assert_eq!(
        store
            .gatewayHealth(&attempt.decision.target.instance, 2001)
            .await
            .unwrap()
            .state
            .rates(2001, 60),
        (1, 0)
    );
    assert_eq!(
        store.gatewayResponse(&attempt.attemptId).await.unwrap(),
        Some(response)
    );
}

#[tokio::test]
async fn probesAreOptInRateBoundedAndRecoveryReleasesOnlyTheOwnedSlot() {
    let (dir, store, snapshot) = configured(true, false).await;
    let mut call = spec(&snapshot, "probe-crash");
    call.intent.purpose = GatewayPurpose::Probe;
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let mut again = spec(&snapshot, "probe-again");
    again.intent.purpose = GatewayPurpose::Probe;
    again.intent.createdAtUnixMs = 2000;
    assert_eq!(
        prepare(&store, &again, None, None).await.unwrap_err().code,
        "gateway.probeInterval"
    );
    store.close().await;
    let reopened = Store::open(dir.path()).await.unwrap();
    reopened.recoverGatewayAttempts(2001).await.unwrap();
    let health = reopened
        .gatewayHealth(&attempt.decision.target.instance, 2001)
        .await
        .unwrap();
    assert_eq!(health.state.probe, None);
    assert_eq!(health.state.lastProbeAtMs, Some(1001));
    assert_eq!(health.state.rates(2001, 60), (0, 0));
    assert_eq!(
        prepare(&reopened, &again, None, None)
            .await
            .unwrap_err()
            .code,
        "gateway.probeInterval"
    );
    let mut due = spec(&snapshot, "probe-due");
    due.intent.purpose = GatewayPurpose::Probe;
    due.intent.createdAtUnixMs = 61001;
    assert!(prepare(&reopened, &due, None, None).await.is_ok());
    let (_dir, disabled, snapshot) = setup("priority", false).await;
    let mut call = spec(&snapshot, "probe-disabled");
    call.intent.purpose = GatewayPurpose::Probe;
    assert_eq!(
        prepare(&disabled, &call, None, None)
            .await
            .unwrap_err()
            .code,
        "gateway.probeDisabled"
    );
}

#[test]
fn lateTrafficCannotCloseAnotherTrialsCircuit() {
    let conf: GatewayCircuitPolicy = serde_json::from_value(json!({"enabled":true,"windowSeconds":60,"cooldownMs":100,"minimumSamples":4,"errorPercent":50})).unwrap();
    let mut health = HealthState {
        openUntilMs: Some(100),
        trial: Some("trial".into()),
        ..HealthState::default()
    };
    health.outcome("old", Some(true), 200, Some(&conf));
    assert_eq!(health.trial.as_deref(), Some("trial"));
    assert_eq!(health.openUntilMs, Some(100));
    health.outcome("trial", Some(false), 201, Some(&conf));
    assert_eq!(health.trial, None);
    assert_eq!(health.openUntilMs, Some(301));
}
