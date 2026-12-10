#[path = "Ledger/Candidates.rs"]
mod Candidates;
#[path = "Ledger/Operations.rs"]
mod Operations;
#[path = "Ledger/Selection.rs"]
mod Selection;
#[path = "Ledger/SelectorSampling.rs"]
mod SelectorSampling;
use ArmillaryCore::{
    Journal, ModelOutput, SamplingKind, SamplingReservation,
    Gateway::{GatewayConfigurationStore, Ledger::*},
    textMessage,
};
use ArmillaryGateway::*;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn snapshot(strategy: &str) -> GatewayRouteSnapshot {
    let policy = json!({"id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16});
    let mut candidates = Vec::new();
    let mut targets = Vec::new();
    for (id, weight, priority) in [("a", 2, 1), ("b", 1, 0)] {
        let reference = json!({"id":id,"revision":1});
        let binding = json!({"id":id,"revision":1,"instance":reference,"providerModel":"same-model","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{"native_extension":{"opaque":true}},"recipe":{"version":"1","profile":"agent"}});
        let instance = json!({"id":id,"revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:8000","secretRef":id,"resourceGroup":"shared-gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}});
        candidates.push(json!({"id":id,"target":{"kind":"model","reference":reference},"weight":weight,"priority":priority}));
        targets.push(json!({"id":id,"kind":"model","model":{"binding":binding,"instance":instance},"driverDigest":"a".repeat(64),"instancePolicy":{"id":id,"revision":1,"instance":reference,"enabled":true}}));
    }
    serde_json::from_value(json!({"route":{"id":"main","revision":1,"enabled":true,"aliases":["brain"],"strategy":strategy,"policy":{"id":"local","revision":1},"requirements":{"capabilities":["chat"],"profiles":[],"continuationFormats":[]},"candidates":candidates},"policy":policy,"targets":targets})).unwrap()
}

fn admissions() -> Vec<CandidateAdmission> {
    ["a", "b"]
        .into_iter()
        .map(|id| CandidateAdmission {
            id: id.into(),
            rejection: None,
        })
        .collect()
}

fn publish(operation: &str, kind: &str, value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"operationId":operation,"expectedRevision":value["revision"].as_u64().unwrap()-1,"configuration":{"kind":kind,"value":value}})).unwrap()
}
async fn setup(strategy: &str, quota: bool) -> (tempfile::TempDir, Store, GatewayRouteSnapshot) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut snapshot = snapshot(strategy);
    if quota {
        store.publishGatewayConfiguration(&publish("quota","quotas",json!({"id":"shared","revision":1,"enabled":true,"limits":[{"id":"output","metric":"output","unit":"token","limit":"100","periodSeconds":60,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}))).await.unwrap();
    }
    store
        .publishGatewayConfiguration(&publish("policy", "policies", json!(snapshot.policy)))
        .await
        .unwrap();
    for target in &mut snapshot.targets {
        let GatewayFrozenTarget::Model(target) = target else {
            unreachable!()
        };
        store
            .publishConfig("instances", 0, json!(target.model.instance))
            .await
            .unwrap();
        store
            .publishConfig("bindings", 0, json!(target.model.binding))
            .await
            .unwrap();
        if quota {
            target.instancePolicy.quotaGroup = Some(VersionRef {
                id: "shared".into(),
                revision: 1,
            });
        }
        store
            .publishGatewayConfiguration(&publish(
                &format!("instance-{}", target.id),
                "instancePolicies",
                json!(target.instancePolicy),
            ))
            .await
            .unwrap();
    }
    store
        .publishGatewayConfiguration(&publish("route", "routes", json!(snapshot.route)))
        .await
        .unwrap();
    (dir, store, snapshot)
}
fn spec(snapshot: &GatewayRouteSnapshot, id: &str) -> CallSpec {
    CallSpec{selectionId: None,intent:serde_json::from_value(json!({"callId":id,"owner":{"kind":"host","operationId":id},"consumer":"main","purpose":"generate","requestDigest":"b".repeat(64),"createdAtUnixMs":1000})).unwrap(),route:Some(snapshot.clone()),fixedTarget:None}
}
async fn prepare(
    store: &Store,
    spec: &CallSpec,
    estimate: Option<&str>,
    execution: Option<ExecutionReservation>,
) -> ArmillaryCore::Result<GatewayAttempt> {
    let id = format!("attempt:{}", spec.intent.callId);
    prepareRoutedCall(
        store,
        spec,
        RoutedAdmission {
            bound: None,
            effectiveRequestDigests: Default::default(),
            attemptId: &id,
            candidates: &admissions(),
            estimates: estimate
                .map(|quantity| {
                    vec![QuotaEstimate {
                        group: VersionRef {
                            id: "shared".into(),
                            revision: 1,
                        },
                        limitId: "output".into(),
                        quantity: quantity.into(),
                    }]
                })
                .unwrap_or_default(),
            execution,
            nowUnixMs: spec.intent.createdAtUnixMs,
        },
    )
    .await
}
fn response(attempt: &GatewayAttempt, payload: Value, amount: Option<&str>) -> AcceptedResponse {
    AcceptedResponse {
        settlement: GatewaySettlement {
            operationId: format!("settle:{}", attempt.attemptId),
            attemptId: attempt.attemptId.clone(),
            state: "settled".into(),
            dispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            usage: GatewayUsage {
                quantities: vec![GatewayUsageQuantity {
                    metric: "output".into(),
                    unit: "token".into(),
                    quantity: amount.map(str::to_string),
                    provenance: if amount.is_some() {
                        GatewayUsageProvenance::Reported
                    } else {
                        GatewayUsageProvenance::Unavailable
                    },
                    includedIn: None,
                }],
                raw: None,
            },
            costs: vec![],
            resultDigest: Some(responseDigest(&payload).unwrap()),
            errorCode: None,
            settledAtUnixMs: 1100,
        },
        payload,
    }
}
fn query() -> GatewayUsageQuery {
    serde_json::from_value(json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":200}))
        .unwrap()
}
async fn run(store: &Store) -> RunView {
    sessionRun(store, "s", None).await
}
async fn sessionRun(store: &Store, session: &str, principal: Option<&str>) -> RunView {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.budget.maxOutputTokens = 200;
    store
        .createSession(
            session,
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms {
                principalId: principal.map(str::to_owned),
                ..ArmillaryStore::SessionTerms::persistent()
            },
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRunSelected(
            session,
            "root",
            &serde_json::from_value(json!({"input":"root"})).unwrap(),
            ArmillaryStore::RunAdmission {
                caller: Some(&ArmillaryCore::Principals::Caller::LocalOwner),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    store
        .journal(session, &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    run
}
fn runSpec(snapshot: &GatewayRouteSnapshot, run: &RunView, id: &str) -> CallSpec {
    let mut call = spec(snapshot, id);
    call.intent.owner =
        serde_json::from_value(json!({"kind":"run","sessionId":"s","runId":run.id})).unwrap();
    call
}
#[tokio::test]
async fn durableOrdinalsFreezeAllStrategiesAndReplayIgnoresNewHealth() {
    for strategy in ["priority", "roundRobin", "weighted"] {
        let (dir, store, snapshot) = setup(strategy, false).await;
        let attempt = prepare(&store, &spec(&snapshot, "first"), None, None)
            .await
            .unwrap();
        let secondAttempt = prepare(&store, &spec(&snapshot, "second"), None, None)
            .await
            .unwrap();
        assert_eq!(attempt.decision.selectionOrdinal, 0);
        assert_eq!(secondAttempt.decision.selectionOrdinal, 1);
        store.close().await;
        let store = Store::open(dir.path()).await.unwrap();
        let replay = prepareRoutedCall(
            &store,
            &spec(&snapshot, "first"),
            RoutedAdmission {
                bound: None,
                effectiveRequestDigests: Default::default(),
                attemptId: &attempt.attemptId,
                candidates: &[],
                estimates: vec![],
                execution: None,
                nowUnixMs: 9999,
            },
        )
        .await
        .unwrap();
        assert_eq!(replay, attempt);
        let mut altered = spec(&snapshot, "first");
        altered.intent.requestDigest = "c".repeat(64);
        assert_eq!(
            store.acceptGatewayCall(&altered).await.unwrap_err().code,
            "gateway.callConflict"
        );
        let thirdAttempt = prepare(&store, &spec(&snapshot, "third"), None, None)
            .await
            .unwrap();
        assert_eq!(thirdAttempt.decision.selectionOrdinal, 2);
        let expected = if strategy == "priority" {
            vec!["b", "b", "b"]
        } else if strategy == "weighted" {
            vec!["a", "a", "b"]
        } else {
            vec!["a", "b", "a"]
        };
        assert_eq!(
            [attempt, secondAttempt, thirdAttempt]
                .iter()
                .map(|attempt| attempt.decision.target.instance.id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}
#[tokio::test]
async fn independentConnectionsShareQuotaWithoutMergingSameUrlIdentities() {
    let (dir, store, snapshot) = setup("roundRobin", true).await;
    let other = Store::open(dir.path()).await.unwrap();
    let one = spec(&snapshot, "one");
    let two = spec(&snapshot, "two");
    let (first, second) = tokio::join!(
        prepare(&store, &one, Some("60"), None),
        prepare(&other, &two, Some("60"), None)
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    assert_eq!(
        first.err().or(second.err()).unwrap().code,
        "gateway.quotaExceeded"
    );
    assert_eq!(store.gatewayUsage(&query()).await.unwrap().items.len(), 1);
}
#[tokio::test]
async fn preparedRefundsButDispatchedSurvivesRestartAndPeriodRollover() {
    let (dir, store, snapshot) = setup("roundRobin", true).await;
    let attempt = prepare(&store, &spec(&snapshot, "unsent"), Some("60"), None)
        .await
        .unwrap();
    assert_eq!(store.recoverGatewayAttempts(1100).await.unwrap(), 1);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Cancelled
    );
    let attempt = prepare(&store, &spec(&snapshot, "sent"), Some("60"), None)
        .await
        .unwrap();
    assert!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1050)
            .await
            .unwrap()
    );
    assert!(
        !store
            .dispatchGatewayAttempt(&attempt.attemptId, 1051)
            .await
            .unwrap()
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(store.recoverGatewayAttempts(2000).await.unwrap(), 1);
    assert_eq!(store.recoverGatewayAttempts(2001).await.unwrap(), 0);
    assert!(
        !store
            .dispatchGatewayAttempt(&attempt.attemptId, 2002)
            .await
            .unwrap()
    );
    let mut next = spec(&snapshot, "next");
    next.intent.createdAtUnixMs = 61000;
    assert_eq!(
        prepare(&store, &next, Some("1"), None)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaUncertain"
    );
    let mut lie = response(&attempt, json!({}), Some("0")).settlement;
    lie.state = "cancelled".into();
    lie.dispatchEvidence = GatewayDispatchEvidence::NotSent;
    lie.resultDigest = None;
    lie.settledAtUnixMs = 3000;
    assert_eq!(
        store.settleGatewayAttempt(&lie).await.unwrap_err().code,
        "gateway.evidence"
    );
}
#[tokio::test]
async fn journalAndGatewayCommitOnceAndFailedAdmissionRollsBackRunBudget() {
    let (_dir, store, snapshot) = setup("priority", true).await;
    let run = run(&store).await;
    let journal = store.journal("s", &run.id);
    let reserve = || {
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        })
    };
    let attempt = prepare(
        &store,
        &runSpec(&snapshot, &run, "first"),
        Some("60"),
        reserve(),
    )
    .await
    .unwrap();
    assert_eq!(
        prepare(
            &store,
            &runSpec(&snapshot, &run, "second"),
            Some("60"),
            reserve()
        )
        .await
        .unwrap_err()
        .code,
        "gateway.quotaExceeded"
    );
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 60);
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let output = ModelOutput {
        message: textMessage("assistant", "answer"),
        outputTokens: 10,
    };
    let result = response(
        &attempt,
        json!({"result":{"kind":"message","message":output.message},"outputTokens":10}),
        Some("10"),
    );
    store.acceptGatewayResponse(&result).await.unwrap();
    assert_eq!(
        store
            .settleGatewayAttempt(&result.settlement)
            .await
            .unwrap_err()
            .code,
        "gateway.executionPending"
    );
    let sample = SamplingReservation {
        id: attempt
            .executionBudget
            .as_ref()
            .unwrap()
            .reservationId
            .clone(),
        tokens: 60,
    };
    journal.commitSampling(&sample, &output).await.unwrap();
    journal.commitSampling(&sample, &output).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 10);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        store
            .settleGatewayAttempt(&result.settlement)
            .await
            .unwrap(),
        store.gatewayAttempt(&attempt.attemptId).await.unwrap()
    );
    assert_eq!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .filter(|message| message.role == "assistant")
            .count(),
        1
    );
}
#[tokio::test]
async fn resultsAreDurableBeforeStatisticsAndRecoveryDoesNotSend() {
    let (dir, store, snapshot) = setup("priority", true).await;
    let attempt = prepare(&store, &spec(&snapshot, "result"), Some("60"), None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let result = response(&attempt, json!({"answer":"saved"}), Some("10"));
    store.acceptGatewayResponse(&result).await.unwrap();
    store.acceptGatewayResponse(&result).await.unwrap();
    let mut conflict = result.clone();
    conflict.payload = json!({"answer":"different"});
    conflict.settlement.resultDigest = Some(responseDigest(&conflict.payload).unwrap());
    assert_eq!(
        store
            .acceptGatewayResponse(&conflict)
            .await
            .unwrap_err()
            .code,
        "gateway.resultConflict"
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recoverGatewayAttempts(1200).await.unwrap();
    assert_eq!(
        store.gatewayResponse(&attempt.attemptId).await.unwrap(),
        Some(result)
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    assert!(
        !store
            .dispatchGatewayAttempt(&attempt.attemptId, 1300)
            .await
            .unwrap()
    );
}

async fn database(dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}
#[tokio::test]
async fn statisticsFailurePreservesTheAcceptedJournalAndCanBeRepaired() {
    let (dir, store, snapshot) = setup("priority", true).await;
    let run = run(&store).await;
    let journal = store.journal("s", &run.id);
    let attempt = prepare(
        &store,
        &runSpec(&snapshot, &run, "repair"),
        Some("60"),
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        }),
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let output = ModelOutput {
        message: textMessage("assistant", "durable"),
        outputTokens: 10,
    };
    let result = response(
        &attempt,
        json!({"result":{"kind":"message","message":output.message},"outputTokens":10}),
        Some("10"),
    );
    store.acceptGatewayResponse(&result).await.unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("CREATE TRIGGER failProjection BEFORE INSERT ON GatewayUsageFacts BEGIN SELECT RAISE(ABORT,'fixture statistics failure'); END").execute(&pool).await.unwrap();
    let sample = SamplingReservation {
        id: attempt.attemptId.clone(),
        tokens: 60,
    };
    journal.commitSampling(&sample, &output).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 10);
    assert_eq!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .filter(|message| message.role == "assistant")
            .count(),
        1
    );
    let pending = store.gatewayAttempt(&attempt.attemptId).await.unwrap();
    assert_eq!(
        pending.errorCode.as_deref(),
        Some("gateway.accountingPending")
    );
    assert_eq!(
        store.gatewayResponse(&attempt.attemptId).await.unwrap(),
        Some(result)
    );
    assert!(
        !store
            .dispatchGatewayAttempt(&attempt.attemptId, 1200)
            .await
            .unwrap()
    );
    sqlx::query("DROP TRIGGER failProjection")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(store.recoverGatewayAttempts(1300).await.unwrap(), 1);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    journal.commitSampling(&sample, &output).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 10);
}
#[tokio::test]
async fn unsentRunRefundAndSentRunHoldAreRecoveredBeforeClosingAccounts() {
    let (_dir, store, snapshot) = setup("priority", false).await;
    let run = run(&store).await;
    let journal = store.journal("s", &run.id);
    let attempt = prepare(
        &store,
        &runSpec(&snapshot, &run, "unsent"),
        None,
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        }),
    )
    .await
    .unwrap();
    let sentAttempt = prepare(
        &store,
        &runSpec(&snapshot, &run, "sent"),
        None,
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        }),
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&sentAttempt.attemptId, 1050)
        .await
        .unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 120);
    store.recover().await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 60);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Cancelled
    );
    assert_eq!(
        store
            .gatewayAttempt(&sentAttempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Uncertain
    );
    assert_eq!(store.recoverGatewayAttempts(2000).await.unwrap(), 0);
}
#[tokio::test]
async fn paginationProjectionAndBackupPreserveTruth() {
    let (dir, store, snapshot) = setup("roundRobin", false).await;
    for id in ["one", "two", "three"] {
        let attempt = prepare(&store, &spec(&snapshot, id), None, None)
            .await
            .unwrap();
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1050)
            .await
            .unwrap();
        let response = response(&attempt, json!({"id":id}), Some("0.000000000000000001"));
        store.acceptGatewayResponse(&response).await.unwrap();
        store
            .settleGatewayAttempt(&response.settlement)
            .await
            .unwrap();
    }
    let mut secondQuery = query();
    secondQuery.limit = 2;
    let first = store.gatewayUsage(&secondQuery).await.unwrap();
    assert_eq!(first.items.len(), 2);
    secondQuery.afterSequence = first.nextSequence;
    let last = store.gatewayUsage(&secondQuery).await.unwrap();
    assert_eq!(last.items.len(), 1);
    assert!(last.nextSequence.is_none());
    assert!(first.items[1].sequence < last.items[0].sequence);
    let pool = database(dir.path()).await;
    sqlx::query("DELETE FROM GatewayUsageFacts")
        .execute(&pool)
        .await
        .unwrap();
    let cursor = store.rebuildGatewayUsage(0, 2).await.unwrap().unwrap();
    assert!(
        store
            .rebuildGatewayUsage(cursor, 2)
            .await
            .unwrap()
            .is_none()
    );
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM GatewayUsageFacts WHERE Quantity='0.000000000000000001'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 3);
    pool.close().await;
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let copy = Store::open(&restored).await.unwrap();
    assert_eq!(
        copy.gatewayUsage(&query()).await.unwrap(),
        store.gatewayUsage(&query()).await.unwrap()
    );
    copy.close().await;
}
#[tokio::test]
async fn oldKnownMetricsExpireButUnknownMetricsAndTightenedPolicyDoNotDisappear() {
    let (_dir, store, snapshot) = setup("priority", true).await;
    let attempt = prepare(&store, &spec(&snapshot, "one"), Some("60"), None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let response = response(&attempt, json!({}), Some("60"));
    store.acceptGatewayResponse(&response).await.unwrap();
    store
        .settleGatewayAttempt(&response.settlement)
        .await
        .unwrap();
    let mut next = spec(&snapshot, "next");
    next.intent.createdAtUnixMs = 61000;
    let attempt = prepare(&store, &next, Some("60"), None).await.unwrap();
    store.publishGatewayConfiguration(&publish("tighten","quotas",json!({"id":"shared","revision":2,"enabled":true,"limits":[{"id":"output","metric":"output","unit":"token","limit":"50","periodSeconds":60,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}))).await.unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 61001)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaExceeded"
    );
    let mut forged = spec(&snapshot, "forged");
    if let GatewayFrozenTarget::Model(target) = &mut forged.route.as_mut().unwrap().targets[0] {
        target.model.instance.endpoint = "http://127.0.0.1:9999".into();
    }
    assert!(store.acceptGatewayCall(&forged).await.is_err());
}

#[tokio::test]
async fn agentBudgetLinksDoNotDoubleChargeParentAndUnsentRefundsActivity() {
    use ArmillaryCore::AgentJournal;
    let (_dir, store, snapshot) = setup("priority", false).await;
    let run = run(&store).await;
    let request:AgentStartRequest=serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":run.id},"budget":{"maxTurns":4,"maxOutputTokens":100,"maxTokensPerTurn":60,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let agent = store.acceptAgent("s", "child", &request).await.unwrap();
    store
        .claimAgentExecution("s", &agent.agentId, &agent.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal("s", &agent.agentId, &agent.executionId, Default::default())
        .await
        .unwrap();
    for (id, sent) in [("unsent-agent", false), ("sent-agent", true)] {
        let reservation = journal.reserveModel(50).await.unwrap();
        let mut call = spec(&snapshot, id);
        call.intent.owner=serde_json::from_value(json!({"kind":"agent","sessionId":"s","agentId":agent.agentId,"executionId":agent.executionId})).unwrap();
        call.intent.executionFence = journal.gatewayAuthority().fence;
        let attempt = prepare(
            &store,
            &call,
            None,
            Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
                accountId: format!("agent:{}", agent.executionId),
                reservationId: reservation.clone(),
                reservedOutputTokens: 50,
            })),
        )
        .await
        .unwrap();
        if sent {
            store
                .dispatchGatewayAttempt(&attempt.attemptId, 1050)
                .await
                .unwrap();
            let output = ModelOutput {
                message: textMessage("assistant", "child result"),
                outputTokens: 10,
            };
            let receipt = response(
                &attempt,
                json!({"result":{"kind":"message","message":output.message},"outputTokens":10}),
                Some("10"),
            );
            store.acceptGatewayResponse(&receipt).await.unwrap();
            journal.commitModel(&reservation, &output).await.unwrap();
            assert_eq!(
                store
                    .gatewayAttempt(&attempt.attemptId)
                    .await
                    .unwrap()
                    .state,
                GatewayAttemptState::Settled
            );
        } else {
            store.recoverGatewayAttempts(1100).await.unwrap();
            assert_eq!(journal.state().await.unwrap().chargedTokens, 0);
        }
    }
    journal
        .finishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        10
    );
}
async fn workflowNode(
    store: &Store,
    dir: &std::path::Path,
    session: &str,
    run: &RunView,
) -> ArmillaryCore::Workflow::NodeContext {
    use ArmillaryCore::{Control, SessionContext, Workflow::NodeContext};
    // Fixture of an already accepted workflow Job. All model activity and receipt
    // operations below use the real workflow journal and its transaction hooks.
    let pool = database(dir).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'workflow-call','{}','none',1)",
    )
    .bind(&run.id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('job',?,?,'workflow-call','escapement','Workflow','running','{}')").bind(session).bind(&run.id).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('job',8,8192)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let node:WorkflowNode=serde_json::from_value(json!({"id":"brain","kind":"agent","config":{},"input":{"kind":"literal","value":null},"dependsOn":[],"timeoutSeconds":30,"maxAttempts":1})).unwrap();
    let step = store
        .beginWorkflowStep(session, "job", "nested/brain", &node, &json!(null), false)
        .await
        .unwrap();
    NodeContext {
        session: SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            sessionId: session.into(),
            runId: run.id.clone(),
            workspaceId: "w".into(),
            snapshot: store.sessionSnapshot(session).await.unwrap(),
            control: std::sync::Arc::new(Control::default()),
            modelControls: None,
        },
        workflowId: "job".into(),
        nodeId: "brain".into(),
        stepPath: "nested/brain".into(),
        attempt: step.attempt,
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    }
}

#[tokio::test]
async fn workflowLinkChargesItsNestedStepAndParentRun() {
    use ArmillaryCore::AgentJournal;
    let (dir, store, snapshot) = setup("priority", false).await;
    let run = run(&store).await;
    let context = workflowNode(&store, dir.path(), "s", &run).await;
    let journal = store
        .workflowJournal(context, None, json!({}))
        .await
        .unwrap();
    let reservation = journal.reserveModel(50).await.unwrap();
    let mut call = spec(&snapshot, "workflow");
    call.intent.owner = serde_json::from_value(
        json!({"kind":"workflow","sessionId":"s","jobId":"job","stepId":"nested/brain"}),
    )
    .unwrap();
    call.intent.executionFence = journal.gatewayAuthority().fence;
    let attempt = prepare(
        &store,
        &call,
        None,
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            sessionId: "s".into(),
            jobId: "job".into(),
            stepId: "nested/brain".into(),
            reservationId: reservation.clone(),
            reservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let output = ModelOutput {
        message: textMessage("assistant", "workflow result"),
        outputTokens: 10,
    };
    let result = response(
        &attempt,
        json!({"result":{"kind":"message","message":output.message},"outputTokens":10}),
        Some("10"),
    );
    store.acceptGatewayResponse(&result).await.unwrap();
    journal.commitModel(&reservation, &output).await.unwrap();
    assert_eq!(journal.state().await.unwrap().chargedTokens, 10);
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        10
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        store
            .workflowTranscript("s", "job", "nested/brain")
            .await
            .unwrap()
            .len(),
        1
    );
    let reservation = journal.reserveModel(50).await.unwrap();
    call.intent.callId = "workflow-stale-attempt".into();
    let stale = prepare(
        &store,
        &call,
        None,
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            sessionId: "s".into(),
            jobId: "job".into(),
            stepId: "nested/brain".into(),
            reservationId: reservation,
            reservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='job' AND StepPath='nested/brain'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&stale.attemptId, 1200)
            .await
            .unwrap_err()
            .code,
        "gateway.executionFence"
    );
    assert!(
        store
            .cancelPreparedGatewayAttempt(&stale.attemptId, "gateway.executionFence", 1300)
            .await
            .unwrap()
    );
}
#[tokio::test]
async fn pageTotalsPreserveExactValuesProvenanceInclusionAndMissingUsage() {
    let (_dir, store, snapshot) = setup("priority", true).await;
    let attempt = prepare(&store, &spec(&snapshot, "totals"), Some("10"), None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let mut response = response(&attempt, json!({}), None);
    response.settlement.usage.quantities.push(
        serde_json::from_value(
            json!({"metric":"input","unit":"token","quantity":"10","provenance":"reported"}),
        )
        .unwrap(),
    );
    response.settlement.usage.quantities.push(serde_json::from_value(json!({"metric":"cache","unit":"token","quantity":"4","provenance":"reported","includedIn":"input"})).unwrap());
    for (currency, amount) in [("USD", "0.000000000000000001"), ("EUR", "2")] {
        response.settlement.costs.push(
            serde_json::from_value(
                json!({"provenance":"providerConfirmed","currency":currency,"amount":amount,"prices":[]}),
            )
            .unwrap(),
        );
    }
    store.acceptGatewayResponse(&response).await.unwrap();
    store
        .settleGatewayAttempt(&response.settlement)
        .await
        .unwrap();
    let totals = pageTotals(&store.gatewayUsage(&query()).await.unwrap()).unwrap();
    assert_eq!(
        totals
            .iter()
            .find(|total| total.metric == "output")
            .unwrap()
            .unknownAttempts,
        1
    );
    assert_eq!(
        totals
            .iter()
            .find(|total| total.metric == "cache")
            .unwrap()
            .includedIn
            .as_deref(),
        Some("input")
    );
    assert_eq!(
        totals
            .iter()
            .find(|total| total.currency.as_deref() == Some("USD"))
            .unwrap()
            .knownQuantity,
        "0.000000000000000001"
    );
    assert_eq!(
        totals
            .iter()
            .find(|total| total.metric == "input")
            .unwrap()
            .knownQuantity,
        "10"
    );
    assert_eq!(
        prepare(
            &store,
            &spec(&snapshot, "unknown-is-not-zero"),
            Some("1"),
            None
        )
        .await
        .unwrap_err()
        .code,
        "gateway.quotaUncertain"
    );
}

#[path = "Ledger/Governance.rs"]
mod Governance;

#[path = "Ledger/Resilience.rs"]
mod Resilience;

#[path = "Ledger/Accounting.rs"]
mod Accounting;
