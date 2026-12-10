use armillaryCore::gateway::GatewayConfigurationStore;
use armillaryGateway::*;
use armillaryProtocol::*;
use armillaryStore::Store;
use serde_json::{Value, json};

fn snapshot(strategy: &str) -> GatewayRouteSnapshot {
    let policy = json!({"id":"local","revision":1,"maximumLocality":"local","retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16});
    let mut candidates = Vec::new();
    let mut targets = Vec::new();
    for (id, weight, priority) in [("a", 2, 1), ("b", 1, 0)] {
        let reference = json!({"id":id,"revision":1});
        let binding = json!({"id":id,"revision":1,"instance":reference,"providerModel":"same-model","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{"native_extension":{"opaque":true}},"recipe":{"version":"1","profile":"agent"}});
        let instance = json!({"id":id,"revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:8000","secretRef":id,"resourceGroup":"shared-gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}});
        candidates.push(json!({"id":id,"target":{"kind":"model","reference":reference},"weight":weight,"priority":priority}));
        targets.push(json!({"id":id,"kind":"model","model":{"binding":binding,"instance":instance},"driverDigest":"a".repeat(64),"instancePolicy":{"id":id,"revision":1,"instance":reference,"enabled":true,"locality":"local"}}));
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
fn select(
    snapshot: &GatewayRouteSnapshot,
    ordinal: u64,
    admissions: &[CandidateAdmission],
) -> armillaryCore::Result<GatewayRouteDecision> {
    selectTarget(
        snapshot,
        admissions,
        DecisionContext {
            callId: "call",
            attemptId: "attempt",
            consumer: "main",
            ordinal,
            nowUnixMs: 1000,
        },
    )
}

#[test]
fn priorityRoundRobinAndWeightingAreDeterministicNotRetries() {
    let admissions = admissions();
    assert_eq!(
        select(&snapshot("priority"), 0, &admissions)
            .unwrap()
            .target
            .instance
            .id,
        "b"
    );
    let round = snapshot("roundRobin");
    assert_eq!(
        (0..4)
            .map(|index| select(&round, index, &admissions)
                .unwrap()
                .target
                .instance
                .id)
            .collect::<Vec<_>>(),
        ["a", "b", "a", "b"]
    );
    let weighted = snapshot("weighted");
    assert_eq!(
        (0..6)
            .map(|index| select(&weighted, index, &admissions)
                .unwrap()
                .target
                .instance
                .id)
            .collect::<Vec<_>>(),
        ["a", "a", "b", "a", "a", "b"]
    );
    assert_eq!(
        select(&weighted, 9007199254740991, &admissions).unwrap(),
        select(&weighted, 9007199254740991, &admissions).unwrap()
    );
    assert_eq!(weighted.policy.retry.maxAttempts, 1);
}

#[test]
fn candidateRefusalsDoNotCreateAnUnlistedFallback() {
    let mut snapshot = snapshot("priority");
    let mut admissions = admissions();
    admissions[1].rejection = Some(GatewayRejection::Continuation);
    let decision = select(&snapshot, 0, &admissions).unwrap();
    assert_eq!(decision.target.instance.id, "a");
    assert_eq!(
        decision.candidates[1].reason,
        Some(GatewayRejection::Continuation)
    );
    if let GatewayFrozenTarget::Model(target) = &mut snapshot.targets[0] {
        target.instancePolicy.locality = GatewayLocality::External;
    }
    let error = select(&snapshot, 0, &admissions).unwrap_err();
    assert_eq!(error.code, "gateway.noAdmissibleTarget");
    assert_eq!(error.params["candidates"][0]["reason"], "locality");
}

#[test]
fn noCandidateMaySkipAdmissionAndDisabledInstancesFail() {
    let snapshot = snapshot("priority");
    let admissions = admissions();
    assert!(select(&snapshot, 0, &admissions[..1]).is_err());
    let mut snapshot = snapshot;
    for target in &mut snapshot.targets {
        if let GatewayFrozenTarget::Model(target) = target {
            target.instancePolicy.enabled = false;
        }
    }
    assert_eq!(
        select(&snapshot, 0, &admissions).unwrap_err().code,
        "gateway.noAdmissibleTarget"
    );
}

#[test]
fn frozenTargetClosureAndNativeJsonArePreserved() {
    let snapshot = snapshot("weighted");
    let serialized = json!(snapshot);
    validateSnapshot(&snapshot).unwrap();
    let decision = select(&snapshot, 0, &admissions()).unwrap();
    assert_eq!(json!(snapshot), serialized);
    assert_eq!(decision.target.instance.id, "a");
    let mut mismatched = snapshot.clone();
    if let GatewayFrozenTarget::Model(target) = &mut mismatched.targets[0] {
        target.model.binding.instance.id = "b".into();
    }
    assert!(validateSnapshot(&mismatched).is_err());
    let mut missing = snapshot.clone();
    missing.targets.pop();
    assert!(validateSnapshot(&missing).is_err());
    let mut policy = snapshot;
    policy.policy.revision = 2;
    assert!(validateSnapshot(&policy).is_err());
}

async fn publish(store: &Store, operation: &str, kind: &str, value: Value) {
    let request=serde_json::from_value(json!({"operationId":operation,"expectedRevision":value["revision"].as_u64().unwrap()-1,"configuration":{"kind":kind,"value":value}})).unwrap();
    store.publishGatewayConfiguration(&request).await.unwrap();
}
async fn seed(store: &Store) -> GatewayRouteSnapshot {
    let snapshot = snapshot("priority");
    for target in &snapshot.targets {
        if let GatewayFrozenTarget::Model(target) = target {
            store
                .publishConfig("instances", 0, json!(target.model.instance))
                .await
                .unwrap();
            store
                .publishConfig("bindings", 0, json!(target.model.binding))
                .await
                .unwrap();
        }
    }
    publish(store, "policy", "policies", json!(snapshot.policy)).await;
    publish(store, "route", "routes", json!(snapshot.route)).await;
    snapshot
}

#[tokio::test]
async fn astraExplicitConsumerDefaultPrecedencePreservesVersionedTargets() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    let reference = VersionRef {
        id: "main".into(),
        revision: 1,
    };
    assert_eq!(
        resolveRoute(&store, None, "unknown", None)
            .await
            .unwrap_err()
            .code,
        "gateway.routeUnknown"
    );
    assert_eq!(
        resolveRoute(&store, None, "unknown", Some(&reference))
            .await
            .unwrap()
            .source,
        ResolutionSource::Default
    );
    publish(
        &store,
        "consumer",
        "consumers",
        json!({"id":"researcher","revision":1,"consumer":"researcher","enabled":true,"route":reference}),
    )
    .await;
    let chosen = resolveRoute(&store, None, "researcher", Some(&reference))
        .await
        .unwrap();
    assert_eq!(chosen.source, ResolutionSource::Consumer);
    let explicit = resolveRoute(
        &store,
        Some(RouteSelector::Name("brain")),
        "researcher",
        Some(&reference),
    )
    .await
    .unwrap();
    assert_eq!(explicit.source, ResolutionSource::Explicit);
    assert_eq!(
        resolveRoute(
            &store,
            Some(RouteSelector::Name("missing")),
            "researcher",
            Some(&reference)
        )
        .await
        .unwrap_err()
        .code,
        "gateway.routeUnknown"
    );
    let mut changed = json!(snapshot.route);
    changed["revision"] = json!(2);
    changed["strategy"] = json!("weighted");
    publish(&store, "change", "routes", changed).await;
    assert_eq!(
        resolveRoute(&store, None, "researcher", None)
            .await
            .unwrap()
            .route
            .revision,
        1
    );
    assert_eq!(
        resolveRoute(
            &store,
            Some(RouteSelector::Name("brain")),
            "researcher",
            None
        )
        .await
        .unwrap()
        .route
        .revision,
        2
    );
}

#[tokio::test]
async fn disabledExplicitRouteAndConsumerNeverFallBack() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    let mut fallback = snapshot.route.clone();
    fallback.id = "fallback".into();
    fallback.aliases.clear();
    publish(&store, "fallback", "routes", json!(fallback)).await;
    let default = VersionRef {
        id: "fallback".into(),
        revision: 1,
    };
    let mut disabled = snapshot.route;
    disabled.revision = 2;
    disabled.enabled = false;
    publish(&store, "disable", "routes", json!(disabled)).await;
    assert_eq!(
        resolveRoute(
            &store,
            Some(RouteSelector::Name("brain")),
            "unknown",
            Some(&default)
        )
        .await
        .unwrap_err()
        .code,
        "gateway.routeDisabled"
    );
    assert_eq!(
        resolveRoute(
            &store,
            Some(RouteSelector::Revision(&VersionRef {
                id: "main".into(),
                revision: 1
            })),
            "unknown",
            Some(&default)
        )
        .await
        .unwrap_err()
        .code,
        "gateway.routeDisabled"
    );
    publish(
        &store,
        "disabled-consumer",
        "consumers",
        json!({"id":"consumer","revision":1,"consumer":"main","enabled":false,"route":default}),
    )
    .await;
    assert_eq!(
        resolveRoute(&store, None, "main", Some(&default))
            .await
            .unwrap_err()
            .code,
        "gateway.consumerDisabled"
    );
}
