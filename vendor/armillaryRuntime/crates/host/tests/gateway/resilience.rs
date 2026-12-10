use super::*;

fn time() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn chatTarget(drivers: &ModelDrivers, id: &str, endpoint: String) -> GatewayFrozenModelTarget {
    let mut target = target(id, "local-brain");
    target.model.instance.endpoint = endpoint;
    vllmTarget(&mut target, drivers);
    target
}

#[tokio::test]
async fn realConnectFailureRefundsThenExplicitFallbackUsesSameNativePipeline() {
    let (_dir, store, context, drivers, _) = fixture().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed = format!("http://{}/v1", listener.local_addr().unwrap());
    drop(listener);
    let (url, calls, server) = http().await;
    let targets = vec![
        chatTarget(&drivers, "closed", closed),
        chatTarget(&drivers, "working", url),
    ];
    for target in &targets {
        persistTarget(&store, target).await;
    }
    let mut policy = policy();
    policy.retry.maxAttempts = 2;
    policy.retry.allowFallback = true;
    policy.retry.backoffMs = Some(0);
    store
        .publishGatewayConfiguration(&publish("policies", json!(policy)))
        .await
        .unwrap();
    let mut nativeRequirements = requirements();
    nativeRequirements.profiles.clear();
    let route: GatewayRoute = serde_json::from_value(json!({"id":"resilience","revision":1,"enabled":true,"aliases":[],"strategy":"priority","policy":{"id":"local","revision":1},"requirements":nativeRequirements,"candidates":targets.iter().enumerate().map(|(index,target)|json!({"id":target.id,"target":{"kind":"model","reference":{"id":target.id,"revision":1}},"priority":index,"weight":1})).collect::<Vec<_>>()})).unwrap();
    store
        .publishGatewayConfiguration(&publish("routes", json!(route)))
        .await
        .unwrap();
    let snapshot = GatewayRouteSnapshot {
        route,
        policy,
        targets: targets
            .into_iter()
            .map(GatewayFrozenTarget::Model)
            .collect(),
    };
    let messages = [textMessage("user", "hello")];
    let pool = admitModelRoute(
        drivers,
        &snapshot,
        ModelInput {
            owner: armillaryCore::InferenceOwner::Session(&context),
            messages: &messages,
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    for (id, prepared) in &pool.prepared {
        let admitted = admitAttempt(
            &store,
            &context,
            prepared,
            &format!("m-{id}"),
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let grant = prepared
            .grant(
                Arc::new(store.clone()),
                &admitted.attemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        prepared.measure(grant).await.unwrap();
    }
    let call = CallSpec {
        selectionId: None,
        intent: GatewayCallIntent {
            executionFence: None,
            callId: "connect-fallback".into(),
            owner: GatewayCallOwner::Run(GatewayRunOwner {
                kind: "run".into(),
                sessionId: context.sessionId.clone(),
                runId: context.runId.clone(),
                agentExecutionId: None,
            }),
            consumer: "main".into(),
            purpose: GatewayPurpose::Generate,
            requestDigest: pool.prepared["closed"].requestDigest().into(),
            createdAtUnixMs: time(),
        },
        route: Some(snapshot),
        fixedTarget: None,
    };
    let request = |id: &'static str| RoutedAdmission {
        attemptId: id,
        candidates: &pool.admissions,
        estimates: vec![],
        execution: Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 20,
        }),
        nowUnixMs: time(),
        effectiveRequestDigests: pool.effectiveRequestDigests(),
    };
    let first = prepareRoutedCall(&store, &call, request("connect-first"))
        .await
        .unwrap();
    let prepared = &pool.prepared["closed"];
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &first.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let error = prepared
        .generate(
            grant,
            &Events {
                store: store.clone(),
                attempt: first.attemptId.clone(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "model.unavailable");
    let saved = store.gatewayAttempt(&first.attemptId).await.unwrap();
    assert_eq!(saved.dispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(calls.chat.load(Ordering::SeqCst), 0);
    let next = prepareRoutedRetry(&store, &call, request("connect-second"), "working")
        .await
        .unwrap();
    let prepared = &pool.prepared["working"];
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &next.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let result = prepared
        .generate(
            grant,
            &Events {
                store: store.clone(),
                attempt: next.attemptId.clone(),
            },
        )
        .await
        .unwrap();
    store
        .journal("s", &context.runId)
        .commitSampling(
            &SamplingReservation {
                id: next.attemptId.clone(),
                tokens: 20,
            },
            &result,
        )
        .await
        .unwrap();
    assert_eq!(calls.chat.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.gatewayAttempt(&next.attemptId).await.unwrap().state,
        GatewayAttemptState::Settled
    );
    assert!(
        prepared
            .grant(
                Arc::new(store.clone()),
                &next.attemptId,
                ModelPhase::Generate
            )
            .await
            .is_err()
    );
    server.abort();
}

#[tokio::test]
async fn http429SettlesAsNotExecutedAndPersistsRetryAfterWithoutAnAutomaticSend() {
    let (_dir, store, context, drivers, _) = fixture().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let router = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "30")],
                    "limited",
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    // 429 proves non-execution only for a provider that documents it as a
    // refusal; DeepSeek does.
    let mut target = chatTarget(&drivers, "limited", url);
    nativeTarget(&mut target, &drivers, "DeepSeek");
    persistTarget(&store, &target).await;
    let mut nativeRequirements = requirements();
    nativeRequirements.profiles.clear();
    let prepared = PreparedModel::admit(
        drivers,
        &target,
        &policy(),
        &nativeRequirements,
        ModelInput {
            owner: armillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "rate-measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    prepared.measure(grant).await.unwrap();
    let attempt = admitAttempt(
        &store,
        &context,
        &prepared,
        "rate-generate",
        GatewayPurpose::Generate,
        Some(20),
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &attempt.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let before = time();
    assert_eq!(
        prepared
            .generate(
                grant,
                &Events {
                    store: store.clone(),
                    attempt: attempt.attemptId.clone()
                }
            )
            .await
            .unwrap_err()
            .code,
        "model.http"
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
        store
            .gatewayHealth(&target.instancePolicy.instance, time())
            .await
            .unwrap()
            .cooldownUntilMs
            .unwrap()
            >= before + 30000
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();
}
