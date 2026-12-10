use super::*;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn quotaOutputReservationCannotUnderstateTheCompiledNativeLimit() {
    let (_dir, store, context, drivers, native) = fixture().await;
    let target = target("a", "brain");
    persistTarget(&store, &target).await;
    let prepared = PreparedModel::admit(
        drivers,
        &target,
        &policy(),
        &requirements(),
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
        "measure",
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
    store.publishGatewayConfiguration(&publish("quotas",json!({"id":"account","revision":1,"enabled":true,"limits":[{"id":"output","metric":"output","unit":"token","limit":"100","periodSeconds":60,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}))).await.unwrap();
    let mut instancePolicy = target.instancePolicy.clone();
    instancePolicy.revision = 2;
    instancePolicy.quotaGroup = Some(VersionRef {
        id: "account".into(),
        revision: 1,
    });
    store.publishGatewayConfiguration(&serde_json::from_value(json!({"operationId":"bind-account","expectedRevision":1,"configuration":{"kind":"instancePolicies","value":instancePolicy}})).unwrap()).await.unwrap();
    let intent:GatewayCallIntent=serde_json::from_value(json!({"callId":"understated","owner":{"kind":"run","sessionId":"s","runId":context.runId},"consumer":"main","purpose":"generate","requestDigest":prepared.requestDigest(),"createdAtUnixMs":1000})).unwrap();
    store
        .acceptGatewayCall(&CallSpec {
            selectionId: None,
            intent,
            route: None,
            fixedTarget: Some(prepared.target().clone()),
        })
        .await
        .unwrap();
    let decision:GatewayRouteDecision=serde_json::from_value(json!({"callId":"understated","attemptId":"understated-attempt","consumer":"main","target":prepared.target(),"instancePolicy":{"id":"a","revision":2},"selectionOrdinal":0,"candidates":[{"candidateId":"a","state":"selected"}],"decidedAtUnixMs":1000})).unwrap();
    let attempt = store
        .prepareGatewayAttempt(&Admission {
            decision,
            effectiveRequestDigest: Some(prepared.effectiveRequestDigest().into()),
            bound: None,
            estimates: vec![QuotaEstimate {
                group: VersionRef {
                    id: "account".into(),
                    revision: 1,
                },
                limitId: "output".into(),
                quantity: "1".into(),
            }],
            execution: Some(ExecutionReservation::ReserveRun {
                kind: SamplingKind::Main,
                tokens: 3,
            }),
        })
        .await
        .unwrap();
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()),&attempt.attemptId,ModelPhase::Generate).await,Err(error) if error.code=="gateway.quotaEstimate")
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 0);
    assert!(
        store
            .cancelPreparedGatewayAttempt(&attempt.attemptId, "gateway.quotaEstimate", 1100)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn workerGrantsRequireTheJournalFenceAndRecheckBeforeEnteringDriver() {
    let (dir, store, context, drivers, native) = fixture().await;
    let target = target("a", "brain");
    persistTarget(&store, &target).await;
    let prepared = PreparedModel::admit(
        drivers,
        &target,
        &policy(),
        &requirements(),
        ModelInput {
            owner: armillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let request:AgentStartRequest=serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":context.runId},"budget":{"maxTurns":4,"maxOutputTokens":100,"maxTokensPerTurn":60,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let agent = store.acceptAgent("s", "worker", &request).await.unwrap();
    store
        .claimAgentExecution("s", &agent.agentId, &agent.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal("s", &agent.agentId, &agent.executionId, Default::default())
        .await
        .unwrap();
    let authority = journal.gatewayAuthority();
    for (id, valid) in [("worker-measure", true), ("stale-before-driver", false)] {
        let intent = GatewayCallIntent {
            callId: id.into(),
            owner: authority.owner.clone(),
            executionFence: authority.fence.clone(),
            consumer: "main".into(),
            purpose: GatewayPurpose::Measure,
            requestDigest: prepared.requestDigest().into(),
            createdAtUnixMs: 1000,
        };
        let attempt = admitIntent(&store, &prepared, intent, None).await;
        assert!(
            matches!(prepared.grant(Arc::new(store.clone()),&attempt.attemptId,ModelPhase::Measure).await,Err(error) if error.code=="gateway.executionFence")
        );
        let mut wrong = authority.clone();
        wrong.fence.as_mut().unwrap().epoch += 1;
        assert!(
            prepared
                .grantFor(
                    Arc::new(store.clone()),
                    &attempt.attemptId,
                    ModelPhase::Measure,
                    &wrong
                )
                .await
                .is_err()
        );
        let grant = prepared
            .grantFor(
                Arc::new(store.clone()),
                &attempt.attemptId,
                ModelPhase::Measure,
                &authority,
            )
            .await
            .unwrap();
        if valid {
            prepared.measure(grant).await.unwrap();
        } else {
            let pool = sqlx::SqlitePool::connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(dir.path().join("armillarium.sqlite3")),
            )
            .await
            .unwrap();
            sqlx::query("UPDATE agentExecutions SET epoch=epoch+1 WHERE id=?")
                .bind(&agent.executionId)
                .execute(&pool)
                .await
                .unwrap();
            assert_eq!(
                prepared.measure(grant).await.unwrap_err().code,
                "gateway.executionFence"
            );
        }
    }
    assert_eq!(native.bodies.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn queueFullTimeoutCancelAndDroppedFutureRefundUnsentBudget() {
    for mode in ["full", "timeout", "cancel", "drop"] {
        let (_dir, store, context, drivers, native) = fixture().await;
        let target = target("a", "brain");
        persistTarget(&store, &target).await;
        let mut policy = policy();
        policy.maxQueued = if mode == "full" { 0 } else { 1 };
        policy.maxQueueMs = if mode == "timeout" { 30 } else { 2000 };
        let prepared = Arc::new(
            PreparedModel::admit(
                drivers.clone(),
                &target,
                &policy,
                &requirements(),
                ModelInput {
                    owner: armillaryCore::InferenceOwner::Session(&context),
                    messages: &[],
                    tools: &[],
                    remaining: 20,
                },
            )
            .unwrap(),
        );
        let admitted = admitAttempt(
            &store,
            &context,
            &prepared,
            "measure",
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
            "generate",
            GatewayPurpose::Generate,
            Some(3),
        )
        .await;
        let occupied = drivers
            .transport
            .scheduler
            .acquire("gpu", 1, &CancellationToken::new())
            .await
            .unwrap();
        let task = {
            let prepared = prepared.clone();
            let ledger = Arc::new(store.clone());
            let id = attempt.attemptId.clone();
            tokio::spawn(async move { prepared.grant(ledger, &id, ModelPhase::Generate).await })
        };
        if mode == "cancel" || mode == "drop" {
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert!(!task.is_finished());
            if mode == "cancel" {
                context.control.cancel.cancel();
            } else {
                task.abort();
            }
        }
        if mode == "drop" {
            assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        } else {
            let result = task.await.unwrap();
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("queued request was sent"),
            };
            assert_eq!(
                error.code,
                match mode {
                    "full" => "gateway.queueFull",
                    "timeout" => "gateway.queueTimeout",
                    _ => "run.cancelled",
                }
            );
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if store
                    .gatewayAttempt(&attempt.attemptId)
                    .await
                    .unwrap()
                    .state
                    == GatewayAttemptState::Cancelled
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let budget = store
            .journal("s", &context.runId)
            .budgetState()
            .await
            .unwrap();
        assert_eq!(budget.chargedTokens(), 0);
        assert_eq!(budget.turns, 1);
        assert_eq!(native.calls.load(Ordering::SeqCst), 0);
        drop(occupied);
        drivers
            .transport
            .scheduler
            .acquireBounded("gpu", 1, 0, 50, &CancellationToken::new())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn queueCapacityIsSharedAndAbortedWaitersReleaseTheirSlot() {
    let scheduler = Arc::new(armillaryCore::ResourceScheduler::default());
    let occupied = scheduler
        .acquire("gpu", 1, &CancellationToken::new())
        .await
        .unwrap();
    let task = {
        let scheduler = scheduler.clone();
        tokio::spawn(async move {
            scheduler
                .acquireBounded("gpu", 1, 1, 2000, &CancellationToken::new())
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!task.is_finished());
    assert!(
        matches!(scheduler.acquireBounded("gpu",1,1,2000,&CancellationToken::new()).await,Err(error) if error.code=="gateway.queueFull")
    );
    task.abort();
    assert!(task.await.is_err());
    // A new waiter reaches the deadline instead of inheriting a leaked queue slot.
    assert!(
        matches!(scheduler.acquireBounded("gpu",1,1,20,&CancellationToken::new()).await,Err(error) if error.code=="gateway.queueTimeout")
    );
    drop(occupied);
    scheduler
        .acquireBounded("gpu", 1, 0, 50, &CancellationToken::new())
        .await
        .unwrap();
}

#[tokio::test]
async fn deadlineExpiringWhileWaitingRefundsWithoutNativeSend() {
    let (dir, store, context, drivers, native) = fixture().await;
    let target = target("a", "brain");
    persistTarget(&store, &target).await;
    let mut policy = policy();
    policy.maxQueueMs = 2000;
    let prepared = PreparedModel::admit(
        drivers.clone(),
        &target,
        &policy,
        &requirements(),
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
        "measure",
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
        "generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let occupied = drivers
        .transport
        .scheduler
        .acquire("gpu", 1, &CancellationToken::new())
        .await
        .unwrap();
    let request = prepared.grant(
        Arc::new(store.clone()),
        &attempt.attemptId,
        ModelPhase::Generate,
    );
    tokio::pin!(request);
    tokio::select! {biased; _=&mut request=>panic!("GPU slot was not held"), _=tokio::time::sleep(Duration::from_millis(15))=>{}}
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE agentBudgetAccounts SET deadlineAt='2000-01-01T00:00:00Z' WHERE id=?")
        .bind(&attempt.executionBudget.as_ref().unwrap().accountId)
        .execute(&pool)
        .await
        .unwrap();
    drop(occupied);
    assert!(matches!(request.await,Err(error) if error.code=="budget.timeout"));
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
            .journal("s", &context.runId)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        0
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 0);
}
