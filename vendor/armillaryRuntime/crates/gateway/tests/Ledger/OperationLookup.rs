use super::*;
use ArmillaryCore::{
    Control, EventSink, ResourcePermit, ResourceScheduler, SessionContext, ToolSpec,
    Gateway::{
        Dispatch::{DriverInfo, ModelDispatch, ModelRequestCheck},
        Operations::*,
    },
};
use ArmillaryGateway::RouteAdmission::{ModelInput, PreparedModel};
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Backend {
    scheduler: Arc<ResourceScheduler>,
    calls: AtomicUsize,
    mode: &'static str,
    store: Store,
}
#[async_trait]
impl ModelDispatch for Backend {
    fn scheduler(&self) -> Arc<ResourceScheduler> {
        self.scheduler.clone()
    }
    fn driverInfo(&self, _: &str) -> ArmillaryCore::Result<DriverInfo> {
        Ok(DriverInfo { digest: "a".repeat(64), nativeFormats: vec!["responsesItems".into()],
            manifest: serde_json::from_value(json!({"id":"OpenAI","version":"1.0.0","protocol":"responses","capabilities":["chat"],"remoteCancellation":true})).unwrap() })
    }
    fn checkRequest(
        &self,
        _: &ArmillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> ArmillaryCore::Result<ModelRequestCheck> {
        Ok(ModelRequestCheck {
            digest: "c".repeat(64),
            outputTokens: 20,
            sequenceOutputTokens: None,
        })
    }
    async fn measureGranted(
        &self,
        _: &ResourcePermit,
        _: &ArmillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> ArmillaryCore::Result<ContextMeasurement> {
        panic!("retrieval must not remeasure")
    }
    async fn generateGranted(
        &self,
        _: &ResourcePermit,
        _: &ArmillaryCore::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ModelOutput> {
        panic!("retrieval must not recreate inference")
    }
    async fn retrieveOperationGranted(
        &self,
        permit: &ResourcePermit,
        request: RemoteOperationRequest<'_>,
        events: &dyn EventSink,
    ) -> ArmillaryCore::Result<RemoteOperationResult> {
        self.scheduler
            .validatePermit(permit, "shared-gpu", 1)
            .await?;
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.operation.remoteId, "resp_original");
        match self.mode {
            "pending" => {
                let mut operation = request.operation.clone();
                operation.state = "running".into();
                return Ok(RemoteOperationResult::Pending {
                    operation,
                    response: "{}".into(),
                });
            }
            "lost" => {
                return Err(ArmillaryCore::Fault::new(
                    "model.unavailable",
                    "fixture lost reply",
                ));
            }
            "cancel" => self.store.requestRunCancel(&request.context.runId).await?,
            "source" => {
                self.store
                    .journal("s", &request.context.runId)
                    .appendMessage(&textMessage("user", "changed during query"))
                    .await?
            }
            "wait" => {
                request.context.control.cancel.cancelled().await;
                return Err(ArmillaryCore::Fault::cancelled());
            }
            _ => {}
        }
        let usage = serde_json::from_value(json!({"quantities":[{"metric":"output","unit":"token","quantity":"7","provenance":"reported"}]})).unwrap();
        events.usage(&usage).await?;
        events.emit("model.text", json!({"text":"done"})).await?;
        Ok(RemoteOperationResult::Completed(Box::new(RemoteCompletion {
            output: ModelOutput { message: textMessage("assistant", "done"), outputTokens: 7 },
            receipt: RemoteTermination { origin: request.operation.origin.clone(), remoteId: request.operation.remoteId.clone(), state: "completed".into(), response: json!({"id":"resp_original","object":"response","status":"completed","usage":{"outputTokens":7}}).to_string(), usage },
        })))
    }
}
#[derive(Default)]
struct Sink(AtomicUsize);
#[async_trait]
impl EventSink for Sink {
    async fn emit(&self, _: &str, _: Value) -> ArmillaryCore::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    backend: Arc<Backend>,
    prepared: PreparedModel,
    authority: DispatchAuthority,
    context: SessionContext,
}
async fn preparedFixture(mode: &'static str) -> Fixture {
    let (dir, store, initial, operation) = fixture().await;
    let mut call = store.gatewayCall(&initial.callId).await.unwrap().spec;
    call.intent.callId = "retrieve-existing".into();
    let context = SessionContext {
        worktreeId: None,
        sessionId: "s".into(),
        runId: operation.origin.runId.clone(),
        workspaceId: "w".into(),
        snapshot: store.sessionSnapshot("s").await.unwrap(),
        modelTools: Default::default(),
        gatewaySelection: None,
        control: Arc::new(Control::default()),
        modelControls: None,
    };
    let messages = vec![textMessage("user", "frozen input")];
    let backend = Arc::new(Backend {
        scheduler: Arc::default(),
        calls: AtomicUsize::new(0),
        mode,
        store: store.clone(),
    });
    let route = call.route.as_ref().unwrap();
    let GatewayFrozenTarget::Model(target) = route
        .targets
        .iter()
        .find(|target| ArmillaryGateway::targetIdentity(target) == initial.decision.target)
        .unwrap()
    else {
        panic!()
    };
    let prepared = PreparedModel::admit(
        backend.clone(),
        target,
        &route.policy,
        &route.route.requirements,
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &messages,
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    call.intent.requestDigest = prepared.requestDigest().into();
    prepareRoutedCall(
        &store,
        &call,
        RoutedAdmission {
            bound: None,
            effectiveRequestDigests: route
                .targets
                .iter()
                .map(|target| {
                    (
                        ArmillaryGateway::targetId(target).to_owned(),
                        "c".repeat(64),
                    )
                })
                .collect(),
            attemptId: "lookup",
            candidates: &admissions(),
            estimates: vec![],
            execution: Some(ExecutionReservation::ReserveRun {
                kind: SamplingKind::Main,
                tokens: 20,
            }),
            nowUnixMs: 1000,
        },
    )
    .await
    .unwrap();
    store
        .bindGatewayOperationRequest(
            "lookup",
            &RemoteModelRequest::capture(ArmillaryCore::Inference::ModelRequest {
                context: &context,
                messages: &messages,
                tools: &[],
                remainingTokens: 20,
            }),
        )
        .await
        .unwrap();
    store.dispatchGatewayAttempt("lookup", 1050).await.unwrap();
    store
        .checkpointGatewayOperation("lookup", &operation, 1051)
        .await
        .unwrap();
    Fixture {
        _dir: dir,
        store,
        backend,
        prepared,
        authority: DispatchAuthority {
            owner: call.intent.owner,
            fence: None,
        },
        context,
    }
}
#[tokio::test]
async fn pendingAndLostRetrievalKeepOriginalSamplingAndNeverResend() {
    for mode in ["pending", "lost"] {
        let fixture = preparedFixture(mode).await;
        let before = fixture
            .store
            .journal("s", &fixture.context.runId)
            .budgetState()
            .await
            .unwrap();
        for _ in 0..2 {
            let result = fixture
                .prepared
                .retrieveOperation(
                    Arc::new(fixture.store.clone()),
                    "lookup",
                    &fixture.authority,
                    &Sink::default(),
                )
                .await;
            if mode == "pending" {
                assert!(result.unwrap().is_none());
            } else {
                assert_eq!(result.unwrap_err().code, "model.unavailable");
            }
        }
        let after = fixture
            .store
            .journal("s", &fixture.context.runId)
            .budgetState()
            .await
            .unwrap();
        assert_eq!(
            (before.turns, before.reservedTokens, before.deadlineAt),
            (after.turns, after.reservedTokens, after.deadlineAt)
        );
        assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 2);
        assert!(
            fixture
                .store
                .gatewayResponse("lookup")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fixture
                .store
                .gatewayAttempt("lookup")
                .await
                .unwrap()
                .dispatchedAtUnixMs,
            Some(1050)
        );
    }
}
#[tokio::test]
async fn recoveredCompletionRecordsUsageWithoutReopeningUncertainSendState() {
    let fixture = preparedFixture("complete").await;
    fixture.store.recoverGatewayAttempts(1100).await.unwrap();
    let sink = Sink::default();
    let result = fixture
        .prepared
        .retrieveOperation(
            Arc::new(fixture.store.clone()),
            "lookup",
            &fixture.authority,
            &sink,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.outputTokens, 7);
    assert_eq!(sink.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.store.gatewayAttempt("lookup").await.unwrap().state,
        GatewayAttemptState::Uncertain
    );
    assert!(
        fixture
            .store
            .gatewayResponse("lookup")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        fixture
            .prepared
            .retrieveOperation(
                Arc::new(fixture.store.clone()),
                "lookup",
                &fixture.authority,
                &sink
            )
            .await
            .unwrap_err()
            .code,
        "model.operationContext"
    );
    assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 1);
    fixture.store.recoverGatewayAttempts(1200).await.unwrap();
}
#[tokio::test]
async fn cancelledCompletionIsCostOnlyAndChangedSourceNeverPublishes() {
    for mode in ["cancel", "source"] {
        let fixture = preparedFixture(mode).await;
        let sink = Sink::default();
        assert!(
            fixture
                .prepared
                .retrieveOperation(
                    Arc::new(fixture.store.clone()),
                    "lookup",
                    &fixture.authority,
                    &sink
                )
                .await
                .is_err()
        );
        assert_eq!(sink.0.load(Ordering::SeqCst), 0);
        let saved = fixture.store.gatewayResponse("lookup").await.unwrap();
        if mode == "cancel" {
            assert!(saved.unwrap().payload.get("remoteTermination").is_some());
            let budget = fixture
                .store
                .journal("s", &fixture.context.runId)
                .budgetState()
                .await
                .unwrap();
            assert_eq!(budget.ownTokens, 7);
        } else {
            assert!(saved.is_none());
        }
    }
}
#[tokio::test]
async fn queuedLookupRechecksRevocationBeforeTransport() {
    let fixture = preparedFixture("complete").await;
    let permit = fixture
        .backend
        .scheduler
        .acquire("shared-gpu", 1, &fixture.context.control.cancel)
        .await
        .unwrap();
    let sink = Sink::default();
    let lookup = fixture.prepared.retrieveOperation(
        Arc::new(fixture.store.clone()),
        "lookup",
        &fixture.authority,
        &sink,
    );
    // Cancel the owner while the lookup waits on the occupied scheduler. Both
    // futures keep running: a lookup still inside its authorization holds the
    // store's write lock, which the cancellation request needs.
    let cancel = async {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        fixture
            .store
            .requestRunCancel(&fixture.context.runId)
            .await
            .unwrap();
        drop(permit);
    };
    let (result, ()) = tokio::join!(lookup, cancel);
    assert!(result.is_err());
    assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn deadlineAndUserCancelPersistCleanupButHostShutdownDoesNot() {
    for mode in ["deadline", "user", "shutdown"] {
        let fixture = preparedFixture("wait").await;
        if mode == "deadline" {
            let pool = database(fixture._dir.path()).await;
            let deadline = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
                // Long enough to authorize under load, so the deadline
                // elapses while the provider lookup is waiting.
                + 1000;
            sqlx::query(
                "UPDATE GatewayOperationContexts SET DeadlineMs=? WHERE AttemptId='lookup'",
            )
            .bind(deadline)
            .execute(&pool)
            .await
            .unwrap();
            pool.close().await;
        }
        let sink = Sink::default();
        let lookup = fixture.prepared.retrieveOperation(
            Arc::new(fixture.store.clone()),
            "lookup",
            &fixture.authority,
            &sink,
        );
        let cancel = async {
            if mode != "deadline" {
                while fixture.backend.calls.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
                if mode == "shutdown" {
                    fixture.context.control.interrupt();
                } else {
                    fixture.context.control.cancel.cancel();
                }
            }
        };
        let (result, ()) = tokio::join!(lookup, cancel);
        assert!(result.is_err());
        let operation = fixture
            .store
            .gatewayOperation("lookup")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            operation.cancelReason.as_deref(),
            match mode {
                "deadline" => Some("deadlineElapsed"),
                "user" => Some("ownerCancelled"),
                _ => None,
            }
        );
        assert_eq!(sink.0.load(Ordering::SeqCst), 0);
        assert!(
            fixture
                .store
                .gatewayResponse("lookup")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn originalRunRecoveryRejectsDriftCancellationAndMissingContextWithoutRefill() {
    for mutation in [
        "none",
        "source",
        "cancel",
        "deadline",
        "newer",
        "missing_request",
    ] {
        let fixture = preparedFixture("complete").await;
        // The shared fixture has an unrelated unsent admission; refund it first.
        fixture
            .store
            .cancelPreparedGatewayAttempt("attempt:background", "fixture.unsent", 1050)
            .await
            .unwrap();
        let before = fixture
            .store
            .journal("s", &fixture.context.runId)
            .budgetState()
            .await
            .unwrap();
        fixture.store.recover().await.unwrap();
        match mutation {
            "source" => fixture
                .store
                .journal("s", &fixture.context.runId)
                .appendMessage(&textMessage("user", "changed after shutdown"))
                .await
                .unwrap(),
            "cancel" => fixture
                .store
                .requestRunCancel(&fixture.context.runId)
                .await
                .unwrap(),
            "newer" => {
                fixture
                    .store
                    .acceptRun(
                        "s",
                        "newer",
                        &serde_json::from_value(
                            json!({"input":"another turn","attemptOf":fixture.context.runId}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "deadline" | "missing_request" => {
                let pool = database(fixture._dir.path()).await;
                sqlx::query(if mutation == "deadline" {
                    "UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'"
                } else {
                    "DELETE FROM GatewayOperationRequests WHERE AttemptId='lookup'"
                })
                .execute(&pool)
                .await
                .unwrap();
                pool.close().await;
            }
            _ => {}
        }
        let result = fixture
            .store
            .recoverRemoteRun("s", &fixture.context.runId)
            .await;
        if mutation == "none" {
            assert_eq!(result.unwrap().id, fixture.context.runId);
            assert!(
                fixture
                    .store
                    .recoverRemoteRun("s", &fixture.context.runId)
                    .await
                    .is_err()
            );
            let pending = fixture
                .store
                .journal("s", &fixture.context.runId)
                .pendingSampling()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pending.tokens, 20);
        } else {
            assert!(result.is_err(), "{mutation}");
        }
        let after = fixture
            .store
            .journal("s", &fixture.context.runId)
            .budgetState()
            .await
            .unwrap();
        assert_eq!(
            (
                before.turns,
                before.limitTokens,
                before.reservedTokens,
                before.deadlineAt
            ),
            (
                after.turns,
                after.limitTokens,
                after.reservedTokens,
                after.deadlineAt
            )
        );
        assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn cleanupOfAcceptedUnpublishedOutputPreservesReceiptAndNeverExecutes() {
    for expiry in [false, true] {
        let fixture = preparedFixture("complete").await;
        let output = fixture
            .prepared
            .retrieveOperation(
                Arc::new(fixture.store.clone()),
                "lookup",
                &fixture.authority,
                &Sink::default(),
            )
            .await
            .unwrap()
            .unwrap()
            .intoMessage()
            .unwrap();
        let receipt = fixture
            .store
            .gatewayResponse("lookup")
            .await
            .unwrap()
            .unwrap();
        if expiry {
            let pool = database(fixture._dir.path()).await;
            sqlx::query(
                "UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'",
            )
            .execute(&pool)
            .await
            .unwrap();
            pool.close().await;
        } else {
            fixture
                .store
                .requestRunCancel(&fixture.context.runId)
                .await
                .unwrap();
        }
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        for _ in 0..2 {
            assert!(
                fixture
                    .store
                    .authorizeGatewayCleanup("lookup", timestamp)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            fixture
                .store
                .gatewayResponse("lookup")
                .await
                .unwrap()
                .unwrap(),
            receipt
        );
        assert_eq!(
            fixture.store.gatewayAttempt("lookup").await.unwrap().state,
            GatewayAttemptState::Settled
        );
        let journal = fixture.store.journal("s", &fixture.context.runId);
        let budget = journal.budgetState().await.unwrap();
        assert_eq!((budget.ownTokens, budget.reservedTokens), (7, 60));
        let reservation = fixture
            .store
            .gatewayAttempt("lookup")
            .await
            .unwrap()
            .executionBudget
            .unwrap();
        assert!(
            journal
                .commitSampling(
                    &ArmillaryCore::SamplingReservation {
                        id: reservation.reservationId,
                        tokens: 20
                    },
                    &output
                )
                .await
                .is_err()
        );
        assert!(
            journal
                .messages()
                .await
                .unwrap()
                .iter()
                .all(|message| message.role != "assistant")
        );
    }
}

#[tokio::test]
async fn cleanupDiscoversExpiryWithoutReopeningOwnerAndPersistsRetryAfterRestart() {
    let fixture = preparedFixture("pending").await;
    assert!(
        fixture
            .store
            .authorizeGatewayCleanup("lookup", 1200)
            .await
            .unwrap()
            .is_none()
    );
    fixture
        .store
        .journal("s", &fixture.context.runId)
        .appendMessage(&textMessage("user", "new context cannot prevent cleanup"))
        .await
        .unwrap();
    let pool = database(fixture._dir.path()).await;
    sqlx::query("UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let remote = fixture
        .store
        .authorizeGatewayCleanup("lookup", 1200)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(remote.cancelReason.as_deref(), Some("deadlineElapsed"));
    fixture
        .store
        .recordRemoteCleanup("lookup", Some("model.http"), Some(60_000), 1200)
        .await
        .unwrap();
    fixture.store.close().await;
    let store = Store::open(fixture._dir.path()).await.unwrap();
    assert!(
        store
            .remoteCleanupPage(0, 32, 61_199)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.remoteCleanupPage(0, 32, 61_200).await.unwrap()[0].1,
        "lookup"
    );
    assert_eq!(
        store
            .gatewayAttempt("lookup")
            .await
            .unwrap()
            .errorCode
            .as_deref(),
        Some("model.cleanupPending")
    );
    assert!(
        store
            .authorizeGatewayOperation("lookup", &fixture.authority)
            .await
            .is_err()
    );
    assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cleanupRetriesTerminalAccountingWithoutCancellingOrQueryingProvider() {
    let fixture = preparedFixture("pending").await;
    let remote = fixture
        .store
        .gatewayOperation("lookup")
        .await
        .unwrap()
        .unwrap();
    let pool = database(fixture._dir.path()).await;
    sqlx::query("CREATE TRIGGER remoteCostFailure BEFORE UPDATE OF OwnTokens ON AgentBudgetAccounts BEGIN SELECT RAISE(ABORT,'injected cost projection failure'); END").execute(&pool).await.unwrap();
    fixture
        .store
        .terminateGatewayOperation("lookup", &termination(&remote.operation, Some(7)), 1200)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .store
            .authorizeGatewayCleanup("lookup", 1300)
            .await
            .unwrap_err()
            .code,
        "gateway.accountingPending"
    );
    fixture
        .store
        .recordRemoteCleanup("lookup", Some("gateway.accountingPending"), None, 1300)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .store
            .gatewayAttempt("lookup")
            .await
            .unwrap()
            .errorCode
            .as_deref(),
        Some("gateway.accountingPending")
    );
    sqlx::query("DROP TRIGGER remoteCostFailure")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    for _ in 0..2 {
        assert!(
            fixture
                .store
                .authorizeGatewayCleanup("lookup", 4000)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        fixture.store.gatewayAttempt("lookup").await.unwrap().state,
        GatewayAttemptState::Settled
    );
    assert!(
        fixture
            .store
            .gatewayOperation("lookup")
            .await
            .unwrap()
            .unwrap()
            .cancelReason
            .is_none()
    );
    assert_eq!(
        fixture
            .store
            .journal("s", &fixture.context.runId)
            .budgetState()
            .await
            .unwrap()
            .ownTokens,
        7
    );
    assert_eq!(fixture.backend.calls.load(Ordering::SeqCst), 0);
}
