use super::*;

async fn fixture() -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    ModelOperationResult,
) {
    fixtureWithQuota(false).await
}
async fn fixtureWithQuota(
    quota: bool,
) -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    ModelOperationResult,
) {
    let (dir, store, mut route) = setup("priority", quota).await;
    backgroundRoute(&store, &mut route).await;
    let run = run(&store).await;
    let attempt = prepare(
        &store,
        &runSpec(&route, &run, "background"),
        quota.then_some("60"),
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        }),
    )
    .await
    .unwrap();
    let target = &attempt.decision.target;
    let (_, binding) = ArmillaryCore::Gateway::targetReference(&target.target);
    let operation = serde_json::from_value(json!({
        "kind":"operation", "remoteId":"resp_original", "state":"queued",
        "origin": {"version":"1", "driver":target.driver, "instance":target.instance,
            "binding":binding,"model":target.model,"profile":"background",
            "format":"responsesItems", "runId":run.id}
    }))
    .unwrap();
    (dir, store, attempt, operation)
}

async fn backgroundRoute(store: &Store, route: &mut GatewayRouteSnapshot) {
    for target in &mut route.targets {
        let GatewayFrozenTarget::Model(target) = target else {
            unreachable!()
        };
        target.model.binding.revision = 2;
        target.model.binding.recipe =
            Some(serde_json::from_value(json!({"version":"1","profile":"background"})).unwrap());
        store
            .publishConfig("bindings", 1, json!(target.model.binding))
            .await
            .unwrap();
    }
    route.route.revision = 2;
    for candidate in &mut route.route.candidates {
        let GatewayTargetRef::Model(target) = &mut candidate.target else {
            unreachable!()
        };
        target.reference.revision = 2;
    }
    store
        .publishGatewayConfiguration(&publish("background-route", "routes", json!(route.route)))
        .await
        .unwrap();
}

#[tokio::test]
async fn remoteReceiptsRequireDispatchAndRetainIdentityWithoutAcceptingAResponse() {
    let (dir, store, attempt, mut operation) = fixture().await;
    let id = &attempt.attemptId;
    assert!(
        store
            .checkpointGatewayOperation(id, &operation, 1050)
            .await
            .is_err()
    );
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    let mut foreign = operation.clone();
    foreign.origin.instance.id = "another-account".into();
    assert!(
        store
            .checkpointGatewayOperation(id, &foreign, 1051)
            .await
            .is_err()
    );
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    assert_eq!(
        store
            .acceptGatewayResponse(&response(
                &attempt,
                json!({"result":operation,"outputTokens":0}),
                Some("0")
            ))
            .await
            .unwrap_err()
            .code,
        "model.operationPending"
    );
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    operation.state = "running".into();
    operation.cursor = Some("cursor-one".into());
    store
        .checkpointGatewayOperation(id, &operation, 1052)
        .await
        .unwrap();
    store
        .cancelGatewayOperation(id, "ownerCancelled", 1052)
        .await
        .unwrap();
    store
        .cancelGatewayOperation(id, "deadlineElapsed", 1053)
        .await
        .unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1053)
        .await
        .unwrap();
    let saved = store.gatewayOperation(id).await.unwrap().unwrap();
    assert_eq!(saved.cancelReason.as_deref(), Some("ownerCancelled"));
    let mut replaced = operation.clone();
    replaced.remoteId = "resp_duplicate".into();
    assert!(
        store
            .checkpointGatewayOperation(id, &replaced, 1053)
            .await
            .is_err()
    );
    replaced = operation.clone();
    replaced.state = "queued".into();
    assert!(
        store
            .checkpointGatewayOperation(id, &replaced, 1053)
            .await
            .is_err()
    );
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().state,
        GatewayAttemptState::Dispatched
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(store.gatewayOperation(id).await.unwrap(), Some(saved));
    assert!(!store.dispatchGatewayAttempt(id, 1060).await.unwrap());
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
}

#[tokio::test]
async fn finalResponseCannotBeReplacedByDelayedPendingReceipt() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    store
        .acceptGatewayResponse(&response(
            &attempt,
            json!({"result":{"kind":"message","message":textMessage("assistant", "done")},"outputTokens":7}),
            Some("7"),
        ))
        .await
        .unwrap();
    assert!(
        store
            .checkpointGatewayOperation(id, &operation, 1052)
            .await
            .is_err()
    );
    assert!(store.gatewayResponse(id).await.unwrap().is_some());
    assert_eq!(
        store
            .gatewayOperation(id)
            .await
            .unwrap()
            .unwrap()
            .operation
            .remoteId,
        "resp_original"
    );
}

#[tokio::test]
async fn cancellationBeforeCreateReplyRetainsRemoteIdentityForCleanup() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .requestRunCancel(&operation.origin.runId)
        .await
        .unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    let saved = store.gatewayOperation(id).await.unwrap().unwrap();
    assert_eq!(saved.cancelReason.as_deref(), Some("ownerCancelled"));
    assert_eq!(saved.operation.remoteId, "resp_original");
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().state,
        GatewayAttemptState::Dispatched
    );
}

#[tokio::test]
async fn providerCannotAttachOneRemoteJobToTwoBillableAttempts() {
    let (_dir, store, attempt, operation) = fixture().await;
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    store
        .checkpointGatewayOperation(&attempt.attemptId, &operation, 1051)
        .await
        .unwrap();
    let mut call = store.gatewayCall(&attempt.callId).await.unwrap().spec;
    call.intent.callId = "another-generation".into();
    let second = prepare(
        &store,
        &call,
        None,
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 60,
        }),
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&second.attemptId, 1050)
        .await
        .unwrap();
    assert!(
        store
            .checkpointGatewayOperation(&second.attemptId, &operation, 1051)
            .await
            .is_err()
    );
    assert!(
        store
            .gatewayOperation(&second.attemptId)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .gatewayOperation(&attempt.attemptId)
            .await
            .unwrap()
            .unwrap()
            .operation,
        operation
    );
}

fn termination(
    operation: &ModelOperationResult,
    amount: Option<u64>,
) -> ArmillaryCore::Gateway::Operations::RemoteTermination {
    ArmillaryCore::Gateway::Operations::RemoteTermination {
        origin: operation.origin.clone(), remoteId: operation.remoteId.clone(), state: "cancelled".into(),
        response: json!({"id":operation.remoteId,"status":"cancelled","usage":{"outputTokens":amount},"future":{"opaque":true}}).to_string(),
        usage: serde_json::from_value(json!({"quantities":[{"metric":"output","unit":"token","quantity":amount.map(|value| value.to_string()),"provenance":if amount.is_some(){"reported"}else{"unavailable"}}]})).unwrap(),
    }
}

#[tokio::test]
async fn cancelledRemoteReceiptChargesOnceWithoutPublishingAMessage() {
    let (dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    store
        .requestRunCancel(&operation.origin.runId)
        .await
        .unwrap();
    let journal = store.journal("s", &operation.origin.runId);
    journal.transition(RunState::Cancelled, None).await.unwrap();
    let before = journal.messages().await.unwrap();
    let terminal = termination(&operation, Some(7));
    store
        .terminateGatewayOperation(id, &terminal, 1100)
        .await
        .unwrap();
    store
        .terminateGatewayOperation(id, &terminal, 1200)
        .await
        .unwrap();
    let budget = journal.budgetState().await.unwrap();
    assert_eq!((budget.ownTokens, budget.reservedTokens), (7, 0));
    assert_eq!(journal.messages().await.unwrap(), before);
    let accepted = store.gatewayResponse(id).await.unwrap().unwrap();
    assert_eq!(
        accepted.payload["remoteTermination"]["response"],
        terminal.response
    );
    assert!(ArmillaryCore::ModelOutcome::fromReceipt(&accepted.payload).is_err());
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().state,
        GatewayAttemptState::Settled
    );
    assert!(
        store
            .checkpointGatewayOperation(id, &operation, 1300)
            .await
            .is_err()
    );
    assert!(
        store
            .acceptGatewayResponse(&response(
                &attempt,
                json!({"result":{"kind":"message","message":textMessage("assistant", "late tools")},"outputTokens":7}),
                Some("7")
            ))
            .await
            .is_err()
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store
        .terminateGatewayOperation(id, &terminal, 1400)
        .await
        .unwrap();
    assert_eq!(
        store
            .journal("s", &operation.origin.runId)
            .budgetState()
            .await
            .unwrap()
            .ownTokens,
        7
    );
    assert_eq!(
        store.run(&operation.origin.runId).await.unwrap().state,
        RunState::Cancelled
    );
}

#[tokio::test]
async fn unknownOrExcessTerminalUsagePreservesTheUnresolvedReservationAndNativeReceipt() {
    for amount in [None, Some(61)] {
        let (_dir, store, attempt, operation) = fixture().await;
        let id = &attempt.attemptId;
        store.dispatchGatewayAttempt(id, 1050).await.unwrap();
        store
            .checkpointGatewayOperation(id, &operation, 1051)
            .await
            .unwrap();
        let terminal = termination(&operation, amount);
        store
            .terminateGatewayOperation(id, &terminal, 1100)
            .await
            .unwrap();
        let budget = store
            .journal("s", &operation.origin.runId)
            .budgetState()
            .await
            .unwrap();
        assert_eq!((budget.ownTokens, budget.reservedTokens), (0, 60));
        let accepted = store.gatewayResponse(id).await.unwrap().unwrap();
        assert_eq!(
            accepted.payload["remoteTermination"]["response"],
            terminal.response
        );
        assert!(!store.dispatchGatewayAttempt(id, 1200).await.unwrap());
        if amount.is_none() {
            assert_eq!(
                store.gatewayAttempt(id).await.unwrap().state,
                GatewayAttemptState::Settled
            );
        } else {
            let page = store
                .gatewayUsage(
                    &serde_json::from_value(json!({"fromUnixMs":0,"untilUnixMs":2000,"limit":10}))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(page.items.iter().any(|item| {
                item.attempt.attemptId == *id
                    && item
                        .accounting
                        .as_ref()
                        .is_some_and(|accounting| accounting.pending)
            }));
        }
        assert!(
            store
                .journal("s", &operation.origin.runId)
                .messages()
                .await
                .unwrap()
                .iter()
                .all(|message| message.role != "assistant")
        );
    }
}

#[tokio::test]
async fn terminalReceiptRequiresOriginalIdentityAndConcurrentWinnerIsImmutable() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    let terminal = termination(&operation, Some(7));
    assert!(
        store
            .terminateGatewayOperation(id, &terminal, 1100)
            .await
            .is_err()
    );
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    let mut foreign = terminal.clone();
    foreign.origin.instance.id = "other".into();
    assert!(
        store
            .terminateGatewayOperation(id, &foreign, 1100)
            .await
            .is_err()
    );
    let changed = termination(&operation, Some(8));
    let (first, second) = tokio::join!(
        store.terminateGatewayOperation(id, &terminal, 1100),
        store.terminateGatewayOperation(id, &changed, 1100)
    );
    assert_ne!(first.is_ok(), second.is_ok());
    let budget = store
        .journal("s", &operation.origin.runId)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(budget.ownTokens, if first.is_ok() { 7 } else { 8 });
    assert_eq!(budget.reservedTokens, 0);
}

#[tokio::test]
async fn lateRemoteChildReceiptRefundsASealedParentWithoutReopeningExecution() {
    use ArmillaryCore::AgentJournal;
    let (dir, store, mut route) = setup("priority", false).await;
    backgroundRoute(&store, &mut route).await;
    let run = run(&store).await;
    let request:AgentStartRequest=serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":run.id},"budget":{"maxTurns":4,"maxOutputTokens":100,"maxTokensPerTurn":60,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let agent = store
        .acceptAgent("s", "remote-child", &request)
        .await
        .unwrap();
    store
        .claimAgentExecution("s", &agent.agentId, &agent.executionId)
        .await
        .unwrap();
    let mut journal = store
        .agentJournal("s", &agent.agentId, &agent.executionId, Default::default())
        .await
        .unwrap();
    let reservation = journal.reserveModel(50).await.unwrap();
    let mut call = spec(&route, "remote-child");
    call.intent.owner = serde_json::from_value(json!({"kind":"agent","sessionId":"s","agentId":agent.agentId,"executionId":agent.executionId})).unwrap();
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
    let target = &attempt.decision.target;
    let (_, binding) = ArmillaryCore::Gateway::targetReference(&target.target);
    let operation:ModelOperationResult = serde_json::from_value(json!({"kind":"operation","remoteId":"remote_child","state":"running","origin":{"version":"1","driver":target.driver,"instance":target.instance,"binding":binding,"model":target.model,"profile":target.profile,"format":"responsesItems","runId":run.id}})).unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    store
        .checkpointGatewayOperation(&attempt.attemptId, &operation, 1051)
        .await
        .unwrap();
    let access = store
        .authorizeGatewayOperation(&attempt.attemptId, &journal.gatewayAuthority())
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
        .bind(&agent.executionId)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        store
            .authorizeGatewayOperation(&attempt.attemptId, &journal.gatewayAuthority())
            .await
            .is_err()
    );
    journal = store
        .agentJournal("s", &agent.agentId, &agent.executionId, Default::default())
        .await
        .unwrap();
    let resumed = store
        .authorizeGatewayOperation(&attempt.attemptId, &journal.gatewayAuthority())
        .await
        .unwrap();
    assert_eq!(resumed.deadlineUnixMs, access.deadlineUnixMs);
    assert_eq!(resumed.operation, access.operation);
    pool.close().await;
    journal
        .finishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    let parent = store.journal("s", &run.id);
    parent.transition(RunState::Cancelled, None).await.unwrap();
    assert_eq!(parent.budgetState().await.unwrap().delegatedTokens, 50);
    let terminal = termination(&operation, Some(7));
    store
        .terminateGatewayOperation(&attempt.attemptId, &terminal, 1100)
        .await
        .unwrap();
    store
        .terminateGatewayOperation(&attempt.attemptId, &terminal, 1200)
        .await
        .unwrap();
    assert_eq!(parent.budgetState().await.unwrap().delegatedTokens, 7);
    assert_eq!(journal.state().await.unwrap().chargedTokens, 7);
    assert_eq!(store.run(&run.id).await.unwrap().state, RunState::Cancelled);
    assert!(
        journal
            .commitModel(
                &reservation,
                &ModelOutput {
                    message: textMessage("assistant", "must not execute"),
                    outputTokens: 7
                }
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn remoteTerminalQuotaStaysUnknownWithoutReportedUsage() {
    for amount in [None, Some(7)] {
        let (_dir, store, attempt, operation) = fixtureWithQuota(true).await;
        let id = &attempt.attemptId;
        store.dispatchGatewayAttempt(id, 1050).await.unwrap();
        store
            .checkpointGatewayOperation(id, &operation, 1051)
            .await
            .unwrap();
        store
            .terminateGatewayOperation(id, &termination(&operation, amount), 1100)
            .await
            .unwrap();
        let page = store
            .gatewayUsage(
                &serde_json::from_value(json!({"fromUnixMs":0,"untilUnixMs":2000,"limit":10}))
                    .unwrap(),
            )
            .await
            .unwrap();
        let accounting = page
            .items
            .iter()
            .find(|item| item.attempt.attemptId == *id)
            .unwrap()
            .accounting
            .as_ref()
            .unwrap();
        assert!(!accounting.pending);
        assert_eq!(
            accounting.unresolvedReservations.len(),
            if amount.is_none() { 1 } else { 0 }
        );
        let state = store
            .journal("s", &operation.origin.runId)
            .budgetState()
            .await
            .unwrap();
        assert_eq!(state.chargedTokens(), amount.unwrap_or(60));
    }
}

#[tokio::test]
async fn failedRemoteTerminalCountsAgainstInstanceHealth() {
    for (state, failed) in [("failed", 1), ("cancelled", 0)] {
        let (_dir, store, attempt, operation) = fixture().await;
        let id = &attempt.attemptId;
        store.dispatchGatewayAttempt(id, 1050).await.unwrap();
        store
            .checkpointGatewayOperation(id, &operation, 1051)
            .await
            .unwrap();
        let mut terminal = termination(&operation, Some(7));
        terminal.state = state.into();
        store
            .terminateGatewayOperation(id, &terminal, 1100)
            .await
            .unwrap();
        let settled = store.gatewayAttempt(id).await.unwrap();
        assert_eq!(
            settled.errorCode,
            ArmillaryCore::Gateway::Operations::remoteTerminal(state).map(String::from)
        );
        let health = store
            .gatewayHealth(&attempt.decision.target.instance, 1100)
            .await
            .unwrap();
        assert_eq!(health.state.rates(1100, 60), (0, failed), "{state}");
    }
    assert_eq!(
        ArmillaryCore::Gateway::Operations::remoteTerminal("failed"),
        Some(ArmillaryCore::Gateway::Operations::REMOTE_FAILED)
    );
}

#[tokio::test]
async fn terminalEvidenceSurvivesFailedCostProjectionAndRecoveryChargesOnce() {
    let (dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("CREATE TRIGGER remoteCostFailure BEFORE UPDATE OF OwnTokens ON AgentBudgetAccounts BEGIN SELECT RAISE(ABORT,'injected cost projection failure'); END").execute(&pool).await.unwrap();
    let terminal = termination(&operation, Some(7));
    store
        .terminateGatewayOperation(id, &terminal, 1100)
        .await
        .unwrap();
    assert_eq!(
        store
            .journal("s", &operation.origin.runId)
            .budgetState()
            .await
            .unwrap()
            .reservedTokens,
        60
    );
    assert!(store.gatewayResponse(id).await.unwrap().is_some());
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().errorCode.as_deref(),
        Some("gateway.accountingPending")
    );
    sqlx::query("DROP TRIGGER remoteCostFailure")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    store.recoverGatewayAttempts(1200).await.unwrap();
    store.recoverGatewayAttempts(1300).await.unwrap();
    store
        .terminateGatewayOperation(id, &terminal, 1400)
        .await
        .unwrap();
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().state,
        GatewayAttemptState::Settled
    );
    let budget = store
        .journal("s", &operation.origin.runId)
        .budgetState()
        .await
        .unwrap();
    assert_eq!((budget.ownTokens, budget.reservedTokens), (7, 0));
}

#[tokio::test]
async fn workflowTerminalReceiptChargesItsRunOnceWithoutAddingTranscript() {
    use ArmillaryCore::{AgentJournal, Control, SessionContext, Workflow::NodeContext};
    let (dir, store, mut route) = setup("priority", false).await;
    backgroundRoute(&store, &mut route).await;
    let run = run(&store).await;
    let pool = database(dir.path()).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'remote-workflow','{}','none',1)",
    )
    .bind(&run.id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('job','s',?,'remote-workflow','escapement','Workflow','running','{}')").bind(&run.id).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('job',8,8192)")
        .execute(&pool)
        .await
        .unwrap();
    let node:WorkflowNode=serde_json::from_value(json!({"id":"brain","kind":"agent","config":{},"input":{"kind":"literal","value":null},"dependsOn":[],"timeoutSeconds":30,"maxAttempts":1})).unwrap();
    let step = store
        .beginWorkflowStep("s", "job", "nested/brain", &node, &json!(null), false)
        .await
        .unwrap();
    let context = NodeContext {
        session: SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            sessionId: "s".into(),
            runId: run.id.clone(),
            workspaceId: "w".into(),
            snapshot: store.sessionSnapshot("s").await.unwrap(),
            control: std::sync::Arc::new(Control::default()),
            modelControls: None,
        },
        workflowId: "job".into(),
        nodeId: "brain".into(),
        stepPath: "nested/brain".into(),
        attempt: step.attempt,
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    };
    let journal = store
        .workflowJournal(context, None, json!({}))
        .await
        .unwrap();
    let reservation = journal.reserveModel(50).await.unwrap();
    let mut call = spec(&route, "remote-workflow");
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
    let target = &attempt.decision.target;
    let (_, binding) = ArmillaryCore::Gateway::targetReference(&target.target);
    let operation:ModelOperationResult = serde_json::from_value(json!({"kind":"operation","remoteId":"remote_workflow","state":"running","origin":{"version":"1","driver":target.driver,"instance":target.instance,"binding":binding,"model":target.model,"profile":target.profile,"format":"responsesItems","runId":run.id}})).unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    store
        .checkpointGatewayOperation(&attempt.attemptId, &operation, 1051)
        .await
        .unwrap();
    let access = store
        .authorizeGatewayOperation(&attempt.attemptId, &journal.gatewayAuthority())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='job' AND StepPath='nested/brain'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        store
            .authorizeGatewayOperation(&attempt.attemptId, &journal.gatewayAuthority())
            .await
            .is_err()
    );
    let mut current = journal.gatewayAuthority();
    current.fence.as_mut().unwrap().epoch += 1;
    let resumed = store
        .authorizeGatewayOperation(&attempt.attemptId, &current)
        .await
        .unwrap();
    assert_eq!(resumed.deadlineUnixMs, access.deadlineUnixMs);
    assert_eq!(resumed.operation, access.operation);
    sqlx::query("UPDATE Jobs SET CancelRequested=1,State='cancelled' WHERE Id='job'")
        .execute(&pool)
        .await
        .unwrap();
    let terminal = termination(&operation, Some(7));
    store
        .terminateGatewayOperation(&attempt.attemptId, &terminal, 1100)
        .await
        .unwrap();
    store
        .terminateGatewayOperation(&attempt.attemptId, &terminal, 1200)
        .await
        .unwrap();
    assert_eq!(journal.state().await.unwrap().chargedTokens, 7);
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        7
    );
    assert!(
        store
            .workflowTranscript("s", "job", "nested/brain")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    let result: Option<String> =
        sqlx::query_scalar("SELECT Result FROM WorkflowActivities WHERE Id=?")
            .bind(&reservation)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(result.is_none());
    pool.close().await;
}

#[tokio::test]
async fn completedRemoteCleanupRequiresCancellationAndNeverPublishesATurn() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    let mut terminal = termination(&operation, Some(7));
    terminal.state = "completed".into();
    terminal.response = json!({"id":operation.remoteId,"status":"completed","output":[{"type":"function_call","name":"Read"}],"usage":{"outputTokens":7}}).to_string();
    assert!(
        store
            .terminateGatewayOperation(id, &terminal, 1100)
            .await
            .is_err()
    );
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
    store
        .requestRunCancel(&operation.origin.runId)
        .await
        .unwrap();
    store
        .terminateGatewayOperation(id, &terminal, 1100)
        .await
        .unwrap();
    let accepted = store.gatewayResponse(id).await.unwrap().unwrap();
    assert!(ArmillaryCore::ModelOutcome::fromReceipt(&accepted.payload).is_err());
    assert_eq!(
        store
            .journal("s", &operation.origin.runId)
            .budgetState()
            .await
            .unwrap()
            .ownTokens,
        7
    );
    assert!(
        store
            .journal("s", &operation.origin.runId)
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "assistant")
    );
}

#[tokio::test]
async fn remoteRetrievalAuthoritySurvivesUncertainRecoveryWithoutNewBudgetOrSendMarker() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    let call = store.gatewayCall(&attempt.callId).await.unwrap();
    let authority = DispatchAuthority {
        owner: call.spec.intent.owner,
        fence: None,
    };
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    assert!(
        store
            .authorizeGatewayOperation(id, &authority)
            .await
            .is_err()
    );
    store
        .checkpointGatewayOperation(id, &operation, 1051)
        .await
        .unwrap();
    let before = store
        .journal("s", &operation.origin.runId)
        .budgetState()
        .await
        .unwrap();
    let access = store
        .authorizeGatewayOperation(id, &authority)
        .await
        .unwrap();
    assert_eq!(
        access.deadlineUnixMs,
        before.deadlineAt.timestamp_millis() as u64
    );
    store.recoverGatewayAttempts(1100).await.unwrap();
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().state,
        GatewayAttemptState::Uncertain
    );
    let resumed = store
        .authorizeGatewayOperation(id, &authority)
        .await
        .unwrap();
    assert_eq!(resumed.operation.operation, operation);
    assert_eq!(resumed.deadlineUnixMs, access.deadlineUnixMs);
    assert!(!store.dispatchGatewayAttempt(id, 1200).await.unwrap());
    let after = store
        .journal("s", &operation.origin.runId)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(
        (after.turns, after.reservedTokens, after.deadlineAt),
        (before.turns, before.reservedTokens, before.deadlineAt)
    );
    store
        .cancelGatewayOperation(id, "ownerCancelled", 1200)
        .await
        .unwrap();
    assert!(
        store
            .authorizeGatewayOperation(id, &authority)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn originalInputDeadlineAndOwnerAreRequiredForRemoteRetrieval() {
    for mutation in ["source", "deadline", "owner", "cancel", "disabled"] {
        let (dir, store, attempt, operation) = fixture().await;
        let id = &attempt.attemptId;
        let call = store.gatewayCall(&attempt.callId).await.unwrap();
        let mut authority = DispatchAuthority {
            owner: call.spec.intent.owner,
            fence: None,
        };
        store.dispatchGatewayAttempt(id, 1050).await.unwrap();
        store
            .checkpointGatewayOperation(id, &operation, 1051)
            .await
            .unwrap();
        match mutation {
            "source" => store
                .journal("s", &operation.origin.runId)
                .appendMessage(&textMessage("user", "changed source"))
                .await
                .unwrap(),
            "deadline" => {
                let pool = database(dir.path()).await;
                sqlx::query("UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId=?")
                    .bind(id)
                    .execute(&pool)
                    .await
                    .unwrap();
                pool.close().await;
            }
            "owner" => {
                if let GatewayCallOwner::Run(owner) = &mut authority.owner {
                    owner.runId = "foreign".into();
                }
            }
            "disabled" => {
                let mut route = call.spec.route.as_ref().unwrap().route.clone();
                route.revision += 1;
                route.enabled = false;
                store
                    .publishGatewayConfiguration(&publish(
                        "disable-operation-route",
                        "routes",
                        json!(route),
                    ))
                    .await
                    .unwrap();
            }
            "cancel" => store
                .requestRunCancel(&operation.origin.runId)
                .await
                .unwrap(),
            _ => unreachable!(),
        }
        assert!(
            store
                .authorizeGatewayOperation(id, &authority)
                .await
                .is_err(),
            "{mutation}"
        );
        assert_eq!(
            store.gatewayAttempt(id).await.unwrap().state,
            GatewayAttemptState::Dispatched
        );
        assert!(store.gatewayResponse(id).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn sourceDriftBeforeTransportBlocksQueuedAndMarkedBackgroundRequests() {
    for marked in [false, true] {
        let (_dir, store, attempt, operation) = fixture().await;
        if marked {
            store
                .dispatchGatewayAttempt(&attempt.attemptId, 1050)
                .await
                .unwrap();
        }
        store
            .journal("s", &operation.origin.runId)
            .appendMessage(&textMessage("user", "different context"))
            .await
            .unwrap();
        let error = if marked {
            store
                .checkGatewayDispatch(&attempt.attemptId)
                .await
                .unwrap_err()
        } else {
            store
                .dispatchGatewayAttempt(&attempt.attemptId, 1050)
                .await
                .unwrap_err()
        };
        assert_eq!(error.code, "model.operationContext");
        let saved = store.gatewayAttempt(&attempt.attemptId).await.unwrap();
        assert_eq!(
            saved.state,
            if marked {
                GatewayAttemptState::Dispatched
            } else {
                GatewayAttemptState::Prepared
            }
        );
        assert_eq!(saved.dispatchedAtUnixMs.is_some(), marked);
    }
}

#[tokio::test]
async fn frozenRemoteInputRoundTripsNativeOptionsAndCannotBeReplacedAfterDispatch() {
    use ArmillaryCore::{
        Control, SessionContext, Gateway::Operations::RemoteModelRequest, Inference::ModelRequest,
    };
    let (dir, store, initial, operation) = fixture().await;
    let mut call = store.gatewayCall(&initial.callId).await.unwrap().spec;
    call.intent.callId = "freeze-original-request".into();
    let mut context = SessionContext {
        worktreeId: None,
        sessionId: "s".into(),
        runId: operation.origin.runId.clone(),
        workspaceId: "w".into(),
        snapshot: store.sessionSnapshot("s").await.unwrap(),
        modelTools: Default::default(),
        gatewaySelection: None,
        control: std::sync::Arc::new(Control::default()),
        modelControls: Some(
            serde_json::from_value(
                json!({"parameters":{"future_native_option":{"opaque":[1,null,"exact"]}}}),
            )
            .unwrap(),
        ),
    };
    context.snapshot.binding.recipe = Some(serde_json::from_value(json!({"version":"1","profile":"agent","requestOptions":{"headers":{"x-fixture":{"value":"unchanged"}},"query":[{"name":"native_option","value":{"value":"original"}}]}})).unwrap());
    let messages = vec![textMessage("user", "original native input")];
    let request = RemoteModelRequest::capture(ModelRequest {
        context: &context,
        messages: &messages,
        tools: &[],
        remainingTokens: 20,
    });
    call.intent.requestDigest = request.inputDigest();
    let attempt = prepare(
        &store,
        &call,
        None,
        Some(ExecutionReservation::ReserveRun {
            kind: SamplingKind::Main,
            tokens: 20,
        }),
    )
    .await
    .unwrap();
    let id = &attempt.attemptId;
    let mut changed = request.clone();
    changed.messages[0].blocks[0].text = Some("different input".into());
    assert!(
        store
            .bindGatewayOperationRequest(id, &changed)
            .await
            .is_err()
    );
    store
        .bindGatewayOperationRequest(id, &request)
        .await
        .unwrap();
    store
        .bindGatewayOperationRequest(id, &request)
        .await
        .unwrap();
    assert_eq!(
        store.gatewayOperationRequest(id).await.unwrap(),
        request.clone()
    );
    // Internal tool disablement is not in the input hash, but it is
    // still part of the immutable full request and cannot be toggled on recovery.
    changed = request.clone();
    changed.toolsDisabled = true;
    assert_eq!(changed.inputDigest(), request.inputDigest());
    assert!(
        store
            .bindGatewayOperationRequest(id, &changed)
            .await
            .is_err()
    );
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    store
        .bindGatewayOperationRequest(id, &request)
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    let saved = store.gatewayOperationRequest(id).await.unwrap();
    assert_eq!(saved, request);
    let control = std::sync::Arc::new(Control::default());
    let restored = saved.context(control.clone());
    assert!(std::sync::Arc::ptr_eq(&restored.control, &control));
    assert_eq!(saved.modelControls, context.modelControls);
    assert_eq!(
        saved.snapshot.binding.recipe,
        context.snapshot.binding.recipe
    );
    assert_eq!(saved.messages, messages);
    assert_eq!(
        store
            .gatewayOperationRequest(&initial.attemptId)
            .await
            .unwrap_err()
            .code,
        "model.operationContext"
    );
    // A dispatched attempt cannot acquire an input after send.
    store
        .dispatchGatewayAttempt(&initial.attemptId, 1050)
        .await
        .unwrap();
    assert!(
        store
            .bindGatewayOperationRequest(&initial.attemptId, &request)
            .await
            .is_err()
    );
}

#[path = "OperationLookup.rs"]
mod Lookup;

#[path = "OperationFrames.rs"]
mod Frames;
