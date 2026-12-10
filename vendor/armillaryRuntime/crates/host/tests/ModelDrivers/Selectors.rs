use super::*;
use ArmillaryCore::Journal;
use Candidates::setupSelector;

async fn usage(host: &Host) -> GatewayUsagePage {
    host.store
        .gatewayUsage(
            &serde_json::from_value(
                json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
}
async fn assertPrivate(host: &Host, evidence: &Evidence, session: &str, expected: usize) {
    let calls = evidence.calls.lock().await;
    let judges: Vec<_> = calls
        .iter()
        .filter(|call| call["kind"] == "infer" && call["model"] == "judge")
        .collect();
    assert_eq!(judges.len(), expected);
    for call in judges {
        assert_eq!(call["driver"], "fixtureChild");
        assert_eq!(call["tools"], json!([]));
        assert!(call["overrides"].is_null());
        assert_eq!(call["remaining"], 16);
        assert!(
            call["messages"]
                .to_string()
                .contains("External selector instructions.")
        );
        assert!(call["messages"].to_string().contains("unselected-tool"));
    }
    for call in calls
        .iter()
        .filter(|call| call["kind"] == "infer" && call["model"] != "judge")
    {
        assert!(!call["messages"].to_string().contains("candidateId"));
        assert!(!call["messages"].to_string().contains("unselected-tool"));
    }
    drop(calls);
    let events = host
        .events(&ArmillaryHost::Caller::LocalOwner, session, 0, 256)
        .await
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|event| event.r#type == "extension.model.request"
                && event.payload.to_string().contains("judge"))
    );
    let page = usage(host).await;
    let selected: Vec<_> = page
        .items
        .iter()
        .filter(|entry| entry.call.consumer.ends_with(".select"))
        .collect();
    assert_eq!(selected.len(), expected);
    assert!(
        selected
            .iter()
            .all(|entry| entry.attempt.state == GatewayAttemptState::Settled)
    );
}

#[tokio::test]
async fn modelSelectorUsesPrivateCallAndSharedBudgetWithoutExtraTurns() {
    let (_dir, host, evidence, session) =
        setupSelector(r#"{"candidateId":"chosen"}"#, 2, 160).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "selector",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    wait(&host, &session, &run.id, false).await;
    let journal = host.store.journal(&session, &run.id);
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(
        (budget.turns, budget.ownTokens, budget.reservedTokens),
        (2, 24, 0)
    );
    let transcript = journal.messages().await.unwrap();
    assert!(json!(transcript).to_string().contains("selected source"));
    assert!(!json!(transcript).to_string().contains("candidateId"));
    assertPrivate(&host, &evidence, &session, 2).await;
    let decisions = host
        .modelCandidateSelections(&ArmillaryHost::Caller::LocalOwner, &session, 0)
        .await
        .unwrap();
    assert!(
        decisions
            .items
            .iter()
            .all(|item| item.candidateId.as_deref() == Some("chosen"))
    );
    host.stop().await;
}

#[tokio::test]
async fn selectorsFollowChildAndWorkflowOwnershipAndNeverBorrowRootSamples() {
    let (_dir, host, evidence, session) =
        setupSelector(r#"{"candidateId":"chosen"}"#, 2, 512).await;
    let child=host.startAgent(&ArmillaryHost::Caller::LocalOwner, &session,"selector-child",&serde_json::from_value(json!({"agent":"helper","input":"Read evidence.","origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":2,"maxOutputTokens":128,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap()).await.unwrap();
    let done = host
        .waitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(done.state, AgentExecutionState::Completed, "{done:?}");
    assert_eq!(
        (
            done.usage.turns,
            done.usage.ownTokens,
            done.usage.reservedTokens
        ),
        (2, 24, 0)
    );
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "selector-workflow",
            serde_json::from_value(
                json!({"input":"Review.","workflow":{"workflow":"flow","input":{}}}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    wait(&host, &session, &run.id, true).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let jobs = host
                .jobs(&ArmillaryHost::Caller::LocalOwner, &session, None)
                .await
                .unwrap();
            if jobs
                .items
                .iter()
                .any(|job| job.state == JobState::Completed)
            {
                break;
            }
            assert!(
                !jobs.items.iter().any(|job| job.state == JobState::Failed),
                "{jobs:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assertPrivate(&host, &evidence, &session, 4).await;
    let page = usage(&host).await;
    let selected: Vec<_> = page
        .items
        .iter()
        .filter(|entry| entry.call.consumer.ends_with(".select"))
        .collect();
    assert!(selected.iter().any(|view| {
        matches!(view.call.owner, GatewayCallOwner::Agent(_))
            && view
                .attempt
                .selectorBudget
                .as_ref()
                .unwrap()
                .reservationId
                .starts_with("selector:")
    }));
    assert!(selected.iter().any(|view| {
        matches!(view.call.owner, GatewayCallOwner::Workflow(_))
            && view
                .attempt
                .selectorBudget
                .as_ref()
                .unwrap()
                .reservationId
                .starts_with("selector:")
    }));
    assert_eq!(
        host.store
            .journal(&session, &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        0
    );
    host.stop().await;
}

#[tokio::test]
async fn invalidSelectorReplyIsPaidOnceAndSurvivesRecoveryWithoutToolOrResampling() {
    let (_dir, host, evidence, session) =
        setupSelector(r#"{"candidateId":"absent"}"#, 2, 160).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "invalid-selector",
            serde_json::from_value(json!({"input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let event = Candidates::pending(&host, &session, 0).await;
    assert_eq!(event.payload["errorCode"], "model.selectorInvalid");
    let budget = host
        .store
        .journal(&session, &run.id)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(
        (budget.turns, budget.ownTokens, budget.reservedTokens),
        (1, 4, 128)
    );
    let selector = usage(&host)
        .await
        .items
        .into_iter()
        .find(|entry| entry.call.consumer.ends_with(".select"))
        .unwrap();
    let receipt = host
        .store
        .gatewayResponse(&selector.attempt.attemptId)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(selector.attempt.state, GatewayAttemptState::Settled);
    host.store.acceptGatewayResponse(&receipt).await.unwrap();
    assert_eq!(
        host.store
            .journal(&session, &run.id)
            .budgetState()
            .await
            .unwrap()
            .ownTokens,
        4
    );
    let config = host.config.clone();
    host.stop().await;
    drop(host);
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    let request=serde_json::from_value(json!({"attemptId":event.payload["attemptId"],"resultDigest":event.payload["resultDigest"]})).unwrap();
    host.recoverRunCandidates(
        &ArmillaryHost::Caller::LocalOwner,
        &session,
        &run.id,
        "retry-selector",
        &request,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        host.run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Running
    );
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        2
    );
    let messages = host
        .store
        .journal(&session, &run.id)
        .messages()
        .await
        .unwrap();
    assert!(
        messages
            .iter()
            .all(|message| message.role != "assistant" && message.role != "tool")
    );
    let budget = host
        .store
        .journal(&session, &run.id)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(
        (budget.turns, budget.ownTokens, budget.reservedTokens),
        (1, 4, 128)
    );
    host.stop().await;
}

async fn pendingSelector(host: &Host, evidence: &Evidence) -> GatewayAttemptView {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(value) = usage(host).await.items.into_iter().find(|view| {
                view.call.consumer.ends_with(".select")
                    && matches!(
                        view.attempt.state,
                        GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
                    )
            }) {
                // The durable send marker precedes driver entry. A lost-response
                // scenario must actually enter the fixture before stopping the Host.
                if evidence
                    .calls
                    .lock()
                    .await
                    .iter()
                    .any(|call| call["kind"] == "infer" && call["model"] == "judge")
                {
                    return value;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
fn lateResponse(
    attempt: &GatewayAttempt,
    tokens: u64,
) -> ArmillaryCore::Gateway::Ledger::AcceptedResponse {
    let payload = json!({"result":{"kind":"message","message":textMessage("assistant",r#"{"candidateId":"chosen"}"#)},"outputTokens":tokens});
    ArmillaryCore::Gateway::Ledger::AcceptedResponse {
        settlement: GatewaySettlement {
            operationId: format!("late:{}", attempt.attemptId),
            attemptId: attempt.attemptId.clone(),
            state: "settled".into(),
            dispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            usage: GatewayUsage {
                quantities: vec![],
                raw: None,
            },
            costs: vec![],
            resultDigest: Some(ArmillaryCore::Gateway::Ledger::responseDigest(&payload).unwrap()),
            errorCode: None,
            settledAtUnixMs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        },
        payload,
    }
}
#[tokio::test]
async fn lostSelectorResponseKeepsItsHoldAndLateReceiptRecoversWithoutResending() {
    let (_dir, host, evidence, session) = setupSelector("pending", 2, 160).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "lost-selector",
            serde_json::from_value(json!({"input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let selected = pendingSelector(&host, &evidence).await;
    let parent = selected.attempt.selectorBudget.as_ref().unwrap().clone();
    let config = host.config.clone();
    host.stop().await;
    drop(host);
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    assert_eq!(
        host.store
            .gatewayAttempt(&selected.attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Uncertain
    );
    let journal = host.store.journal(&session, &run.id);
    assert_eq!(journal.budgetState().await.unwrap().reservedTokens, 144);
    let request = RunCandidateRecoveryRequest {
        attemptId: parent.candidateAttemptId.clone(),
        resultDigest: parent.resultDigest.clone(),
    };
    host.recoverRunCandidates(
        &ArmillaryHost::Caller::LocalOwner,
        &session,
        &run.id,
        "reconcile-wait",
        &request,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        2
    );
    assert!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "tool")
    );
    // Reject an over-budget receipt atomically: neither evidence nor a choice leaks.
    assert!(
        host.store
            .acceptGatewayResponse(&lateResponse(&selected.attempt, 17))
            .await
            .is_err()
    );
    assert!(
        host.store
            .gatewayResponse(&selected.attempt.attemptId)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(journal.budgetState().await.unwrap().reservedTokens, 144);
    evidence
        .selectorUnblocked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let receipt = lateResponse(&selected.attempt, 4);
    host.store.acceptGatewayResponse(&receipt).await.unwrap();
    host.store.acceptGatewayResponse(&receipt).await.unwrap();
    wait(&host, &session, &run.id, false).await;
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(
        (budget.turns, budget.ownTokens, budget.reservedTokens),
        (2, 24, 0)
    );
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        4,
        "first selector was not resent"
    );
    host.stop().await;
}

#[tokio::test]
async fn cancelledChildLateSelectorCostRefundsTheSealedParentHoldOnce() {
    let (_dir, host, evidence, session) = setupSelector("pending", 2, 512).await;
    let (parent, _) = host
        .store
        .acceptRun(
            &session,
            "parent-owner",
            &serde_json::from_value(json!({"input":"Delegate."})).unwrap(),
        )
        .await
        .unwrap();
    let root = host.store.journal(&session, &parent.id);
    root.transition(RunState::Running, None).await.unwrap();
    let child = host.store.acceptAgent(&session, "cancelled-selector",&serde_json::from_value(json!({"agent":"helper","input":"Read.","origin":{"kind":"run","runId":parent.id},"contextMode":"empty","mode":"background","budget":{"maxTurns":2,"maxOutputTokens":128,"maxTokensPerTurn":64,"timeoutSeconds":30}})).unwrap()).await.unwrap();
    let selected = pendingSelector(&host, &evidence).await;
    host.stopAgent(
        &ArmillaryHost::Caller::LocalOwner,
        &session,
        &child.agentId,
        "cancel",
    )
    .await
    .unwrap();
    let done = host
        .waitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(done.state, AgentExecutionState::Cancelled);
    assert_eq!(root.budgetState().await.unwrap().delegatedTokens, 80);
    let receipt = lateResponse(&selected.attempt, 4);
    host.store.acceptGatewayResponse(&receipt).await.unwrap();
    host.store.acceptGatewayResponse(&receipt).await.unwrap();
    let done = host
        .agentExecution(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
        )
        .await
        .unwrap();
    assert_eq!(done.state, AgentExecutionState::Cancelled);
    assert_eq!((done.usage.ownTokens, done.usage.reservedTokens), (4, 64));
    assert_eq!(root.budgetState().await.unwrap().delegatedTokens, 68);
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        2
    );
    let messages = host
        .agentTranscript(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(messages).to_string().contains("selected source"));
    root.transition(RunState::Completed, None).await.unwrap();
    host.stop().await;
}

#[tokio::test]
async fn selectorAdmissionRejectsChangedDigestParentTargetAndReusedHold() {
    use ArmillaryCore::Gateway::Ledger::{Admission, ExecutionReservation};
    let (_dir, host, evidence, session) = setupSelector("pending", 2, 160).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "binding-proof",
            serde_json::from_value(json!({"input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let selected = pendingSelector(&host, &evidence).await;
    let original = host
        .store
        .gatewayCall(&selected.attempt.callId)
        .await
        .unwrap()
        .spec;
    let reference = selected.attempt.selectorBudget.as_ref().unwrap();
    let count = usage(&host).await.items.len();
    for variant in ["digest", "parent", "target", "reused"] {
        let mut spec = original.clone();
        spec.intent.callId = format!("forged-selector-{variant}");
        let mut decision = selected.attempt.decision.clone();
        decision.callId = spec.intent.callId.clone();
        decision.attemptId = format!("{}:1", spec.intent.callId);
        if variant == "target" {
            decision.target = host
                .store
                .gatewayAttempt(&reference.candidateAttemptId)
                .await
                .unwrap()
                .decision
                .target;
            // Retain the accepted route and forge only the candidate in the proposed decision.
        }
        host.store.acceptGatewayCall(&spec).await.unwrap();
        let result = host
            .store
            .prepareGatewayAttempt(&Admission {
                decision,
                effectiveRequestDigest: selected.attempt.effectiveRequestDigest.clone(),
                estimates: vec![],
                bound: None,
                execution: Some(ExecutionReservation::Selector {
                    id: reference.reservationId.clone(),
                    candidateAttempt: if variant == "parent" {
                        selected.attempt.attemptId.clone()
                    } else {
                        reference.candidateAttemptId.clone()
                    },
                    resultDigest: if variant == "digest" {
                        "f".repeat(64)
                    } else {
                        reference.resultDigest.clone()
                    },
                }),
            })
            .await;
        assert!(result.is_err(), "{variant}");
        assert_eq!(usage(&host).await.items.len(), count);
        assert_eq!(
            host.store
                .journal(&session, &run.id)
                .budgetState()
                .await
                .unwrap()
                .reservedTokens,
            144
        );
    }
    host.stop().await;
}
