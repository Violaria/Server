use super::candidates::{assertSelected, pending, setup, setupBudget};
use super::*;
use armillaryCore::Journal;

fn choice(event: &Event) -> ModelCandidateDecision {
    ModelCandidateDecision {
        resultDigest: event.payload["resultDigest"].as_str().unwrap().into(),
        candidateId: "chosen".into(),
    }
}
fn recovery(event: &Event) -> RunCandidateRecoveryRequest {
    RunCandidateRecoveryRequest {
        resultDigest: choice(event).resultDigest,
        attemptId: event.payload["attemptId"].as_str().unwrap().into(),
    }
}
async fn choose(host: &Host, session: &str, event: &Event) -> ModelSelectionSummary {
    host.decideModelCandidate(
        &armillaryHost::Caller::LocalOwner,
        session,
        event.payload["attemptId"].as_str().unwrap(),
        &choice(event),
    )
    .await
    .unwrap()
}
async fn reopened(host: Arc<Host>, evidence: &Arc<Evidence>) -> Arc<Host> {
    let config = host.config.clone();
    host.stop().await;
    drop(host);
    let host = Host::open(config, extensions(evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(armillaryCore::native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    host
}
async fn running(host: &Host, run: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = host
                .run(&armillaryHost::Caller::LocalOwner, run)
                .await
                .unwrap();
            if run.state == RunState::Running {
                break;
            }
            assert_eq!(run.state, RunState::Queued, "{run:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn publicCandidateApiIsScopedNeutralAndReplaysAfterCompletion() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"manual"})).await;
    let run = host
        .startRun(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "api",
            serde_json::from_value(json!({"input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let first = pending(&host, &session, 0).await;
    let attempt = first.payload["attemptId"].as_str().unwrap();
    let list = host
        .modelCandidateSelections(&armillaryHost::Caller::LocalOwner, &session, 0)
        .await
        .unwrap();
    assert_eq!(list.items.len(), 1);
    assert!(list.nextSequence.is_none());
    assert!(
        host.modelCandidateSelections(
            &armillaryHost::Caller::LocalOwner,
            &session,
            list.items[0].sequence
        )
        .await
        .unwrap()
        .items
        .is_empty()
    );
    let detail = host
        .modelCandidateDetail(&armillaryHost::Caller::LocalOwner, &session, attempt)
        .await
        .unwrap();
    assert_eq!(detail.candidates.len(), 2);
    assert_eq!(detail.outputTokens, 8);
    assert!(!json!(detail).to_string().contains("opaque-test-signature"));
    assert!(!json!(detail).to_string().contains("native"));
    let foreign = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        host.modelCandidateSelections(&armillaryHost::Caller::LocalOwner, &foreign.id, 0)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(
        host.modelCandidateDetail(&armillaryHost::Caller::LocalOwner, &foreign.id, attempt)
            .await
            .unwrap_err()
            .code,
        "model.selectionNotFound"
    );
    assert_eq!(
        host.decideModelCandidate(
            &armillaryHost::Caller::LocalOwner,
            &foreign.id,
            attempt,
            &choice(&first)
        )
        .await
        .unwrap_err()
        .code,
        "model.selectionNotFound"
    );
    let mut wrong = choice(&first);
    wrong.resultDigest = "f".repeat(64);
    assert_eq!(
        host.decideModelCandidate(
            &armillaryHost::Caller::LocalOwner,
            &session,
            attempt,
            &wrong
        )
        .await
        .unwrap_err()
        .code,
        "model.selectionConflict"
    );
    let accepted = choose(&host, &session, &first).await;
    let second = pending(&host, &session, first.sequence.parse().unwrap()).await;
    choose(&host, &session, &second).await;
    wait(&host, &session, &run.id, false).await;
    assert_eq!(choose(&host, &session, &first).await, accepted);
    let host = reopened(host, &evidence).await;
    assert_eq!(choose(&host, &session, &first).await, accepted);
    wrong = choice(&first);
    wrong.candidateId = "reject".into();
    assert_eq!(
        host.decideModelCandidate(
            &armillaryHost::Caller::LocalOwner,
            &session,
            attempt,
            &wrong
        )
        .await
        .unwrap_err()
        .code,
        "model.selectionConflict"
    );
    assertSelected(&host, &session, &run.id, &evidence).await;
    host.stop().await;
}

#[tokio::test]
async fn mainRecoveryReusesFinalReservedTurnWithoutRepeatingPreviousToolsOrRefillingBudget() {
    let (_dir, host, evidence, session) = setupBudget(json!({"kind":"manual"}), 2, 128).await;
    let run = host
        .startRun(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "bounded",
            serde_json::from_value(json!({"input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let first = pending(&host, &session, 0).await;
    choose(&host, &session, &first).await;
    let second = pending(&host, &session, first.sequence.parse().unwrap()).await;
    let budget = host
        .store
        .journal(&session, &run.id)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(budget.turns, 2);
    assert_eq!(budget.remainingTokens(), 0);
    let before = host
        .store
        .journal(&session, &run.id)
        .messages()
        .await
        .unwrap();
    let host = reopened(host, &evidence).await;
    let request = recovery(&second);
    assert_eq!(
        host.run(&armillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    assert!(
        host.decideModelCandidate(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &request.attemptId,
            &choice(&second)
        )
        .await
        .is_err()
    );
    let accepted = host
        .recoverRunCandidates(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &run.id,
            "recover-final",
            &request,
        )
        .await
        .unwrap();
    assert_eq!(accepted.id, run.id);
    assert_eq!(
        host.recoverRunCandidates(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &run.id,
            "recover-final",
            &request
        )
        .await
        .unwrap(),
        accepted
    );
    running(&host, &run.id).await;
    let resumed = host
        .store
        .journal(&session, &run.id)
        .budgetState()
        .await
        .unwrap();
    assert_eq!(resumed.turns, budget.turns);
    assert_eq!(resumed.deadlineAt, budget.deadlineAt);
    assert_eq!(resumed.chargedTokens(), budget.chargedTokens());
    choose(&host, &session, &second).await;
    wait(&host, &session, &run.id, false).await;
    assertSelected(&host, &session, &run.id, &evidence).await;
    let after = host
        .store
        .journal(&session, &run.id)
        .messages()
        .await
        .unwrap();
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(
        host.recoverRunCandidates(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &run.id,
            "recover-final",
            &request
        )
        .await
        .unwrap(),
        accepted
    );
    let mut changed = request.clone();
    changed.resultDigest = "f".repeat(64);
    assert_eq!(
        host.recoverRunCandidates(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &run.id,
            "recover-final",
            &changed
        )
        .await
        .unwrap_err()
        .code,
        "idempotency.conflict"
    );
    host.stop().await;
}

#[tokio::test]
async fn mainRecoveryRejectsContextDriftLaterRunsExpiryAndForeignReceipts() {
    for condition in ["context", "later", "expired", "digest", "cancelled"] {
        let (dir, host, evidence, session) = setup(json!({"kind":"manual"})).await;
        let run = host
            .startRun(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "pending",
                serde_json::from_value(json!({"input":"Read."})).unwrap(),
            )
            .await
            .unwrap();
        let first = pending(&host, &session, 0).await;
        let host = reopened(host, &evidence).await;
        let mut request = recovery(&first);
        match condition {
            "context" => host
                .store
                .journal(&session, &run.id)
                .appendMessage(&textMessage("user", "new input"))
                .await
                .unwrap(),
            "later" => {
                host.store
                    .acceptRun(
                        &session,
                        "later",
                        &serde_json::from_value(json!({"input":"new turn","attemptOf":run.id}))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "expired" => {
                let pool = sqlx::SqlitePool::connect_with(
                    sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(dir.path().join("data/armillarium.sqlite3")),
                )
                .await
                .unwrap();
                sqlx::query("UPDATE agentBudgetAccounts SET deadlineAt='2000-01-01T00:00:00Z'")
                    .execute(&pool)
                    .await
                    .unwrap();
                pool.close().await;
            }
            "cancelled" => {
                host.store.requestSessionRunCancel(&session).await.unwrap();
            }
            _ => request.resultDigest = "f".repeat(64),
        }
        assert!(
            host.recoverRunCandidates(
                &armillaryHost::Caller::LocalOwner,
                &session,
                &run.id,
                "invalid-recovery",
                &request
            )
            .await
            .is_err(),
            "{condition}"
        );
        assert_eq!(
            evidence
                .calls
                .lock()
                .await
                .iter()
                .filter(|call| call["kind"] == "infer")
                .count(),
            1
        );
        host.stop().await;
    }
}
