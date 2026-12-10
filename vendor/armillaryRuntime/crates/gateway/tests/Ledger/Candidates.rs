use super::*;
use ArmillaryCore::ModelOutcome;

async fn fixture(
    policy: Value,
) -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    SamplingReservation,
    ModelOutcome,
) {
    let (dir, store, mut route) = setup("priority", false).await;
    // A binding names only published prompts.
    if let Some(prompt) = policy.get("prompt") {
        store
            .publishConfig(
                "prompts",
                0,
                json!({"id":prompt["id"],"revision":prompt["revision"],"content":"Choose a candidate.","variables":[]}),
            )
            .await
            .unwrap();
    }
    for target in &mut route.targets {
        let GatewayFrozenTarget::Model(target) = target else {
            unreachable!()
        };
        target.model.binding.revision = 2;
        target.model.binding.recipe = Some(
            serde_json::from_value(
                json!({"version":"1","profile":"candidates","candidateSelection":policy}),
            )
            .unwrap(),
        );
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
        .publishGatewayConfiguration(&publish("candidate-route", "routes", json!(route.route)))
        .await
        .unwrap();
    let run = run(&store).await;
    let attempt = prepare(
        &store,
        &runSpec(&route, &run, "candidates"),
        None,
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
    let outcome = ModelOutcome {
        result: ModelInferenceResult::Candidates(ModelCandidatesResult {
            kind: "candidates".into(),
            id: "candidate-set".into(),
            // Deliberately out of order: policy refers to the native index, not position.
            candidates: [1, 0]
                .into_iter()
                .map(|index| ModelCandidate {
                    id: format!("branch-{index}"),
                    index,
                    message: textMessage("assistant", format!("branch {index}")),
                })
                .collect(),
        }),
        outputTokens: 14,
    };
    store
        .acceptGatewayResponse(&response(&attempt, outcome.receipt(), Some("14")))
        .await
        .unwrap();
    let sample = SamplingReservation {
        id: attempt
            .executionBudget
            .as_ref()
            .unwrap()
            .reservationId
            .clone(),
        tokens: 60,
    };
    (dir, store, attempt, sample, outcome)
}

async fn owner(store: &Store, attempt: &GatewayAttempt) -> DispatchAuthority {
    DispatchAuthority {
        owner: store
            .gatewayCall(&attempt.callId)
            .await
            .unwrap()
            .spec
            .intent
            .owner,
        fence: None,
    }
}

#[tokio::test]
async fn onlyADurableChosenBranchCanCommitAndAllCandidateTokensAreCharged() {
    let (_dir, store, attempt, sample, outcome) = fixture(json!({"kind":"index","index":1})).await;
    let authority = owner(&store, &attempt).await;
    let GatewayCallOwner::Run(owner) = &authority.owner else {
        unreachable!()
    };
    let journal = store.journal(&owner.sessionId, &owner.runId);
    let ModelInferenceResult::Candidates(result) = &outcome.result else {
        unreachable!()
    };
    let selected = ModelOutput {
        message: result.candidates[0].message.clone(),
        outputTokens: 14,
    };
    assert_eq!(
        journal
            .commitSampling(&sample, &selected)
            .await
            .unwrap_err()
            .code,
        "model.selectionRequired"
    );
    let pending = store
        .acceptCandidateSelection(&attempt.attemptId, &authority)
        .await
        .unwrap();
    assert!(pending.candidateId.is_none());
    assert_eq!(
        store
            .chooseCandidate(
                &attempt.attemptId,
                &pending.resultDigest,
                "branch-0",
                &authority
            )
            .await
            .unwrap_err()
            .code,
        "model.selectionConflict"
    );
    assert_eq!(
        store
            .chooseCandidate(&attempt.attemptId, &"f".repeat(64), "branch-1", &authority)
            .await
            .unwrap_err()
            .code,
        "model.selectionConflict"
    );
    let saved = store
        .chooseCandidate(
            &attempt.attemptId,
            &pending.resultDigest,
            "branch-1",
            &authority,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .chooseCandidate(
                &attempt.attemptId,
                &pending.resultDigest,
                "branch-1",
                &authority
            )
            .await
            .unwrap(),
        saved
    );
    let wrong = ModelOutput {
        message: result.candidates[1].message.clone(),
        outputTokens: 14,
    };
    assert_eq!(
        journal
            .commitSampling(&sample, &wrong)
            .await
            .unwrap_err()
            .code,
        "model.selectionConflict"
    );
    let discounted = ModelOutput {
        message: selected.message.clone(),
        outputTokens: 7,
    };
    assert_eq!(
        journal
            .commitSampling(&sample, &discounted)
            .await
            .unwrap_err()
            .code,
        "model.selectionConflict"
    );
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 60);
    assert!(
        !journal
            .messages()
            .await
            .unwrap()
            .iter()
            .any(|message| message.role == "assistant")
    );
    journal.commitSampling(&sample, &selected).await.unwrap();
    journal.commitSampling(&sample, &selected).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 14);
    let messages = journal.messages().await.unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == "assistant")
            .count(),
        1
    );
    assert!(
        messages
            .iter()
            .any(|message| message.blocks == selected.message.blocks)
    );
    assert!(
        !messages
            .iter()
            .any(|message| message.blocks == wrong.message.blocks)
    );
    assert_eq!(
        store
            .gatewayResponse(&attempt.attemptId)
            .await
            .unwrap()
            .unwrap()
            .payload,
        outcome.receipt()
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
}

#[tokio::test]
async fn pendingAndSelectedResultsSurviveReopenWithoutRedispatchOrFirstCandidateFallback() {
    let (dir, store, attempt, sample, outcome) = fixture(json!({"kind":"manual"})).await;
    let authority = owner(&store, &attempt).await;
    let pending = store
        .acceptCandidateSelection(&attempt.attemptId, &authority)
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recoverGatewayAttempts(1200).await.unwrap();
    assert_eq!(
        store
            .candidateSelection(&attempt.attemptId, &authority)
            .await
            .unwrap(),
        pending
    );
    assert!(
        !store
            .dispatchGatewayAttempt(&attempt.attemptId, 1300)
            .await
            .unwrap()
    );
    assert_eq!(
        pending.output(&outcome).unwrap_err().code,
        "model.selectionRequired"
    );
    let selected = store
        .chooseCandidate(
            &attempt.attemptId,
            &pending.resultDigest,
            "branch-0",
            &authority,
        )
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        store
            .acceptCandidateSelection(&attempt.attemptId, &authority)
            .await
            .unwrap(),
        selected
    );
    let GatewayCallOwner::Run(owner) = &authority.owner else {
        unreachable!()
    };
    store
        .journal(&owner.sessionId, &owner.runId)
        .commitSampling(&sample, &selected.output(&outcome).unwrap())
        .await
        .unwrap();
    assert_eq!(
        store
            .gatewayResponse(&attempt.attemptId)
            .await
            .unwrap()
            .unwrap()
            .payload,
        outcome.receipt()
    );
}

#[tokio::test]
async fn concurrentManualChoicesHaveOneWinnerAndForeignOrCancelledOwnersCannotChoose() {
    let (dir, store, attempt, _sample, _) = fixture(json!({"kind":"manual"})).await;
    let authority = owner(&store, &attempt).await;
    let pending = store
        .acceptCandidateSelection(&attempt.attemptId, &authority)
        .await
        .unwrap();
    let mut foreign = authority.clone();
    let GatewayCallOwner::Run(owner) = &mut foreign.owner else {
        unreachable!()
    };
    owner.runId = "foreign".into();
    assert_eq!(
        store
            .chooseCandidate(
                &attempt.attemptId,
                &pending.resultDigest,
                "branch-0",
                &foreign
            )
            .await
            .unwrap_err()
            .code,
        "gateway.owner"
    );
    let other = Store::open(dir.path()).await.unwrap();
    let (first, second) = tokio::join!(
        store.chooseCandidate(
            &attempt.attemptId,
            &pending.resultDigest,
            "branch-0",
            &authority
        ),
        other.chooseCandidate(
            &attempt.attemptId,
            &pending.resultDigest,
            "branch-1",
            &authority
        )
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    assert_eq!(
        first.err().or(second.err()).unwrap().code,
        "model.selectionConflict"
    );
    let GatewayCallOwner::Run(owner) = &authority.owner else {
        unreachable!()
    };
    store
        .journal(&owner.sessionId, &owner.runId)
        .transition(RunState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        store
            .chooseCandidate(
                &attempt.attemptId,
                &pending.resultDigest,
                "branch-0",
                &authority
            )
            .await
            .unwrap_err()
            .code,
        "gateway.owner"
    );
}

#[tokio::test]
async fn selectorPolicyCannotBeDowngradedToAnUnverifiedManualDecision() {
    let (_dir, store, attempt, _, _) = fixture(json!({"kind":"model","binding":{"id":"selector","revision":1},"prompt":{"id":"select","revision":1}})).await;
    let authority = owner(&store, &attempt).await;
    let pending = store
        .acceptCandidateSelection(&attempt.attemptId, &authority)
        .await
        .unwrap();
    assert_eq!(
        store
            .chooseCandidate(
                &attempt.attemptId,
                &pending.resultDigest,
                "branch-0",
                &authority
            )
            .await
            .unwrap_err()
            .code,
        "model.selectorEvidenceRequired"
    );
    assert!(
        store
            .candidateSelection(&attempt.attemptId, &authority)
            .await
            .unwrap()
            .candidateId
            .is_none()
    );
}

#[tokio::test]
async fn responseAcceptanceAtomicallyPublishesPendingSelectionAndRecoveryAnchor() {
    let (dir, store, attempt, _, _) = fixture(json!({"kind":"manual"})).await;
    let authority = owner(&store, &attempt).await;
    let GatewayCallOwner::Run(owner) = &authority.owner else {
        unreachable!()
    };
    // No accept_candidate_selection call: simulate a crash immediately after receipt acceptance.
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    let pending = store
        .modelCandidateSelections(&owner.sessionId, 0)
        .await
        .unwrap();
    assert_eq!(pending.items.len(), 1);
    assert_eq!(pending.items[0].attemptId, attempt.attemptId);
    assert!(pending.items[0].candidateId.is_none());
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    let anchors: i64 =
        sqlx::query_scalar("SELECT count(*) FROM ModelCandidateRunAnchors WHERE AttemptId=?")
            .bind(&attempt.attemptId)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(anchors, 1);
    pool.close().await;
    let events = store.events(&owner.sessionId, 0, 256).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "extension.model.selectionRequired")
            .count(),
        1
    );
}
