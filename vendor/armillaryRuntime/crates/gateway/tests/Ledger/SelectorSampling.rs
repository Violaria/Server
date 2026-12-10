use super::*;

#[tokio::test]
async fn recoveryRefundsUnsentGenerationAndSelectorOnceButKeepsUnknownPair() {
    let (dir, store, route) = setup("priority", false).await;
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.budget.maxOutputTokens = 200;
    let mut judge = snapshot.binding.clone();
    judge.id = "judge".into();
    judge.maxOutputTokens = 40;
    judge.recipe = Some(serde_json::from_value(json!({"version":"1","profile":"agent"})).unwrap());
    snapshot.binding.recipe = Some(serde_json::from_value(json!({"version":"1","profile":"candidates","candidateSelection":{"kind":"model","binding":{"id":"judge","revision":1},"prompt":{"id":"judge","revision":1}}})).unwrap());
    let content = "Select one candidate.";
    snapshot.modelSelectors = Some(std::collections::BTreeMap::from([("model@1".into(), ModelSelectorSnapshot {
        sourceBinding: VersionRef {id:"model".into(), revision:1},
        model: ResolvedModel {binding:judge, instance:snapshot.instance.clone()},
        prompt: serde_json::from_value(json!({"reference":{"id":"judge","revision":1},"content":content,"variables":{},"sha256":ArmillaryCore::digest(content.as_bytes())})).unwrap(),
    })]));
    snapshot.agentDefinitions = None;
    snapshot.recipe.agents = None;
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let mut attempts = vec![];
    for (id, sent) in [("pair-unsent", false), ("pair-sent", true)] {
        let parent = journal
            .reserveSampling(SamplingKind::Main, 60)
            .await
            .unwrap();
        let selector = journal.selectorSampling(&parent).await.unwrap();
        let attempt = prepare(
            &store,
            &runSpec(&route, &run, id),
            None,
            Some(journal.inferenceReservation(&parent).await.unwrap()),
        )
        .await
        .unwrap();
        if sent {
            store
                .dispatchGatewayAttempt(&attempt.attemptId, 1050)
                .await
                .unwrap();
        }
        attempts.push((attempt, selector));
    }
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 200);
    store.recover().await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 100);
    assert_eq!(
        store
            .gatewayAttempt(&attempts[0].0.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Cancelled
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempts[1].0.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Uncertain
    );
    let pool = database(dir.path()).await;
    for (index, expected) in [(0, 1_i64), (1, 0)] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT Released FROM ModelSelectorSamples WHERE Id=?")
                .bind(&attempts[index].1.id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            expected
        );
    }
    pool.close().await;
    assert_eq!(store.recoverGatewayAttempts(2000).await.unwrap(), 0);
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 100);
}
