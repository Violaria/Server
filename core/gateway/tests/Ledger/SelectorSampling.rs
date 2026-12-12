use super::*;

#[tokio::test]
async fn RecoveryRefundsUnsentGenerationAndSelectorOnceButKeepsUnknownPair() {
    let (Dir, Store, Route) = Setup("Priority", false).await;
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Budget.MaxOutputTokens = 200;
    let mut Judge = Snapshot.Binding.clone();
    Judge.Id = "judge".into();
    Judge.MaxOutputTokens = 40;
    Judge.Recipe = Some(serde_json::from_value(json!({"Version":"1","Profile":"Agent"})).unwrap());
    Snapshot.Binding.Recipe = Some(serde_json::from_value(json!({"Version":"1","Profile":"Candidates","CandidateSelection":{"Kind":"Model","Binding":{"Id":"judge","Revision":1},"Prompt":{"Id":"judge","Revision":1}}})).unwrap());
    let Content = "Select one candidate.";
    Snapshot.ModelSelectors = Some(std::collections::BTreeMap::from([("model@1".into(), ModelSelectorSnapshot {
        SourceBinding: VersionRef {Id:"model".into(), Revision:1},
        Model: ResolvedModel {Binding:Judge, Instance:Snapshot.Instance.clone()},
        Prompt: serde_json::from_value(json!({"Reference":{"Id":"judge","Revision":1},"Content":Content,"Variables":{},"Sha256":ArmillaryServerPorts::Digest(Content.as_bytes())})).unwrap(),
    })]));
    Snapshot.AgentDefinitions = None;
    Snapshot.Recipe.Agents = None;
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"Input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let mut Attempts = vec![];
    for (Id, Sent) in [("pair-unsent", false), ("pair-sent", true)] {
        let Parent = Journal
            .ReserveSampling(SamplingKind::Main, 60)
            .await
            .unwrap();
        let Selector = Journal.SelectorSampling(&Parent).await.unwrap();
        let Attempt = Prepare(
            &Store,
            &RunSpec(&Route, &Run, Id),
            None,
            Some(Journal.InferenceReservation(&Parent).await.unwrap()),
        )
        .await
        .unwrap();
        if Sent {
            Store
                .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
                .await
                .unwrap();
        }
        Attempts.push((Attempt, Selector));
    }
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 200);
    Store.Recover().await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 100);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempts[0].0.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempts[1].0.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Uncertain
    );
    let Pool = Database(Dir.path()).await;
    for (Index, Expected) in [(0, 1_i64), (1, 0)] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT Released FROM ModelSelectorSamples WHERE Id=?")
                .bind(&Attempts[Index].1.Id)
                .fetch_one(&Pool)
                .await
                .unwrap(),
            Expected
        );
    }
    Pool.close().await;
    assert_eq!(Store.RecoverGatewayAttempts(2000).await.unwrap(), 0);
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 100);
}
