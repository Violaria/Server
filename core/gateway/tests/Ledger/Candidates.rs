use super::*;
use ArmillaryServerPorts::ModelOutcome;

async fn Fixture(
    Policy: Value,
) -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    SamplingReservation,
    ModelOutcome,
) {
    let (Dir, Store, mut Route) = Setup("Priority", false).await;
    // A binding names only published prompts.
    if let Some(Prompt) = Policy.get("Prompt") {
        Store
            .PublishConfig(
                "Prompts",
                0,
                json!({"Id":Prompt["Id"],"Revision":1,"Content":"Choose a candidate.","Variables":[]}),
            )
            .await
            .unwrap();
    }
    // A binding names only published selector bindings.
    if let Some(Selector) = Policy.get("Binding") {
        let GatewayFrozenTarget::Model(Target) = &Route.Targets[0] else {
            unreachable!()
        };
        let mut Binding = json!(Target.Model.Binding);
        Binding["Id"] = Selector["Id"].clone();
        Store.PublishConfig("Bindings", 0, Binding).await.unwrap();
    }
    for Target in &mut Route.Targets {
        let GatewayFrozenTarget::Model(Target) = Target else {
            unreachable!()
        };
        Target.Model.Binding.Revision = 2;
        Target.Model.Binding.Recipe = Some(
            serde_json::from_value(
                json!({"Version":"1","Profile":"Candidates","CandidateSelection":Policy}),
            )
            .unwrap(),
        );
        Store
            .PublishConfig("Bindings", 1, json!(Target.Model.Binding))
            .await
            .unwrap();
    }
    Route.Route.Revision = 2;
    Store
        .PublishGatewayConfiguration(&Publish("candidate-route", "Routes", json!(Route.Route)))
        .await
        .unwrap();
    let Run = Run(&Store).await;
    let Attempt = Prepare(
        &Store,
        &RunSpec(&Route, &Run, "Candidates"),
        None,
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Outcome = ModelOutcome {
        Result: ModelInferenceResult::Candidates(ModelCandidatesResult {
            Kind: "Candidates".into(),
            Id: "candidate-set".into(),
            // Deliberately out of order: policy refers to the native index, not position.
            Candidates: [1, 0]
                .into_iter()
                .map(|Index| ModelCandidate {
                    Id: format!("branch-{Index}"),
                    Index,
                    Message: TextMessage("Assistant", format!("branch {Index}")),
                })
                .collect(),
        }),
        OutputTokens: 14,
    };
    Store
        .AcceptGatewayResponse(&Response(&Attempt, Outcome.Receipt(), Some("14")))
        .await
        .unwrap();
    let Sample = SamplingReservation {
        Id: Attempt
            .ExecutionBudget
            .as_ref()
            .unwrap()
            .ReservationId
            .clone(),
        Tokens: 60,
    };
    (Dir, Store, Attempt, Sample, Outcome)
}

async fn Owner(Store: &Store, Attempt: &GatewayAttempt) -> DispatchAuthority {
    DispatchAuthority {
        Owner: Store
            .GatewayCall(&Attempt.CallId)
            .await
            .unwrap()
            .Spec
            .Intent
            .Owner,
        Fence: None,
    }
}

#[tokio::test]
async fn OnlyADurableChosenBranchCanCommitAndAllCandidateTokensAreCharged() {
    let (_Dir, Store, Attempt, Sample, Outcome) = Fixture(json!({"Kind":"Index","Index":1})).await;
    let Authority = Owner(&Store, &Attempt).await;
    let GatewayCallOwner::Run(Owner) = &Authority.Owner else {
        unreachable!()
    };
    let Journal = Store.Journal(&Owner.SessionId, &Owner.RunId);
    let ModelInferenceResult::Candidates(Result) = &Outcome.Result else {
        unreachable!()
    };
    let Selected = ModelOutput {
        Message: Result.Candidates[0].Message.clone(),
        OutputTokens: 14,
    };
    assert_eq!(
        Journal
            .CommitSampling(&Sample, &Selected)
            .await
            .unwrap_err()
            .Code,
        "Model.SelectionRequired"
    );
    let Pending = Store
        .AcceptCandidateSelection(&Attempt.AttemptId, &Authority)
        .await
        .unwrap();
    assert!(Pending.CandidateId.is_none());
    assert_eq!(
        Store
            .ChooseCandidate(
                &Attempt.AttemptId,
                &Pending.ResultDigest,
                "branch-0",
                &Authority
            )
            .await
            .unwrap_err()
            .Code,
        "Model.SelectionConflict"
    );
    assert_eq!(
        Store
            .ChooseCandidate(&Attempt.AttemptId, &"f".repeat(64), "branch-1", &Authority)
            .await
            .unwrap_err()
            .Code,
        "Model.SelectionConflict"
    );
    let Saved = Store
        .ChooseCandidate(
            &Attempt.AttemptId,
            &Pending.ResultDigest,
            "branch-1",
            &Authority,
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .ChooseCandidate(
                &Attempt.AttemptId,
                &Pending.ResultDigest,
                "branch-1",
                &Authority
            )
            .await
            .unwrap(),
        Saved
    );
    let Wrong = ModelOutput {
        Message: Result.Candidates[1].Message.clone(),
        OutputTokens: 14,
    };
    assert_eq!(
        Journal
            .CommitSampling(&Sample, &Wrong)
            .await
            .unwrap_err()
            .Code,
        "Model.SelectionConflict"
    );
    let Discounted = ModelOutput {
        Message: Selected.Message.clone(),
        OutputTokens: 7,
    };
    assert_eq!(
        Journal
            .CommitSampling(&Sample, &Discounted)
            .await
            .unwrap_err()
            .Code,
        "Model.SelectionConflict"
    );
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 60);
    assert!(
        !Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .any(|Message| Message.Role == "Assistant")
    );
    Journal.CommitSampling(&Sample, &Selected).await.unwrap();
    Journal.CommitSampling(&Sample, &Selected).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 14);
    let Messages = Journal.Messages().await.unwrap();
    assert_eq!(
        Messages
            .iter()
            .filter(|Message| Message.Role == "Assistant")
            .count(),
        1
    );
    assert!(
        Messages
            .iter()
            .any(|Message| Message.Blocks == Selected.Message.Blocks)
    );
    assert!(
        !Messages
            .iter()
            .any(|Message| Message.Blocks == Wrong.Message.Blocks)
    );
    assert_eq!(
        Store
            .GatewayResponse(&Attempt.AttemptId)
            .await
            .unwrap()
            .unwrap()
            .Payload,
        Outcome.Receipt()
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
}

#[tokio::test]
async fn PendingAndSelectedResultsSurviveReopenWithoutRedispatchOrFirstCandidateFallback() {
    let (Dir, Store, Attempt, Sample, Outcome) = Fixture(json!({"Kind":"Manual"})).await;
    let Authority = Owner(&Store, &Attempt).await;
    let Pending = Store
        .AcceptCandidateSelection(&Attempt.AttemptId, &Authority)
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.RecoverGatewayAttempts(1200).await.unwrap();
    assert_eq!(
        Store
            .CandidateSelection(&Attempt.AttemptId, &Authority)
            .await
            .unwrap(),
        Pending
    );
    assert!(
        !Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1300)
            .await
            .unwrap()
    );
    assert_eq!(
        Pending.Output(&Outcome).unwrap_err().Code,
        "Model.SelectionRequired"
    );
    let Selected = Store
        .ChooseCandidate(
            &Attempt.AttemptId,
            &Pending.ResultDigest,
            "branch-0",
            &Authority,
        )
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store
            .AcceptCandidateSelection(&Attempt.AttemptId, &Authority)
            .await
            .unwrap(),
        Selected
    );
    let GatewayCallOwner::Run(Owner) = &Authority.Owner else {
        unreachable!()
    };
    Store
        .Journal(&Owner.SessionId, &Owner.RunId)
        .CommitSampling(&Sample, &Selected.Output(&Outcome).unwrap())
        .await
        .unwrap();
    assert_eq!(
        Store
            .GatewayResponse(&Attempt.AttemptId)
            .await
            .unwrap()
            .unwrap()
            .Payload,
        Outcome.Receipt()
    );
}

#[tokio::test]
async fn ConcurrentManualChoicesHaveOneWinnerAndForeignOrCancelledOwnersCannotChoose() {
    let (Dir, Store, Attempt, _Sample, _) = Fixture(json!({"Kind":"Manual"})).await;
    let Authority = Owner(&Store, &Attempt).await;
    let Pending = Store
        .AcceptCandidateSelection(&Attempt.AttemptId, &Authority)
        .await
        .unwrap();
    let mut Foreign = Authority.clone();
    let GatewayCallOwner::Run(Owner) = &mut Foreign.Owner else {
        unreachable!()
    };
    Owner.RunId = "foreign".into();
    assert_eq!(
        Store
            .ChooseCandidate(
                &Attempt.AttemptId,
                &Pending.ResultDigest,
                "branch-0",
                &Foreign
            )
            .await
            .unwrap_err()
            .Code,
        "Gateway.Owner"
    );
    let Other = Store::Open(Dir.path()).await.unwrap();
    let (First, Second) = tokio::join!(
        Store.ChooseCandidate(
            &Attempt.AttemptId,
            &Pending.ResultDigest,
            "branch-0",
            &Authority
        ),
        Other.ChooseCandidate(
            &Attempt.AttemptId,
            &Pending.ResultDigest,
            "branch-1",
            &Authority
        )
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    assert_eq!(
        First.err().or(Second.err()).unwrap().Code,
        "Model.SelectionConflict"
    );
    let GatewayCallOwner::Run(Owner) = &Authority.Owner else {
        unreachable!()
    };
    Store
        .Journal(&Owner.SessionId, &Owner.RunId)
        .Transition(RunState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ChooseCandidate(
                &Attempt.AttemptId,
                &Pending.ResultDigest,
                "branch-0",
                &Authority
            )
            .await
            .unwrap_err()
            .Code,
        "Gateway.Owner"
    );
}

#[tokio::test]
async fn SelectorPolicyCannotBeDowngradedToAnUnverifiedManualDecision() {
    let (_Dir, Store, Attempt, _, _) =
        Fixture(json!({"Kind":"Model","Binding":{"Id":"selector"},"Prompt":{"Id":"Select"}})).await;
    let Authority = Owner(&Store, &Attempt).await;
    let Pending = Store
        .AcceptCandidateSelection(&Attempt.AttemptId, &Authority)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ChooseCandidate(
                &Attempt.AttemptId,
                &Pending.ResultDigest,
                "branch-0",
                &Authority
            )
            .await
            .unwrap_err()
            .Code,
        "Model.SelectorEvidenceRequired"
    );
    assert!(
        Store
            .CandidateSelection(&Attempt.AttemptId, &Authority)
            .await
            .unwrap()
            .CandidateId
            .is_none()
    );
}

#[tokio::test]
async fn ResponseAcceptanceAtomicallyPublishesPendingSelectionAndRecoveryAnchor() {
    let (Dir, Store, Attempt, _, _) = Fixture(json!({"Kind":"Manual"})).await;
    let Authority = Owner(&Store, &Attempt).await;
    let GatewayCallOwner::Run(Owner) = &Authority.Owner else {
        unreachable!()
    };
    // No accept_candidate_selection call: simulate a crash immediately after receipt acceptance.
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Pending = Store
        .ModelCandidateSelections(&Owner.SessionId, 0)
        .await
        .unwrap();
    assert_eq!(Pending.Items.len(), 1);
    assert_eq!(Pending.Items[0].AttemptId, Attempt.AttemptId);
    assert!(Pending.Items[0].CandidateId.is_none());
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    let Anchors: i64 =
        sqlx::query_scalar("SELECT count(*) FROM ModelCandidateRunAnchors WHERE AttemptId=?")
            .bind(&Attempt.AttemptId)
            .fetch_one(&Pool)
            .await
            .unwrap();
    assert_eq!(Anchors, 1);
    Pool.close().await;
    let Events = Store.Events(&Owner.SessionId, 0, 256).await.unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Extension.Model.SelectionRequired")
            .count(),
        1
    );
}
