use super::*;
use ArmillaryServerPorts::Gateway::Selection::*;

#[tokio::test]
async fn TurnSelectionSurvivesReopenReusesOneOrdinalAndRejectsForgedAttempt() {
    let (Dir, Store, Snapshot) = Setup("RoundRobin", false).await;
    let Authority = DispatchAuthority {
        Owner: Spec(&Snapshot, "turn").Intent.Owner,
        Fence: None,
    };
    let Intent = SelectionIntent {
        Id: "selection".into(),
        Owner: Authority.Owner.clone(),
        Slot: "turn:0".into(),
        RequestDigest: "b".repeat(64),
        Route: Snapshot.clone(),
        CreatedAtUnixMs: 1000,
    };
    let Selected = Store
        .AcceptModelSelection(&Intent, &Authority)
        .await
        .unwrap();
    let mut Concurrent = Intent.clone();
    Concurrent.CreatedAtUnixMs += 1;
    assert_eq!(
        Store
            .AcceptModelSelection(&Concurrent, &Authority)
            .await
            .unwrap(),
        Selected
    );
    assert_eq!(Selected.Ordinal, 0);
    assert!(Selected.Choice.is_none());
    let Decision = SelectTarget(
        &Snapshot,
        &Admissions(),
        DecisionContext {
            CallId: "selection",
            AttemptId: "selection",
            Consumer: "ModelSelection",
            Ordinal: 0,
            NowUnixMs: 1000,
        },
    )
    .unwrap();
    let Choice = ModelChoice {
        Target: Decision.Target.clone(),
        Candidates: Decision.Candidates.clone(),
        DecidedAtUnixMs: 1000,
    };
    let Selected = Store
        .FreezeModelSelection("selection", &Choice, &Authority)
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store
            .AcceptModelSelection(&Intent, &Authority)
            .await
            .unwrap(),
        Selected
    );
    let mut Other = Choice.clone();
    Other.Target = TargetIdentity(&Snapshot.Targets[1]);
    assert_eq!(
        Store
            .FreezeModelSelection("selection", &Other, &Authority)
            .await
            .unwrap(),
        Selected
    );
    for Id in ["Measure", "Summary", "Generate"] {
        let mut Call = Spec(&Snapshot, Id);
        Call.SelectionId = Some("selection".into());
        Call.Intent.Owner = Authority.Owner.clone();
        let Accepted = Store.AcceptGatewayCall(&Call).await.unwrap();
        assert_eq!(Accepted.Ordinal, 0);
        let mut Decision = Decision.clone();
        Decision.CallId = Id.into();
        Decision.AttemptId = Id.into();
        Decision.Consumer = Call.Intent.Consumer.clone();
        Decision.SelectionId = Call.SelectionId.clone();
        if Id == "Generate" {
            let mut Forged = Decision.clone();
            Forged.Target = Other.Target.clone();
            for Candidate in &mut Forged.Candidates {
                Candidate.State = if Candidate.CandidateId == "b" {
                    GatewayCandidateState::Selected
                } else {
                    GatewayCandidateState::Eligible
                };
            }
            Forged.InstancePolicy = Some(VersionRef {
                Id: "b".into(),
                Revision: 1,
            });
            assert_eq!(
                Store
                    .PrepareGatewayAttempt(&Admission {
                        Decision: Forged,
                        Estimates: vec![],
                        Bound: None,
                        Execution: None,
                        EffectiveRequestDigest: None
                    })
                    .await
                    .unwrap_err()
                    .Code,
                "Gateway.Invalid"
            );
        }
        Store
            .PrepareGatewayAttempt(&Admission {
                Decision,
                Estimates: vec![],
                Bound: None,
                Execution: None,
                EffectiveRequestDigest: None,
            })
            .await
            .unwrap();
    }
    let Next = Store
        .AcceptGatewayCall(&Spec(&Snapshot, "Next"))
        .await
        .unwrap();
    assert_eq!(Next.Ordinal, 1);
    let mut Changed = Intent.clone();
    Changed.RequestDigest = "c".repeat(64);
    assert_eq!(
        Store
            .AcceptModelSelection(&Changed, &Authority)
            .await
            .unwrap_err()
            .Code,
        "Gateway.SelectionConflict"
    );
    let mut Foreign = Authority.clone();
    Foreign.Owner = Spec(&Snapshot, "foreign").Intent.Owner;
    assert!(
        Store
            .FreezeModelSelection("selection", &Choice, &Foreign)
            .await
            .is_err()
    );
}
