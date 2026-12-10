use super::*;
use ArmillaryCore::Gateway::Selection::*;

#[tokio::test]
async fn turnSelectionSurvivesReopenReusesOneOrdinalAndRejectsForgedAttempt() {
    let (dir, store, snapshot) = setup("roundRobin", false).await;
    let authority = DispatchAuthority {
        owner: spec(&snapshot, "turn").intent.owner,
        fence: None,
    };
    let intent = SelectionIntent {
        id: "selection".into(),
        owner: authority.owner.clone(),
        slot: "turn:0".into(),
        requestDigest: "b".repeat(64),
        route: snapshot.clone(),
        createdAtUnixMs: 1000,
    };
    let selected = store
        .acceptModelSelection(&intent, &authority)
        .await
        .unwrap();
    let mut concurrent = intent.clone();
    concurrent.createdAtUnixMs += 1;
    assert_eq!(
        store
            .acceptModelSelection(&concurrent, &authority)
            .await
            .unwrap(),
        selected
    );
    assert_eq!(selected.ordinal, 0);
    assert!(selected.choice.is_none());
    let decision = selectTarget(
        &snapshot,
        &admissions(),
        DecisionContext {
            callId: "selection",
            attemptId: "selection",
            consumer: "modelSelection",
            ordinal: 0,
            nowUnixMs: 1000,
        },
    )
    .unwrap();
    let choice = ModelChoice {
        target: decision.target.clone(),
        candidates: decision.candidates.clone(),
        decidedAtUnixMs: 1000,
    };
    let selected = store
        .freezeModelSelection("selection", &choice, &authority)
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        store
            .acceptModelSelection(&intent, &authority)
            .await
            .unwrap(),
        selected
    );
    let mut other = choice.clone();
    other.target = targetIdentity(&snapshot.targets[1]);
    assert_eq!(
        store
            .freezeModelSelection("selection", &other, &authority)
            .await
            .unwrap(),
        selected
    );
    for id in ["measure", "summary", "generate"] {
        let mut call = spec(&snapshot, id);
        call.selectionId = Some("selection".into());
        call.intent.owner = authority.owner.clone();
        let accepted = store.acceptGatewayCall(&call).await.unwrap();
        assert_eq!(accepted.ordinal, 0);
        let mut decision = decision.clone();
        decision.callId = id.into();
        decision.attemptId = id.into();
        decision.consumer = call.intent.consumer.clone();
        decision.selectionId = call.selectionId.clone();
        if id == "generate" {
            let mut forged = decision.clone();
            forged.target = other.target.clone();
            for candidate in &mut forged.candidates {
                candidate.state = if candidate.candidateId == "b" {
                    GatewayCandidateState::Selected
                } else {
                    GatewayCandidateState::Eligible
                };
            }
            forged.instancePolicy = Some(VersionRef {
                id: "b".into(),
                revision: 1,
            });
            assert_eq!(
                store
                    .prepareGatewayAttempt(&Admission {
                        decision: forged,
                        estimates: vec![],
                        bound: None,
                        execution: None,
                        effectiveRequestDigest: None
                    })
                    .await
                    .unwrap_err()
                    .code,
                "gateway.invalid"
            );
        }
        store
            .prepareGatewayAttempt(&Admission {
                decision,
                estimates: vec![],
                bound: None,
                execution: None,
                effectiveRequestDigest: None,
            })
            .await
            .unwrap();
    }
    let next = store
        .acceptGatewayCall(&spec(&snapshot, "next"))
        .await
        .unwrap();
    assert_eq!(next.ordinal, 1);
    let mut changed = intent.clone();
    changed.requestDigest = "c".repeat(64);
    assert_eq!(
        store
            .acceptModelSelection(&changed, &authority)
            .await
            .unwrap_err()
            .code,
        "gateway.selectionConflict"
    );
    let mut foreign = authority.clone();
    foreign.owner = spec(&snapshot, "foreign").intent.owner;
    assert!(
        store
            .freezeModelSelection("selection", &choice, &foreign)
            .await
            .is_err()
    );
}
