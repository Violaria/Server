use super::*;
use ArmillaryServerPorts::{RunJournal, SamplingJournal, TranscriptJournal};
use Candidates::SetupSelector;

async fn Usage(Host: &Host) -> GatewayUsagePage {
    Host.Store
        .GatewayUsage(
            &serde_json::from_value(
                json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap()
}
async fn AssertPrivate(Host: &Host, Evidence: &Evidence, Session: &str, Expected: usize) {
    let Calls = Evidence.Calls.lock().await;
    let Judges: Vec<_> = Calls
        .iter()
        .filter(|Call| Call["Kind"] == "infer" && Call["Model"] == "judge")
        .collect();
    assert_eq!(Judges.len(), Expected);
    for Call in Judges {
        assert_eq!(Call["Driver"], "fixtureChild");
        assert_eq!(Call["Tools"], json!([]));
        assert!(Call["Overrides"].is_null());
        assert_eq!(Call["Remaining"], 16);
        assert!(
            Call["Messages"]
                .to_string()
                .contains("External selector instructions.")
        );
        assert!(Call["Messages"].to_string().contains("unselected-tool"));
    }
    for Call in Calls
        .iter()
        .filter(|Call| Call["Kind"] == "infer" && Call["Model"] != "judge")
    {
        assert!(!Call["Messages"].to_string().contains("candidateId"));
        assert!(!Call["Messages"].to_string().contains("unselected-tool"));
    }
    drop(Calls);
    let Events = Host
        .Events(&ArmillaryServerCore::Caller::LocalOwner, Session, 0, 256)
        .await
        .unwrap();
    assert!(
        !Events
            .iter()
            .any(|Event| Event.Type == "Extension.Model.Request"
                && Event.Payload.to_string().contains("judge"))
    );
    let Page = Usage(Host).await;
    let Selected: Vec<_> = Page
        .Items
        .iter()
        .filter(|Entry| Entry.Call.Consumer.ends_with(".Select"))
        .collect();
    assert_eq!(Selected.len(), Expected);
    assert!(
        Selected
            .iter()
            .all(|Entry| Entry.Attempt.State == GatewayAttemptState::Settled)
    );
}

#[tokio::test]
async fn ModelSelectorUsesPrivateCallAndSharedBudgetWithoutExtraTurns() {
    let (_Dir, Host, Evidence, Session) =
        SetupSelector(r#"{"CandidateId":"chosen"}"#, 2, 160).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "selector",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    Wait(&Host, &Session, &Run.Id, false).await;
    let Journal = Host.Store.Journal(&Session, &Run.Id);
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(
        (Budget.Turns, Budget.OwnTokens, Budget.ReservedTokens),
        (2, 24, 0)
    );
    let Transcript = Journal.Messages().await.unwrap();
    assert!(json!(Transcript).to_string().contains("selected source"));
    assert!(!json!(Transcript).to_string().contains("candidateId"));
    AssertPrivate(&Host, &Evidence, &Session, 2).await;
    let Decisions = Host
        .ModelCandidateSelections(&ArmillaryServerCore::Caller::LocalOwner, &Session, 0)
        .await
        .unwrap();
    assert!(
        Decisions
            .Items
            .iter()
            .all(|Item| Item.CandidateId.as_deref() == Some("chosen"))
    );
    Host.Stop().await;
}

#[tokio::test]
async fn SelectorsKeepExecutionOwnershipAndChargeWorkflowUsageToParentRun() {
    let (_Dir, Host, Evidence, Session) =
        SetupSelector(r#"{"CandidateId":"chosen"}"#, 2, 512).await;
    let Child=Host.StartAgent(&ArmillaryServerCore::Caller::LocalOwner, &Session,"selector-child",&serde_json::from_value(json!({"Agent":"helper","Input":"Read evidence.","Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":2,"MaxOutputTokens":128,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap()).await.unwrap();
    let Done = Host
        .WaitAgent(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(Done.State, AgentExecutionState::Completed, "{Done:?}");
    assert_eq!(
        (
            Done.Usage.Turns,
            Done.Usage.OwnTokens,
            Done.Usage.ReservedTokens
        ),
        (2, 24, 0)
    );
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "selector-workflow",
            serde_json::from_value(
                json!({"Input":"Review.","Workflow":{"Workflow":"flow","Input":{}}}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    Wait(&Host, &Session, &Run.Id, true).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Jobs = Host
                .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session, None)
                .await
                .unwrap();
            if Jobs
                .Items
                .iter()
                .any(|Job| Job.State == JobState::Completed)
            {
                break;
            }
            assert!(
                !Jobs.Items.iter().any(|Job| Job.State == JobState::Failed),
                "{Jobs:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    AssertPrivate(&Host, &Evidence, &Session, 4).await;
    let Page = Usage(&Host).await;
    let Selected: Vec<_> = Page
        .Items
        .iter()
        .filter(|Entry| Entry.Call.Consumer.ends_with(".Select"))
        .collect();
    assert!(Selected.iter().any(|View| {
        matches!(View.Call.Owner, GatewayCallOwner::Agent(_))
            && View
                .Attempt
                .SelectorBudget
                .as_ref()
                .unwrap()
                .ReservationId
                .starts_with("selector:")
    }));
    assert!(Selected.iter().any(|View| {
        matches!(View.Call.Owner, GatewayCallOwner::Workflow(_))
            && View
                .Attempt
                .SelectorBudget
                .as_ref()
                .unwrap()
                .ReservationId
                .starts_with("selector:")
    }));
    let Parent = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    // Each workflow turn uses 8 generation tokens and 4 selector tokens.
    assert_eq!(Parent.Turns, 2);
    assert_eq!(Parent.DelegatedTokens, 24);
    assert_eq!((Parent.OwnTokens, Parent.ReservedTokens), (0, 0));
    Host.Stop().await;
}

#[tokio::test]
async fn InvalidSelectorReplyIsPaidOnceAndSurvivesRecoveryWithoutToolOrResampling() {
    let (_Dir, Host, Evidence, Session) =
        SetupSelector(r#"{"CandidateId":"absent"}"#, 2, 160).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "invalid-selector",
            serde_json::from_value(json!({"Input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let Event = Candidates::Pending(&Host, &Session, 0).await;
    assert_eq!(Event.Payload["ErrorCode"], "Model.SelectorInvalid");
    let Budget = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(
        (Budget.Turns, Budget.OwnTokens, Budget.ReservedTokens),
        (1, 4, 128)
    );
    let Selector = Usage(&Host)
        .await
        .Items
        .into_iter()
        .find(|Entry| Entry.Call.Consumer.ends_with(".Select"))
        .unwrap();
    let Receipt = Host
        .Store
        .GatewayResponse(&Selector.Attempt.AttemptId)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Selector.Attempt.State, GatewayAttemptState::Settled);
    Host.Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    assert_eq!(
        Host.Store
            .Journal(&Session, &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .OwnTokens,
        4
    );
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Host);
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    let Request=serde_json::from_value(json!({"AttemptId":Event.Payload["AttemptId"],"ResultDigest":Event.Payload["ResultDigest"]})).unwrap();
    Host.RecoverRunCandidates(
        &ArmillaryServerCore::Caller::LocalOwner,
        &Session,
        &Run.Id,
        "retry-selector",
        &Request,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Running
    );
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        2
    );
    let Messages = Host
        .Store
        .Journal(&Session, &Run.Id)
        .Messages()
        .await
        .unwrap();
    assert!(
        Messages
            .iter()
            .all(|Message| Message.Role != "Assistant" && Message.Role != "Tool")
    );
    let Budget = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(
        (Budget.Turns, Budget.OwnTokens, Budget.ReservedTokens),
        (1, 4, 128)
    );
    Host.Stop().await;
}

async fn PendingSelector(Host: &Host, Evidence: &Evidence) -> GatewayAttemptView {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(Value) = Usage(Host).await.Items.into_iter().find(|View| {
                View.Call.Consumer.ends_with(".Select")
                    && matches!(
                        View.Attempt.State,
                        GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
                    )
            }) {
                // The durable send marker precedes driver entry. A lost-response
                // scenario must actually enter the fixture before stopping the Host.
                if Evidence
                    .Calls
                    .lock()
                    .await
                    .iter()
                    .any(|Call| Call["Kind"] == "infer" && Call["Model"] == "judge")
                {
                    return Value;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
fn LateResponse(
    Attempt: &GatewayAttempt,
    Tokens: u64,
) -> ArmillaryServerPorts::Gateway::Ledger::AcceptedResponse {
    let Payload = json!({"Result":{"Kind":"Message","Message":TextMessage("Assistant",r#"{"CandidateId":"chosen"}"#)},"OutputTokens":Tokens});
    ArmillaryServerPorts::Gateway::Ledger::AcceptedResponse {
        Settlement: GatewaySettlement {
            OperationId: format!("late:{}", Attempt.AttemptId),
            AttemptId: Attempt.AttemptId.clone(),
            State: "Settled".into(),
            DispatchEvidence: GatewayDispatchEvidence::ResponseAccepted,
            Usage: GatewayUsage {
                ReportedTier: None,
                Quantities: vec![],
                Raw: None,
            },
            Costs: vec![],
            ResultDigest: Some(
                ArmillaryServerPorts::Gateway::Ledger::ResponseDigest(&Payload).unwrap(),
            ),
            ErrorCode: None,
            SettledAtUnixMs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        },
        Payload,
    }
}
#[tokio::test]
async fn LostSelectorResponseKeepsItsHoldAndLateReceiptRecoversWithoutResending() {
    let (_Dir, Host, Evidence, Session) = SetupSelector("Pending", 2, 160).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "lost-selector",
            serde_json::from_value(json!({"Input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let Selected = PendingSelector(&Host, &Evidence).await;
    let Parent = Selected.Attempt.SelectorBudget.as_ref().unwrap().clone();
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Host);
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    assert_eq!(
        Host.Store
            .GatewayAttempt(&Selected.Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Uncertain
    );
    let Journal = Host.Store.Journal(&Session, &Run.Id);
    assert_eq!(Journal.BudgetState().await.unwrap().ReservedTokens, 144);
    let Request = RunCandidateRecoveryRequest {
        AttemptId: Parent.CandidateAttemptId.clone(),
        ResultDigest: Parent.ResultDigest.clone(),
    };
    Host.RecoverRunCandidates(
        &ArmillaryServerCore::Caller::LocalOwner,
        &Session,
        &Run.Id,
        "reconcile-wait",
        &Request,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        2
    );
    assert!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Tool")
    );
    // Reject an over-budget receipt atomically: neither evidence nor a choice leaks.
    assert!(
        Host.Store
            .AcceptGatewayResponse(&LateResponse(&Selected.Attempt, 17))
            .await
            .is_err()
    );
    assert!(
        Host.Store
            .GatewayResponse(&Selected.Attempt.AttemptId)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(Journal.BudgetState().await.unwrap().ReservedTokens, 144);
    Evidence
        .SelectorUnblocked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let Receipt = LateResponse(&Selected.Attempt, 4);
    Host.Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    Host.Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    Wait(&Host, &Session, &Run.Id, false).await;
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(
        (Budget.Turns, Budget.OwnTokens, Budget.ReservedTokens),
        (2, 24, 0)
    );
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        4,
        "first selector was not resent"
    );
    Host.Stop().await;
}

#[tokio::test]
async fn CancelledChildLateSelectorCostRefundsTheSealedParentHoldOnce() {
    let (_Dir, Host, Evidence, Session) = SetupSelector("Pending", 2, 512).await;
    let (Parent, _) = Host
        .Store
        .AcceptRun(
            &Session,
            "parent-owner",
            &serde_json::from_value(json!({"Input":"Delegate."})).unwrap(),
        )
        .await
        .unwrap();
    let Root = Host.Store.Journal(&Session, &Parent.Id);
    Root.Transition(RunState::Running, None).await.unwrap();
    let Child = Host.Store.AcceptAgent(&Session, "cancelled-selector",&serde_json::from_value(json!({"Agent":"helper","Input":"Read.","Origin":{"Kind":"Run","RunId":Parent.Id},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":2,"MaxOutputTokens":128,"MaxTokensPerTurn":64,"TimeoutSeconds":30}})).unwrap()).await.unwrap();
    let Selected = PendingSelector(&Host, &Evidence).await;
    Host.StopAgent(
        &ArmillaryServerCore::Caller::LocalOwner,
        &Session,
        &Child.AgentId,
        "Cancel",
    )
    .await
    .unwrap();
    let Done = Host
        .WaitAgent(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(Done.State, AgentExecutionState::Cancelled);
    assert_eq!(Root.BudgetState().await.unwrap().DelegatedTokens, 80);
    let Receipt = LateResponse(&Selected.Attempt, 4);
    Host.Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    Host.Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    let Done = Host
        .AgentExecution(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
        )
        .await
        .unwrap();
    assert_eq!(Done.State, AgentExecutionState::Cancelled);
    assert_eq!((Done.Usage.OwnTokens, Done.Usage.ReservedTokens), (4, 64));
    assert_eq!(Root.BudgetState().await.unwrap().DelegatedTokens, 68);
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        2
    );
    let Messages = Host
        .AgentTranscript(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(Messages).to_string().contains("selected source"));
    Root.Transition(RunState::Completed, None).await.unwrap();
    Host.Stop().await;
}

#[tokio::test]
async fn SelectorAdmissionRejectsChangedDigestParentTargetAndReusedHold() {
    use ArmillaryServerPorts::Gateway::Ledger::{Admission, ExecutionReservation};
    let (_Dir, Host, Evidence, Session) = SetupSelector("Pending", 2, 160).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "binding-proof",
            serde_json::from_value(json!({"Input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let Selected = PendingSelector(&Host, &Evidence).await;
    let Original = Host
        .Store
        .GatewayCall(&Selected.Attempt.CallId)
        .await
        .unwrap()
        .Spec;
    let Reference = Selected.Attempt.SelectorBudget.as_ref().unwrap();
    let Count = Usage(&Host).await.Items.len();
    for Variant in ["digest", "Parent", "target", "reused"] {
        let mut Spec = Original.clone();
        Spec.Intent.CallId = format!("forged-selector-{Variant}");
        let mut Decision = Selected.Attempt.Decision.clone();
        Decision.CallId = Spec.Intent.CallId.clone();
        Decision.AttemptId = format!("{}:1", Spec.Intent.CallId);
        if Variant == "target" {
            Decision.Target = Host
                .Store
                .GatewayAttempt(&Reference.CandidateAttemptId)
                .await
                .unwrap()
                .Decision
                .Target;
            // Retain the accepted route and forge only the candidate in the proposed decision.
        }
        Host.Store.AcceptGatewayCall(&Spec).await.unwrap();
        let Result = Host
            .Store
            .PrepareGatewayAttempt(&Admission {
                Decision,
                EffectiveRequestDigest: Selected.Attempt.EffectiveRequestDigest.clone(),
                Estimates: vec![],
                Bound: None,
                Execution: Some(ExecutionReservation::Selector {
                    Id: Reference.ReservationId.clone(),
                    CandidateAttempt: if Variant == "Parent" {
                        Selected.Attempt.AttemptId.clone()
                    } else {
                        Reference.CandidateAttemptId.clone()
                    },
                    ResultDigest: if Variant == "digest" {
                        "f".repeat(64)
                    } else {
                        Reference.ResultDigest.clone()
                    },
                }),
            })
            .await;
        assert!(Result.is_err(), "{Variant}");
        assert_eq!(Usage(&Host).await.Items.len(), Count);
        assert_eq!(
            Host.Store
                .Journal(&Session, &Run.Id)
                .BudgetState()
                .await
                .unwrap()
                .ReservedTokens,
            144
        );
    }
    Host.Stop().await;
}
