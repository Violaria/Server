use super::*;

async fn Fixture() -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    ModelOperationResult,
) {
    FixtureWithQuota(false).await
}
async fn FixtureWithQuota(
    Quota: bool,
) -> (
    tempfile::TempDir,
    Store,
    GatewayAttempt,
    ModelOperationResult,
) {
    let (Dir, Store, mut Route) = Setup("Priority", Quota).await;
    BackgroundRoute(&Store, &mut Route).await;
    let Run = Run(&Store).await;
    let Attempt = Prepare(
        &Store,
        &RunSpec(&Route, &Run, "Background"),
        Quota.then_some("60"),
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    let Target = &Attempt.Decision.Target;
    let (_, Binding) = ArmillaryCore::Gateway::TargetReference(&Target.Target);
    let Operation = serde_json::from_value(json!({
        "Kind":"Operation", "RemoteId":"resp_original", "State":"Queued",
        "Origin": {"Version":"1", "Driver":Target.Driver, "Instance":Target.Instance,
            "Binding":Binding,"Model":Target.Model,"Profile":"Background",
            "Format":"responsesItems", "RunId":Run.Id}
    }))
    .unwrap();
    (Dir, Store, Attempt, Operation)
}

async fn BackgroundRoute(Store: &Store, Route: &mut GatewayRouteSnapshot) {
    for Target in &mut Route.Targets {
        let GatewayFrozenTarget::Model(Target) = Target else {
            unreachable!()
        };
        Target.Model.Binding.Revision = 2;
        Target.Model.Binding.Recipe =
            Some(serde_json::from_value(json!({"Version":"1","Profile":"Background"})).unwrap());
        Store
            .PublishConfig("Bindings", 1, json!(Target.Model.Binding))
            .await
            .unwrap();
    }
    Route.Route.Revision = 2;
    for Candidate in &mut Route.Route.Candidates {
        let GatewayTargetRef::Model(Target) = &mut Candidate.Target else {
            unreachable!()
        };
        Target.Reference.Revision = 2;
    }
    Store
        .PublishGatewayConfiguration(&Publish("background-route", "Routes", json!(Route.Route)))
        .await
        .unwrap();
}

#[tokio::test]
async fn RemoteReceiptsRequireDispatchAndRetainIdentityWithoutAcceptingAResponse() {
    let (Dir, Store, Attempt, mut Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1050)
            .await
            .is_err()
    );
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    let mut Foreign = Operation.clone();
    Foreign.Origin.Instance.Id = "another-account".into();
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Foreign, 1051)
            .await
            .is_err()
    );
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    assert_eq!(
        Store
            .AcceptGatewayResponse(&Response(
                &Attempt,
                json!({"Result":Operation,"OutputTokens":0}),
                Some("0")
            ))
            .await
            .unwrap_err()
            .Code,
        "Model.OperationPending"
    );
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    Operation.State = "Running".into();
    Operation.Cursor = Some("cursor-one".into());
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1052)
        .await
        .unwrap();
    Store
        .CancelGatewayOperation(Id, "OwnerCancelled", 1052)
        .await
        .unwrap();
    Store
        .CancelGatewayOperation(Id, "DeadlineElapsed", 1053)
        .await
        .unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1053)
        .await
        .unwrap();
    let Saved = Store.GatewayOperation(Id).await.unwrap().unwrap();
    assert_eq!(Saved.CancelReason.as_deref(), Some("OwnerCancelled"));
    let mut Replaced = Operation.clone();
    Replaced.RemoteId = "resp_duplicate".into();
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Replaced, 1053)
            .await
            .is_err()
    );
    Replaced = Operation.clone();
    Replaced.State = "Queued".into();
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Replaced, 1053)
            .await
            .is_err()
    );
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().State,
        GatewayAttemptState::Dispatched
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(Store.GatewayOperation(Id).await.unwrap(), Some(Saved));
    assert!(!Store.DispatchGatewayAttempt(Id, 1060).await.unwrap());
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
}

#[tokio::test]
async fn FinalResponseCannotBeReplacedByDelayedPendingReceipt() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    Store
        .AcceptGatewayResponse(&Response(
            &Attempt,
            json!({"Result":{"Kind":"Message","Message":TextMessage("Assistant", "Done")},"OutputTokens":7}),
            Some("7"),
        ))
        .await
        .unwrap();
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1052)
            .await
            .is_err()
    );
    assert!(Store.GatewayResponse(Id).await.unwrap().is_some());
    assert_eq!(
        Store
            .GatewayOperation(Id)
            .await
            .unwrap()
            .unwrap()
            .Operation
            .RemoteId,
        "resp_original"
    );
}

#[tokio::test]
async fn CancellationBeforeCreateReplyRetainsRemoteIdentityForCleanup() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .RequestRunCancel(&Operation.Origin.RunId)
        .await
        .unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    let Saved = Store.GatewayOperation(Id).await.unwrap().unwrap();
    assert_eq!(Saved.CancelReason.as_deref(), Some("OwnerCancelled"));
    assert_eq!(Saved.Operation.RemoteId, "resp_original");
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().State,
        GatewayAttemptState::Dispatched
    );
}

#[tokio::test]
async fn ProviderCannotAttachOneRemoteJobToTwoBillableAttempts() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    Store
        .CheckpointGatewayOperation(&Attempt.AttemptId, &Operation, 1051)
        .await
        .unwrap();
    let mut Call = Store.GatewayCall(&Attempt.CallId).await.unwrap().Spec;
    Call.Intent.CallId = "another-generation".into();
    let Second = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 60,
        }),
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Second.AttemptId, 1050)
        .await
        .unwrap();
    assert!(
        Store
            .CheckpointGatewayOperation(&Second.AttemptId, &Operation, 1051)
            .await
            .is_err()
    );
    assert!(
        Store
            .GatewayOperation(&Second.AttemptId)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Store
            .GatewayOperation(&Attempt.AttemptId)
            .await
            .unwrap()
            .unwrap()
            .Operation,
        Operation
    );
}

fn Termination(
    Operation: &ModelOperationResult,
    Amount: Option<u64>,
) -> ArmillaryCore::Gateway::Operations::RemoteTermination {
    ArmillaryCore::Gateway::Operations::RemoteTermination {
        Origin: Operation.Origin.clone(), RemoteId: Operation.RemoteId.clone(), State: "Cancelled".into(),
        Response: json!({"Id":Operation.RemoteId,"Status":"Cancelled","Usage":{"OutputTokens":Amount},"future":{"opaque":true}}).to_string(),
        Usage: serde_json::from_value(json!({"Quantities":[{"Metric":"Output","Unit":"Token","Quantity":Amount.map(|Value| Value.to_string()),"Provenance":if Amount.is_some(){"Reported"}else{"Unavailable"}}]})).unwrap(),
    }
}

#[tokio::test]
async fn CancelledRemoteReceiptChargesOnceWithoutPublishingAMessage() {
    let (Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    Store
        .RequestRunCancel(&Operation.Origin.RunId)
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Operation.Origin.RunId);
    Journal.Transition(RunState::Cancelled, None).await.unwrap();
    let Before = Journal.Messages().await.unwrap();
    let Terminal = Termination(&Operation, Some(7));
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1100)
        .await
        .unwrap();
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1200)
        .await
        .unwrap();
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!((Budget.OwnTokens, Budget.ReservedTokens), (7, 0));
    assert_eq!(Journal.Messages().await.unwrap(), Before);
    let Accepted = Store.GatewayResponse(Id).await.unwrap().unwrap();
    assert_eq!(
        Accepted.Payload["RemoteTermination"]["Response"],
        Terminal.Response
    );
    assert!(ArmillaryCore::ModelOutcome::FromReceipt(&Accepted.Payload).is_err());
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().State,
        GatewayAttemptState::Settled
    );
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1300)
            .await
            .is_err()
    );
    assert!(
        Store
            .AcceptGatewayResponse(&Response(
                &Attempt,
                json!({"Result":{"Kind":"Message","Message":TextMessage("Assistant", "late tools")},"OutputTokens":7}),
                Some("7")
            ))
            .await
            .is_err()
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1400)
        .await
        .unwrap();
    assert_eq!(
        Store
            .Journal("s", &Operation.Origin.RunId)
            .BudgetState()
            .await
            .unwrap()
            .OwnTokens,
        7
    );
    assert_eq!(
        Store.Run(&Operation.Origin.RunId).await.unwrap().State,
        RunState::Cancelled
    );
}

#[tokio::test]
async fn UnknownOrExcessTerminalUsagePreservesTheUnresolvedReservationAndNativeReceipt() {
    for Amount in [None, Some(61)] {
        let (_Dir, Store, Attempt, Operation) = Fixture().await;
        let Id = &Attempt.AttemptId;
        Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1051)
            .await
            .unwrap();
        let Terminal = Termination(&Operation, Amount);
        Store
            .TerminateGatewayOperation(Id, &Terminal, 1100)
            .await
            .unwrap();
        let Budget = Store
            .Journal("s", &Operation.Origin.RunId)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!((Budget.OwnTokens, Budget.ReservedTokens), (0, 60));
        let Accepted = Store.GatewayResponse(Id).await.unwrap().unwrap();
        assert_eq!(
            Accepted.Payload["RemoteTermination"]["Response"],
            Terminal.Response
        );
        assert!(!Store.DispatchGatewayAttempt(Id, 1200).await.unwrap());
        if Amount.is_none() {
            assert_eq!(
                Store.GatewayAttempt(Id).await.unwrap().State,
                GatewayAttemptState::Settled
            );
        } else {
            let Page = Store
                .GatewayUsage(
                    &serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":2000,"Limit":10}))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(Page.Items.iter().any(|Item| {
                Item.Attempt.AttemptId == *Id
                    && Item
                        .Accounting
                        .as_ref()
                        .is_some_and(|Accounting| Accounting.Pending)
            }));
        }
        assert!(
            Store
                .Journal("s", &Operation.Origin.RunId)
                .Messages()
                .await
                .unwrap()
                .iter()
                .all(|Message| Message.Role != "Assistant")
        );
    }
}

#[tokio::test]
async fn TerminalReceiptRequiresOriginalIdentityAndConcurrentWinnerIsImmutable() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    let Terminal = Termination(&Operation, Some(7));
    assert!(
        Store
            .TerminateGatewayOperation(Id, &Terminal, 1100)
            .await
            .is_err()
    );
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    let mut Foreign = Terminal.clone();
    Foreign.Origin.Instance.Id = "other".into();
    assert!(
        Store
            .TerminateGatewayOperation(Id, &Foreign, 1100)
            .await
            .is_err()
    );
    let Changed = Termination(&Operation, Some(8));
    let (First, Second) = tokio::join!(
        Store.TerminateGatewayOperation(Id, &Terminal, 1100),
        Store.TerminateGatewayOperation(Id, &Changed, 1100)
    );
    assert_ne!(First.is_ok(), Second.is_ok());
    let Budget = Store
        .Journal("s", &Operation.Origin.RunId)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(Budget.OwnTokens, if First.is_ok() { 7 } else { 8 });
    assert_eq!(Budget.ReservedTokens, 0);
}

#[tokio::test]
async fn LateRemoteChildReceiptRefundsASealedParentWithoutReopeningExecution() {
    use ArmillaryCore::AgentJournal;
    let (Dir, Store, mut Route) = Setup("Priority", false).await;
    BackgroundRoute(&Store, &mut Route).await;
    let Run = Run(&Store).await;
    let Request:AgentStartRequest=serde_json::from_value(json!({"Agent":"Research","Input":"work","Origin":{"Kind":"Run","RunId":Run.Id},"Budget":{"MaxTurns":4,"MaxOutputTokens":100,"MaxTokensPerTurn":60,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Agent = Store
        .AcceptAgent("s", "remote-child", &Request)
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("s", &Agent.AgentId, &Agent.ExecutionId)
        .await
        .unwrap();
    let mut Journal = Store
        .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
        .await
        .unwrap();
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    let mut Call = Spec(&Route, "remote-child");
    Call.Intent.Owner = serde_json::from_value(json!({"Kind":"Agent","SessionId":"s","AgentId":Agent.AgentId,"ExecutionId":Agent.ExecutionId})).unwrap();
    Call.Intent.ExecutionFence = Journal.GatewayAuthority().Fence;
    let Attempt = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
            AccountId: format!("agent:{}", Agent.ExecutionId),
            ReservationId: Reservation.clone(),
            ReservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let Target = &Attempt.Decision.Target;
    let (_, Binding) = ArmillaryCore::Gateway::TargetReference(&Target.Target);
    let Operation:ModelOperationResult = serde_json::from_value(json!({"Kind":"Operation","RemoteId":"remote_child","State":"Running","Origin":{"Version":"1","Driver":Target.Driver,"Instance":Target.Instance,"Binding":Binding,"Model":Target.Model,"Profile":Target.Profile,"Format":"responsesItems","RunId":Run.Id}})).unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    Store
        .CheckpointGatewayOperation(&Attempt.AttemptId, &Operation, 1051)
        .await
        .unwrap();
    let Access = Store
        .AuthorizeGatewayOperation(&Attempt.AttemptId, &Journal.GatewayAuthority())
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
        .bind(&Agent.ExecutionId)
        .execute(&Pool)
        .await
        .unwrap();
    assert!(
        Store
            .AuthorizeGatewayOperation(&Attempt.AttemptId, &Journal.GatewayAuthority())
            .await
            .is_err()
    );
    Journal = Store
        .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
        .await
        .unwrap();
    let Resumed = Store
        .AuthorizeGatewayOperation(&Attempt.AttemptId, &Journal.GatewayAuthority())
        .await
        .unwrap();
    assert_eq!(Resumed.DeadlineUnixMs, Access.DeadlineUnixMs);
    assert_eq!(Resumed.Operation, Access.Operation);
    Pool.close().await;
    Journal
        .FinishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    let Parent = Store.Journal("s", &Run.Id);
    Parent.Transition(RunState::Cancelled, None).await.unwrap();
    assert_eq!(Parent.BudgetState().await.unwrap().DelegatedTokens, 50);
    let Terminal = Termination(&Operation, Some(7));
    Store
        .TerminateGatewayOperation(&Attempt.AttemptId, &Terminal, 1100)
        .await
        .unwrap();
    Store
        .TerminateGatewayOperation(&Attempt.AttemptId, &Terminal, 1200)
        .await
        .unwrap();
    assert_eq!(Parent.BudgetState().await.unwrap().DelegatedTokens, 7);
    assert_eq!(Journal.State().await.unwrap().ChargedTokens, 7);
    assert_eq!(Store.Run(&Run.Id).await.unwrap().State, RunState::Cancelled);
    assert!(
        Journal
            .CommitModel(
                &Reservation,
                &ModelOutput {
                    Message: TextMessage("Assistant", "must not execute"),
                    OutputTokens: 7
                }
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn RemoteTerminalQuotaStaysUnknownWithoutReportedUsage() {
    for Amount in [None, Some(7)] {
        let (_Dir, Store, Attempt, Operation) = FixtureWithQuota(true).await;
        let Id = &Attempt.AttemptId;
        Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1051)
            .await
            .unwrap();
        Store
            .TerminateGatewayOperation(Id, &Termination(&Operation, Amount), 1100)
            .await
            .unwrap();
        let Page = Store
            .GatewayUsage(
                &serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":2000,"Limit":10}))
                    .unwrap(),
            )
            .await
            .unwrap();
        let Accounting = Page
            .Items
            .iter()
            .find(|Item| Item.Attempt.AttemptId == *Id)
            .unwrap()
            .Accounting
            .as_ref()
            .unwrap();
        assert!(!Accounting.Pending);
        assert_eq!(
            Accounting.UnresolvedReservations.len(),
            if Amount.is_none() { 1 } else { 0 }
        );
        let State = Store
            .Journal("s", &Operation.Origin.RunId)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!(State.ChargedTokens(), Amount.unwrap_or(60));
    }
}

#[tokio::test]
async fn FailedRemoteTerminalCountsAgainstInstanceHealth() {
    for (State, Failed) in [("Failed", 1), ("Cancelled", 0)] {
        let (_Dir, Store, Attempt, Operation) = Fixture().await;
        let Id = &Attempt.AttemptId;
        Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1051)
            .await
            .unwrap();
        let mut Terminal = Termination(&Operation, Some(7));
        Terminal.State = State.into();
        Store
            .TerminateGatewayOperation(Id, &Terminal, 1100)
            .await
            .unwrap();
        let Settled = Store.GatewayAttempt(Id).await.unwrap();
        assert_eq!(
            Settled.ErrorCode,
            ArmillaryCore::Gateway::Operations::RemoteTerminal(State).map(String::from)
        );
        let Health = Store
            .GatewayHealth(&Attempt.Decision.Target.Instance, 1100)
            .await
            .unwrap();
        assert_eq!(Health.State.Rates(1100, 60), (0, Failed), "{State}");
    }
    assert_eq!(
        ArmillaryCore::Gateway::Operations::RemoteTerminal("Failed"),
        Some(ArmillaryCore::Gateway::Operations::RemoteFailed)
    );
}

#[tokio::test]
async fn TerminalEvidenceSurvivesFailedCostProjectionAndRecoveryChargesOnce() {
    let (Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("CREATE TRIGGER remoteCostFailure BEFORE UPDATE OF OwnTokens ON AgentBudgetAccounts BEGIN SELECT RAISE(ABORT,'injected cost projection failure'); END").execute(&Pool).await.unwrap();
    let Terminal = Termination(&Operation, Some(7));
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1100)
        .await
        .unwrap();
    assert_eq!(
        Store
            .Journal("s", &Operation.Origin.RunId)
            .BudgetState()
            .await
            .unwrap()
            .ReservedTokens,
        60
    );
    assert!(Store.GatewayResponse(Id).await.unwrap().is_some());
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().ErrorCode.as_deref(),
        Some("Gateway.AccountingPending")
    );
    sqlx::query("DROP TRIGGER remoteCostFailure")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    Store.RecoverGatewayAttempts(1200).await.unwrap();
    Store.RecoverGatewayAttempts(1300).await.unwrap();
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1400)
        .await
        .unwrap();
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().State,
        GatewayAttemptState::Settled
    );
    let Budget = Store
        .Journal("s", &Operation.Origin.RunId)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!((Budget.OwnTokens, Budget.ReservedTokens), (7, 0));
}

#[tokio::test]
async fn WorkflowTerminalReceiptChargesItsRunOnceWithoutAddingTranscript() {
    use ArmillaryCore::{AgentJournal, Control, SessionContext, Workflow::NodeContext};
    let (Dir, Store, mut Route) = Setup("Priority", false).await;
    BackgroundRoute(&Store, &mut Route).await;
    let Run = Run(&Store).await;
    let Pool = Database(Dir.path()).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'remote-workflow','{}','None',1)",
    )
    .bind(&Run.Id)
    .execute(&Pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('Job','s',?,'remote-workflow','Escapement','Workflow','Running','{}')").bind(&Run.Id).execute(&Pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('Job',8,8192)")
        .execute(&Pool)
        .await
        .unwrap();
    let Node:WorkflowNode=serde_json::from_value(json!({"Id":"brain","Kind":"Agent","Config":{},"Input":{"Kind":"Literal","Value":null},"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":1})).unwrap();
    let Step = Store
        .BeginWorkflowStep("s", "Job", "nested/brain", &Node, &json!(null), false)
        .await
        .unwrap();
    let Context = NodeContext {
        Session: SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            SessionId: "s".into(),
            RunId: Run.Id.clone(),
            WorkspaceId: "w".into(),
            Snapshot: Store.SessionSnapshot("s").await.unwrap(),
            Control: std::sync::Arc::new(Control::default()),
            ModelControls: None,
        },
        WorkflowId: "Job".into(),
        NodeId: "brain".into(),
        StepPath: "nested/brain".into(),
        Attempt: Step.Attempt,
        Deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    };
    let Journal = Store
        .WorkflowJournal(Context, None, json!({}))
        .await
        .unwrap();
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    let mut Call = Spec(&Route, "remote-workflow");
    Call.Intent.Owner = serde_json::from_value(
        json!({"Kind":"Workflow","SessionId":"s","JobId":"Job","StepId":"nested/brain"}),
    )
    .unwrap();
    Call.Intent.ExecutionFence = Journal.GatewayAuthority().Fence;
    let Attempt = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            SessionId: "s".into(),
            JobId: "Job".into(),
            StepId: "nested/brain".into(),
            ReservationId: Reservation.clone(),
            ReservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let Target = &Attempt.Decision.Target;
    let (_, Binding) = ArmillaryCore::Gateway::TargetReference(&Target.Target);
    let Operation:ModelOperationResult = serde_json::from_value(json!({"Kind":"Operation","RemoteId":"remote_workflow","State":"Running","Origin":{"Version":"1","Driver":Target.Driver,"Instance":Target.Instance,"Binding":Binding,"Model":Target.Model,"Profile":Target.Profile,"Format":"responsesItems","RunId":Run.Id}})).unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    Store
        .CheckpointGatewayOperation(&Attempt.AttemptId, &Operation, 1051)
        .await
        .unwrap();
    let Access = Store
        .AuthorizeGatewayOperation(&Attempt.AttemptId, &Journal.GatewayAuthority())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='Job' AND StepPath='nested/brain'",
    )
    .execute(&Pool)
    .await
    .unwrap();
    assert!(
        Store
            .AuthorizeGatewayOperation(&Attempt.AttemptId, &Journal.GatewayAuthority())
            .await
            .is_err()
    );
    let mut Current = Journal.GatewayAuthority();
    Current.Fence.as_mut().unwrap().Epoch += 1;
    let Resumed = Store
        .AuthorizeGatewayOperation(&Attempt.AttemptId, &Current)
        .await
        .unwrap();
    assert_eq!(Resumed.DeadlineUnixMs, Access.DeadlineUnixMs);
    assert_eq!(Resumed.Operation, Access.Operation);
    sqlx::query("UPDATE Jobs SET CancelRequested=1,State='Cancelled' WHERE Id='Job'")
        .execute(&Pool)
        .await
        .unwrap();
    let Terminal = Termination(&Operation, Some(7));
    Store
        .TerminateGatewayOperation(&Attempt.AttemptId, &Terminal, 1100)
        .await
        .unwrap();
    Store
        .TerminateGatewayOperation(&Attempt.AttemptId, &Terminal, 1200)
        .await
        .unwrap();
    assert_eq!(Journal.State().await.unwrap().ChargedTokens, 7);
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        7
    );
    assert!(
        Store
            .WorkflowTranscript("s", "Job", "nested/brain")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    let Result: Option<String> =
        sqlx::query_scalar("SELECT Result FROM WorkflowActivities WHERE Id=?")
            .bind(&Reservation)
            .fetch_one(&Pool)
            .await
            .unwrap();
    assert!(Result.is_none());
    Pool.close().await;
}

#[tokio::test]
async fn CompletedRemoteCleanupRequiresCancellationAndNeverPublishesATurn() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    let mut Terminal = Termination(&Operation, Some(7));
    Terminal.State = "Completed".into();
    Terminal.Response = json!({"Id":Operation.RemoteId,"Status":"Completed","Output":[{"type":"function_call","Name":"Read"}],"Usage":{"OutputTokens":7}}).to_string();
    assert!(
        Store
            .TerminateGatewayOperation(Id, &Terminal, 1100)
            .await
            .is_err()
    );
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
    Store
        .RequestRunCancel(&Operation.Origin.RunId)
        .await
        .unwrap();
    Store
        .TerminateGatewayOperation(Id, &Terminal, 1100)
        .await
        .unwrap();
    let Accepted = Store.GatewayResponse(Id).await.unwrap().unwrap();
    assert!(ArmillaryCore::ModelOutcome::FromReceipt(&Accepted.Payload).is_err());
    assert_eq!(
        Store
            .Journal("s", &Operation.Origin.RunId)
            .BudgetState()
            .await
            .unwrap()
            .OwnTokens,
        7
    );
    assert!(
        Store
            .Journal("s", &Operation.Origin.RunId)
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Assistant")
    );
}

#[tokio::test]
async fn RemoteRetrievalAuthoritySurvivesUncertainRecoveryWithoutNewBudgetOrSendMarker() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    let Call = Store.GatewayCall(&Attempt.CallId).await.unwrap();
    let Authority = DispatchAuthority {
        Owner: Call.Spec.Intent.Owner,
        Fence: None,
    };
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    assert!(
        Store
            .AuthorizeGatewayOperation(Id, &Authority)
            .await
            .is_err()
    );
    Store
        .CheckpointGatewayOperation(Id, &Operation, 1051)
        .await
        .unwrap();
    let Before = Store
        .Journal("s", &Operation.Origin.RunId)
        .BudgetState()
        .await
        .unwrap();
    let Access = Store
        .AuthorizeGatewayOperation(Id, &Authority)
        .await
        .unwrap();
    assert_eq!(
        Access.DeadlineUnixMs,
        Before.DeadlineAt.timestamp_millis() as u64
    );
    Store.RecoverGatewayAttempts(1100).await.unwrap();
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().State,
        GatewayAttemptState::Uncertain
    );
    let Resumed = Store
        .AuthorizeGatewayOperation(Id, &Authority)
        .await
        .unwrap();
    assert_eq!(Resumed.Operation.Operation, Operation);
    assert_eq!(Resumed.DeadlineUnixMs, Access.DeadlineUnixMs);
    assert!(!Store.DispatchGatewayAttempt(Id, 1200).await.unwrap());
    let After = Store
        .Journal("s", &Operation.Origin.RunId)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(
        (After.Turns, After.ReservedTokens, After.DeadlineAt),
        (Before.Turns, Before.ReservedTokens, Before.DeadlineAt)
    );
    Store
        .CancelGatewayOperation(Id, "OwnerCancelled", 1200)
        .await
        .unwrap();
    assert!(
        Store
            .AuthorizeGatewayOperation(Id, &Authority)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn OriginalInputDeadlineAndOwnerAreRequiredForRemoteRetrieval() {
    for Mutation in ["source", "deadline", "owner", "Cancel", "Disabled"] {
        let (Dir, Store, Attempt, Operation) = Fixture().await;
        let Id = &Attempt.AttemptId;
        let Call = Store.GatewayCall(&Attempt.CallId).await.unwrap();
        let mut Authority = DispatchAuthority {
            Owner: Call.Spec.Intent.Owner,
            Fence: None,
        };
        Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
        Store
            .CheckpointGatewayOperation(Id, &Operation, 1051)
            .await
            .unwrap();
        match Mutation {
            "source" => Store
                .Journal("s", &Operation.Origin.RunId)
                .AppendMessage(&TextMessage("User", "changed source"))
                .await
                .unwrap(),
            "deadline" => {
                let Pool = Database(Dir.path()).await;
                sqlx::query("UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId=?")
                    .bind(Id)
                    .execute(&Pool)
                    .await
                    .unwrap();
                Pool.close().await;
            }
            "owner" => {
                if let GatewayCallOwner::Run(Owner) = &mut Authority.Owner {
                    Owner.RunId = "foreign".into();
                }
            }
            "Disabled" => {
                let mut Route = Call.Spec.Route.as_ref().unwrap().Route.clone();
                Route.Revision += 1;
                Route.Enabled = false;
                Store
                    .PublishGatewayConfiguration(&Publish(
                        "disable-operation-route",
                        "Routes",
                        json!(Route),
                    ))
                    .await
                    .unwrap();
            }
            "Cancel" => Store
                .RequestRunCancel(&Operation.Origin.RunId)
                .await
                .unwrap(),
            _ => unreachable!(),
        }
        assert!(
            Store
                .AuthorizeGatewayOperation(Id, &Authority)
                .await
                .is_err(),
            "{Mutation}"
        );
        assert_eq!(
            Store.GatewayAttempt(Id).await.unwrap().State,
            GatewayAttemptState::Dispatched
        );
        assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn SourceDriftBeforeTransportBlocksQueuedAndMarkedBackgroundRequests() {
    for Marked in [false, true] {
        let (_Dir, Store, Attempt, Operation) = Fixture().await;
        if Marked {
            Store
                .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
                .await
                .unwrap();
        }
        Store
            .Journal("s", &Operation.Origin.RunId)
            .AppendMessage(&TextMessage("User", "different context"))
            .await
            .unwrap();
        let Error = if Marked {
            Store
                .CheckGatewayDispatch(&Attempt.AttemptId)
                .await
                .unwrap_err()
        } else {
            Store
                .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
                .await
                .unwrap_err()
        };
        assert_eq!(Error.Code, "Model.OperationContext");
        let Saved = Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap();
        assert_eq!(
            Saved.State,
            if Marked {
                GatewayAttemptState::Dispatched
            } else {
                GatewayAttemptState::Prepared
            }
        );
        assert_eq!(Saved.DispatchedAtUnixMs.is_some(), Marked);
    }
}

#[tokio::test]
async fn FrozenRemoteInputRoundTripsNativeOptionsAndCannotBeReplacedAfterDispatch() {
    use ArmillaryCore::{
        Control, Gateway::Operations::RemoteModelRequest, Inference::ModelRequest, SessionContext,
    };
    let (Dir, Store, Initial, Operation) = Fixture().await;
    let mut Call = Store.GatewayCall(&Initial.CallId).await.unwrap().Spec;
    Call.Intent.CallId = "freeze-original-request".into();
    let mut Context = SessionContext {
        WorktreeId: None,
        SessionId: "s".into(),
        RunId: Operation.Origin.RunId.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Store.SessionSnapshot("s").await.unwrap(),
        ModelTools: Default::default(),
        GatewaySelection: None,
        Control: std::sync::Arc::new(Control::default()),
        ModelControls: Some(
            serde_json::from_value(
                json!({"Parameters":{"future_native_option":{"opaque":[1,null,"exact"]}}}),
            )
            .unwrap(),
        ),
    };
    Context.Snapshot.Binding.Recipe = Some(serde_json::from_value(json!({"Version":"1","Profile":"Agent","RequestOptions":{"Headers":{"x-fixture":{"Value":"Unchanged"}},"Query":[{"Name":"native_option","Value":{"Value":"original"}}]}})).unwrap());
    let Messages = vec![TextMessage("User", "original native input")];
    let Request = RemoteModelRequest::Capture(ModelRequest {
        Context: &Context,
        Messages: &Messages,
        Tools: &[],
        RemainingTokens: 20,
    });
    Call.Intent.RequestDigest = Request.InputDigest();
    let Attempt = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 20,
        }),
    )
    .await
    .unwrap();
    let Id = &Attempt.AttemptId;
    let mut Changed = Request.clone();
    Changed.Messages[0].Blocks[0].Text = Some("different input".into());
    assert!(
        Store
            .BindGatewayOperationRequest(Id, &Changed)
            .await
            .is_err()
    );
    Store
        .BindGatewayOperationRequest(Id, &Request)
        .await
        .unwrap();
    Store
        .BindGatewayOperationRequest(Id, &Request)
        .await
        .unwrap();
    assert_eq!(
        Store.GatewayOperationRequest(Id).await.unwrap(),
        Request.clone()
    );
    // Internal tool disablement is not in the input hash, but it is
    // still part of the immutable full request and cannot be toggled on recovery.
    Changed = Request.clone();
    Changed.ToolsDisabled = true;
    assert_eq!(Changed.InputDigest(), Request.InputDigest());
    assert!(
        Store
            .BindGatewayOperationRequest(Id, &Changed)
            .await
            .is_err()
    );
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    Store
        .BindGatewayOperationRequest(Id, &Request)
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Saved = Store.GatewayOperationRequest(Id).await.unwrap();
    assert_eq!(Saved, Request);
    let Control = std::sync::Arc::new(Control::default());
    let Restored = Saved.Context(Control.clone());
    assert!(std::sync::Arc::ptr_eq(&Restored.Control, &Control));
    assert_eq!(Saved.ModelControls, Context.ModelControls);
    assert_eq!(
        Saved.Snapshot.Binding.Recipe,
        Context.Snapshot.Binding.Recipe
    );
    assert_eq!(Saved.Messages, Messages);
    assert_eq!(
        Store
            .GatewayOperationRequest(&Initial.AttemptId)
            .await
            .unwrap_err()
            .Code,
        "Model.OperationContext"
    );
    // A dispatched attempt cannot acquire an input after send.
    Store
        .DispatchGatewayAttempt(&Initial.AttemptId, 1050)
        .await
        .unwrap();
    assert!(
        Store
            .BindGatewayOperationRequest(&Initial.AttemptId, &Request)
            .await
            .is_err()
    );
}

#[path = "OperationLookup.rs"]
mod Lookup;

#[path = "OperationFrames.rs"]
mod Frames;
