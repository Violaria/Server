use super::*;
use ArmillaryGateway::RouteAdmission::{ModelInput, PreparedModel};
use ArmillaryServerPorts::{
    Control, EventSink,
    Gateway::{
        Dispatch::{DriverInfo, ModelDispatch, ModelRequestCheck},
        Operations::*,
    },
    ResourcePermit, ResourceScheduler, SessionContext, ToolSpec,
};
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Backend {
    Scheduler: Arc<ResourceScheduler>,
    Calls: AtomicUsize,
    Mode: &'static str,
    Store: Store,
}
#[async_trait]
impl ModelDispatch for Backend {
    fn Scheduler(&self) -> Arc<ResourceScheduler> {
        self.Scheduler.clone()
    }
    fn DriverInfo(&self, _: &str) -> ArmillaryServerPorts::Result<DriverInfo> {
        Ok(DriverInfo { Digest: "a".repeat(64), NativeFormats: vec!["responsesItems".into()],
            Manifest: serde_json::from_value(json!({"Id":"OpenAI","Version":"1.0.0","Protocol":"responses","Capabilities":["Chat"],"RemoteCancellation":true})).unwrap() })
    }
    fn CheckRequest(
        &self,
        _: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> ArmillaryServerPorts::Result<ModelRequestCheck> {
        Ok(ModelRequestCheck {
            RequestedTier: None,
            Digest: "c".repeat(64),
            OutputTokens: 20,
            SequenceOutputTokens: None,
        })
    }
    async fn MeasureGranted(
        &self,
        _: &ResourcePermit,
        _: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
    ) -> ArmillaryServerPorts::Result<ContextMeasurement> {
        panic!("retrieval must not remeasure")
    }
    async fn GenerateGranted(
        &self,
        _: &ResourcePermit,
        _: &ArmillaryServerPorts::InferenceContext<'_>,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ModelOutput> {
        panic!("retrieval must not recreate inference")
    }
    async fn RetrieveOperationGranted(
        &self,
        Permit: &ResourcePermit,
        Request: RemoteOperationRequest<'_>,
        Events: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<RemoteOperationResult> {
        self.Scheduler
            .ValidatePermit(Permit, "shared-gpu", 1)
            .await?;
        self.Calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(Request.Operation.RemoteId, "resp_original");
        match self.Mode {
            "Pending" => {
                let mut Operation = Request.Operation.clone();
                Operation.State = "Running".into();
                return Ok(RemoteOperationResult::Pending {
                    Operation,
                    Response: "{}".into(),
                });
            }
            "lost" => {
                return Err(ArmillaryServerPorts::Fault::New(
                    "Model.Unavailable",
                    "fixture lost reply",
                ));
            }
            "Cancel" => self.Store.RequestRunCancel(&Request.Context.RunId).await?,
            "source" => {
                self.Store
                    .Journal("s", &Request.Context.RunId)
                    .AppendMessage(&TextMessage("User", "changed during query"))
                    .await?
            }
            "Wait" => {
                Request.Context.Control.Cancel.cancelled().await;
                return Err(ArmillaryServerPorts::Fault::Cancelled());
            }
            _ => {}
        }
        let Usage = serde_json::from_value(json!({"Quantities":[{"Metric":"Output","Unit":"Token","Quantity":"7","Provenance":"Reported"}]})).unwrap();
        Events.Usage(&Usage).await?;
        Events.Emit("Model.Text", json!({"Text":"Done"})).await?;
        Ok(RemoteOperationResult::Completed(Box::new(RemoteCompletion {
            Output: ModelOutput { Message: TextMessage("Assistant", "Done"), OutputTokens: 7 },
            Receipt: RemoteTermination { Origin: Request.Operation.Origin.clone(), RemoteId: Request.Operation.RemoteId.clone(), State: "Completed".into(), Response: json!({"Id":"resp_original","object":"response","Status":"Completed","Usage":{"OutputTokens":7}}).to_string(), Usage },
        })))
    }
}
#[derive(Default)]
struct Sink(AtomicUsize);
#[async_trait]
impl EventSink for Sink {
    async fn Emit(&self, _: &str, _: Value) -> ArmillaryServerPorts::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Store: Store,
    Backend: Arc<Backend>,
    Prepared: PreparedModel,
    Authority: DispatchAuthority,
    Context: SessionContext,
}
async fn PreparedFixture(Mode: &'static str) -> Fixture {
    let (Dir, Store, Initial, Operation) = Fixture().await;
    let mut Call = Store.GatewayCall(&Initial.CallId).await.unwrap().Spec;
    Call.Intent.CallId = "retrieve-existing".into();
    let Context = SessionContext {
        WorktreeId: None,
        SessionId: "s".into(),
        RunId: Operation.Origin.RunId.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Store.SessionSnapshot("s").await.unwrap(),
        ModelTools: Default::default(),
        GatewaySelection: None,
        Control: Arc::new(Control::default()),
        ModelControls: None,
    };
    let Messages = vec![TextMessage("User", "frozen input")];
    let Backend = Arc::new(Backend {
        Scheduler: Arc::default(),
        Calls: AtomicUsize::new(0),
        Mode,
        Store: Store.clone(),
    });
    let Route = Call.Route.as_ref().unwrap();
    let GatewayFrozenTarget::Model(Target) = Route
        .Targets
        .iter()
        .find(|Target| ArmillaryGateway::TargetIdentity(Target) == Initial.Decision.Target)
        .unwrap()
    else {
        panic!()
    };
    let Prepared = PreparedModel::Admit(
        Backend.clone(),
        Target,
        &Route.Policy,
        &Route.Route.Requirements,
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &Messages,
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    Call.Intent.RequestDigest = Prepared.RequestDigest().into();
    PrepareRoutedCall(
        &Store,
        &Call,
        RoutedAdmission {
            Bound: None,
            EffectiveRequestDigests: Route
                .Targets
                .iter()
                .map(|Target| {
                    (
                        ArmillaryGateway::TargetId(Target).to_owned(),
                        "c".repeat(64),
                    )
                })
                .collect(),
            AttemptId: "lookup",
            Candidates: &Admissions(),
            Estimates: vec![],
            Execution: Some(ExecutionReservation::ReserveRun {
                Kind: SamplingKind::Main,
                Tokens: 20,
            }),
            NowUnixMs: 1000,
        },
    )
    .await
    .unwrap();
    Store
        .BindGatewayOperationRequest(
            "lookup",
            &RemoteModelRequest::Capture(ArmillaryServerPorts::Inference::ModelRequest {
                Context: &Context,
                Messages: &Messages,
                Tools: &[],
                RemainingTokens: 20,
            }),
        )
        .await
        .unwrap();
    Store.DispatchGatewayAttempt("lookup", 1050).await.unwrap();
    Store
        .CheckpointGatewayOperation("lookup", &Operation, 1051)
        .await
        .unwrap();
    Fixture {
        _Dir: Dir,
        Store,
        Backend,
        Prepared,
        Authority: DispatchAuthority {
            Owner: Call.Intent.Owner,
            Fence: None,
        },
        Context,
    }
}
#[tokio::test]
async fn PendingAndLostRetrievalKeepOriginalSamplingAndNeverResend() {
    for Mode in ["Pending", "lost"] {
        let Fixture = PreparedFixture(Mode).await;
        let Before = Fixture
            .Store
            .Journal("s", &Fixture.Context.RunId)
            .BudgetState()
            .await
            .unwrap();
        for _ in 0..2 {
            let Result = Fixture
                .Prepared
                .RetrieveOperation(
                    Arc::new(Fixture.Store.clone()),
                    "lookup",
                    &Fixture.Authority,
                    &Sink::default(),
                )
                .await;
            if Mode == "Pending" {
                assert!(Result.unwrap().is_none());
            } else {
                assert_eq!(Result.unwrap_err().Code, "Model.Unavailable");
            }
        }
        let After = Fixture
            .Store
            .Journal("s", &Fixture.Context.RunId)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!(
            (Before.Turns, Before.ReservedTokens, Before.DeadlineAt),
            (After.Turns, After.ReservedTokens, After.DeadlineAt)
        );
        assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 2);
        assert!(
            Fixture
                .Store
                .GatewayResponse("lookup")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            Fixture
                .Store
                .GatewayAttempt("lookup")
                .await
                .unwrap()
                .DispatchedAtUnixMs,
            Some(1050)
        );
    }
}
#[tokio::test]
async fn RecoveredCompletionRecordsUsageWithoutReopeningUncertainSendState() {
    let Fixture = PreparedFixture("complete").await;
    Fixture.Store.RecoverGatewayAttempts(1100).await.unwrap();
    let Recorder = Sink::default();
    let Result = Fixture
        .Prepared
        .RetrieveOperation(
            Arc::new(Fixture.Store.clone()),
            "lookup",
            &Fixture.Authority,
            &Recorder,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Result.OutputTokens, 7);
    assert_eq!(Recorder.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        Fixture.Store.GatewayAttempt("lookup").await.unwrap().State,
        GatewayAttemptState::Uncertain
    );
    assert!(
        Fixture
            .Store
            .GatewayResponse("lookup")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        Fixture
            .Prepared
            .RetrieveOperation(
                Arc::new(Fixture.Store.clone()),
                "lookup",
                &Fixture.Authority,
                &Recorder
            )
            .await
            .unwrap_err()
            .Code,
        "Model.OperationContext"
    );
    assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 1);
    Fixture.Store.RecoverGatewayAttempts(1200).await.unwrap();
}
#[tokio::test]
async fn CancelledCompletionIsCostOnlyAndChangedSourceNeverPublishes() {
    for Mode in ["Cancel", "source"] {
        let Fixture = PreparedFixture(Mode).await;
        let Recorder = Sink::default();
        assert!(
            Fixture
                .Prepared
                .RetrieveOperation(
                    Arc::new(Fixture.Store.clone()),
                    "lookup",
                    &Fixture.Authority,
                    &Recorder
                )
                .await
                .is_err()
        );
        assert_eq!(Recorder.0.load(Ordering::SeqCst), 0);
        let Saved = Fixture.Store.GatewayResponse("lookup").await.unwrap();
        if Mode == "Cancel" {
            assert!(Saved.unwrap().Payload.get("RemoteTermination").is_some());
            let Budget = Fixture
                .Store
                .Journal("s", &Fixture.Context.RunId)
                .BudgetState()
                .await
                .unwrap();
            assert_eq!(Budget.OwnTokens, 7);
        } else {
            assert!(Saved.is_none());
        }
    }
}
#[tokio::test]
async fn QueuedLookupRechecksRevocationBeforeTransport() {
    let Fixture = PreparedFixture("complete").await;
    let Permit = Fixture
        .Backend
        .Scheduler
        .Acquire("shared-gpu", 1, &Fixture.Context.Control.Cancel)
        .await
        .unwrap();
    let Recorder = Sink::default();
    let Lookup = Fixture.Prepared.RetrieveOperation(
        Arc::new(Fixture.Store.clone()),
        "lookup",
        &Fixture.Authority,
        &Recorder,
    );
    // Cancel the owner while the lookup waits on the occupied scheduler. Both
    // futures keep running: a lookup still inside its authorization holds the
    // store's write lock, which the cancellation request needs.
    let Cancel = async {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        Fixture
            .Store
            .RequestRunCancel(&Fixture.Context.RunId)
            .await
            .unwrap();
        drop(Permit);
    };
    let (Result, ()) = tokio::join!(Lookup, Cancel);
    assert!(Result.is_err());
    assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn DeadlineAndUserCancelPersistCleanupButHostShutdownDoesNot() {
    for Mode in ["deadline", "User", "shutdown"] {
        let Fixture = PreparedFixture("Wait").await;
        if Mode == "deadline" {
            let Pool = Database(Fixture._Dir.path()).await;
            let Deadline = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
                // Long enough to authorize under load, so the deadline
                // elapses while the provider lookup is waiting.
                + 1000;
            sqlx::query(
                "UPDATE GatewayOperationContexts SET DeadlineMs=? WHERE AttemptId='lookup'",
            )
            .bind(Deadline)
            .execute(&Pool)
            .await
            .unwrap();
            Pool.close().await;
        }
        let Recorder = Sink::default();
        let Lookup = Fixture.Prepared.RetrieveOperation(
            Arc::new(Fixture.Store.clone()),
            "lookup",
            &Fixture.Authority,
            &Recorder,
        );
        let Cancel = async {
            if Mode != "deadline" {
                while Fixture.Backend.Calls.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
                if Mode == "shutdown" {
                    Fixture.Context.Control.Interrupt();
                } else {
                    Fixture.Context.Control.Cancel.cancel();
                }
            }
        };
        let (Result, ()) = tokio::join!(Lookup, Cancel);
        assert!(Result.is_err());
        let Operation = Fixture
            .Store
            .GatewayOperation("lookup")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Operation.CancelReason.as_deref(),
            match Mode {
                "deadline" => Some("DeadlineElapsed"),
                "User" => Some("OwnerCancelled"),
                _ => None,
            }
        );
        assert_eq!(Recorder.0.load(Ordering::SeqCst), 0);
        assert!(
            Fixture
                .Store
                .GatewayResponse("lookup")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn OriginalRunRecoveryRejectsDriftCancellationAndMissingContextWithoutRefill() {
    for Mutation in [
        "None",
        "source",
        "Cancel",
        "deadline",
        "newer",
        "missing_request",
    ] {
        let Fixture = PreparedFixture("complete").await;
        // The shared fixture has an unrelated unsent admission; refund it first.
        Fixture
            .Store
            .CancelPreparedGatewayAttempt("attempt:background", "Fixture.Unsent", 1050)
            .await
            .unwrap();
        let Before = Fixture
            .Store
            .Journal("s", &Fixture.Context.RunId)
            .BudgetState()
            .await
            .unwrap();
        Fixture.Store.Recover().await.unwrap();
        match Mutation {
            "source" => Fixture
                .Store
                .Journal("s", &Fixture.Context.RunId)
                .AppendMessage(&TextMessage("User", "changed after shutdown"))
                .await
                .unwrap(),
            "Cancel" => Fixture
                .Store
                .RequestRunCancel(&Fixture.Context.RunId)
                .await
                .unwrap(),
            "newer" => {
                Fixture
                    .Store
                    .AcceptRun(
                        "s",
                        "newer",
                        &serde_json::from_value(
                            json!({"Input":"another turn","AttemptOf":Fixture.Context.RunId}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "deadline" | "missing_request" => {
                let Pool = Database(Fixture._Dir.path()).await;
                sqlx::query(if Mutation == "deadline" {
                    "UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'"
                } else {
                    "DELETE FROM GatewayOperationRequests WHERE AttemptId='lookup'"
                })
                .execute(&Pool)
                .await
                .unwrap();
                Pool.close().await;
            }
            _ => {}
        }
        let Result = Fixture
            .Store
            .RecoverRemoteRun("s", &Fixture.Context.RunId)
            .await;
        if Mutation == "None" {
            assert_eq!(Result.unwrap().Id, Fixture.Context.RunId);
            assert!(
                Fixture
                    .Store
                    .RecoverRemoteRun("s", &Fixture.Context.RunId)
                    .await
                    .is_err()
            );
            let Pending = Fixture
                .Store
                .Journal("s", &Fixture.Context.RunId)
                .PendingSampling()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(Pending.Tokens, 20);
        } else {
            assert!(Result.is_err(), "{Mutation}");
        }
        let After = Fixture
            .Store
            .Journal("s", &Fixture.Context.RunId)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!(
            (
                Before.Turns,
                Before.LimitTokens,
                Before.ReservedTokens,
                Before.DeadlineAt
            ),
            (
                After.Turns,
                After.LimitTokens,
                After.ReservedTokens,
                After.DeadlineAt
            )
        );
        assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn CleanupOfAcceptedUnpublishedOutputPreservesReceiptAndNeverExecutes() {
    for Expiry in [false, true] {
        let Fixture = PreparedFixture("complete").await;
        let Output = Fixture
            .Prepared
            .RetrieveOperation(
                Arc::new(Fixture.Store.clone()),
                "lookup",
                &Fixture.Authority,
                &Sink::default(),
            )
            .await
            .unwrap()
            .unwrap()
            .IntoMessage()
            .unwrap();
        let Receipt = Fixture
            .Store
            .GatewayResponse("lookup")
            .await
            .unwrap()
            .unwrap();
        if Expiry {
            let Pool = Database(Fixture._Dir.path()).await;
            sqlx::query(
                "UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'",
            )
            .execute(&Pool)
            .await
            .unwrap();
            Pool.close().await;
        } else {
            Fixture
                .Store
                .RequestRunCancel(&Fixture.Context.RunId)
                .await
                .unwrap();
        }
        let Timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        for _ in 0..2 {
            assert!(
                Fixture
                    .Store
                    .AuthorizeGatewayCleanup("lookup", Timestamp)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            Fixture
                .Store
                .GatewayResponse("lookup")
                .await
                .unwrap()
                .unwrap(),
            Receipt
        );
        assert_eq!(
            Fixture.Store.GatewayAttempt("lookup").await.unwrap().State,
            GatewayAttemptState::Settled
        );
        let Journal = Fixture.Store.Journal("s", &Fixture.Context.RunId);
        let Budget = Journal.BudgetState().await.unwrap();
        assert_eq!((Budget.OwnTokens, Budget.ReservedTokens), (7, 60));
        let Reservation = Fixture
            .Store
            .GatewayAttempt("lookup")
            .await
            .unwrap()
            .ExecutionBudget
            .unwrap();
        assert!(
            Journal
                .CommitSampling(
                    &ArmillaryServerPorts::SamplingReservation {
                        Id: Reservation.ReservationId,
                        Tokens: 20
                    },
                    &Output
                )
                .await
                .is_err()
        );
        assert!(
            Journal
                .Messages()
                .await
                .unwrap()
                .iter()
                .all(|Message| Message.Role != "Assistant")
        );
    }
}

#[tokio::test]
async fn CleanupDiscoversExpiryWithoutReopeningOwnerAndPersistsRetryAfterRestart() {
    let Fixture = PreparedFixture("Pending").await;
    assert!(
        Fixture
            .Store
            .AuthorizeGatewayCleanup("lookup", 1200)
            .await
            .unwrap()
            .is_none()
    );
    Fixture
        .Store
        .Journal("s", &Fixture.Context.RunId)
        .AppendMessage(&TextMessage("User", "new context cannot prevent cleanup"))
        .await
        .unwrap();
    let Pool = Database(Fixture._Dir.path()).await;
    sqlx::query("UPDATE GatewayOperationContexts SET DeadlineMs=1 WHERE AttemptId='lookup'")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Remote = Fixture
        .Store
        .AuthorizeGatewayCleanup("lookup", 1200)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Remote.CancelReason.as_deref(), Some("DeadlineElapsed"));
    Fixture
        .Store
        .RecordRemoteCleanup("lookup", Some("Model.Http"), Some(60_000), 1200)
        .await
        .unwrap();
    Fixture.Store.Close().await;
    let Store = Store::Open(Fixture._Dir.path()).await.unwrap();
    assert!(
        Store
            .RemoteCleanupPage(0, 32, 61_199)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        Store.RemoteCleanupPage(0, 32, 61_200).await.unwrap()[0].1,
        "lookup"
    );
    assert_eq!(
        Store
            .GatewayAttempt("lookup")
            .await
            .unwrap()
            .ErrorCode
            .as_deref(),
        Some("Model.CleanupPending")
    );
    assert!(
        Store
            .AuthorizeGatewayOperation("lookup", &Fixture.Authority)
            .await
            .is_err()
    );
    assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn CleanupRetriesTerminalAccountingWithoutCancellingOrQueryingProvider() {
    let Fixture = PreparedFixture("Pending").await;
    let Remote = Fixture
        .Store
        .GatewayOperation("lookup")
        .await
        .unwrap()
        .unwrap();
    let Pool = Database(Fixture._Dir.path()).await;
    sqlx::query("CREATE TRIGGER remoteCostFailure BEFORE UPDATE OF OwnTokens ON AgentBudgetAccounts BEGIN SELECT RAISE(ABORT,'injected cost projection failure'); END").execute(&Pool).await.unwrap();
    Fixture
        .Store
        .TerminateGatewayOperation("lookup", &Termination(&Remote.Operation, Some(7)), 1200)
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Store
            .AuthorizeGatewayCleanup("lookup", 1300)
            .await
            .unwrap_err()
            .Code,
        "Gateway.AccountingPending"
    );
    Fixture
        .Store
        .RecordRemoteCleanup("lookup", Some("Gateway.AccountingPending"), None, 1300)
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Store
            .GatewayAttempt("lookup")
            .await
            .unwrap()
            .ErrorCode
            .as_deref(),
        Some("Gateway.AccountingPending")
    );
    sqlx::query("DROP TRIGGER remoteCostFailure")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    for _ in 0..2 {
        assert!(
            Fixture
                .Store
                .AuthorizeGatewayCleanup("lookup", 4000)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        Fixture.Store.GatewayAttempt("lookup").await.unwrap().State,
        GatewayAttemptState::Settled
    );
    assert!(
        Fixture
            .Store
            .GatewayOperation("lookup")
            .await
            .unwrap()
            .unwrap()
            .CancelReason
            .is_none()
    );
    assert_eq!(
        Fixture
            .Store
            .Journal("s", &Fixture.Context.RunId)
            .BudgetState()
            .await
            .unwrap()
            .OwnTokens,
        7
    );
    assert_eq!(Fixture.Backend.Calls.load(Ordering::SeqCst), 0);
}
