use super::*;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn QuotaOutputReservationCannotUnderstateTheCompiledNativeLimit() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Target = Target("a", "brain");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers,
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Snapshot = FixtureRoute(&Store, &Prepared, &Target.Id).await;
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    Store.PublishGatewayConfiguration(&Publish("Quotas",json!({"Id":"account","Revision":1,"Enabled":true,"Limits":[{"Id":"Output","Metric":"Output","Unit":"Token","Limit":"100","PeriodSeconds":60,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}))).await.unwrap();
    let mut InstancePolicy = Target.InstancePolicy.clone();
    InstancePolicy.Revision = 2;
    InstancePolicy.QuotaGroup = Some(ConfigRef {
        Id: "account".into(),
    });
    Store.PublishGatewayConfiguration(&serde_json::from_value(json!({"OperationId":"bind-account","ExpectedRevision":1,"Configuration":{"Kind":"InstancePolicies","Value":InstancePolicy}})).unwrap()).await.unwrap();
    let Attempt = FixtureAdmission(
        &Store,
        &Prepared,
        Snapshot,
        RunIntent(&Context, &Prepared, "understated", GatewayPurpose::Generate),
        vec![QuotaEstimate {
            Group: VersionRef {
                Id: "account".into(),
                Revision: 1,
            },
            LimitId: "Output".into(),
            Quantity: "1".into(),
        }],
        Some(3),
    )
    .await;
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()),&Attempt.AttemptId,ModelPhase::Generate).await,Err(Error) if Error.Code=="Gateway.QuotaEstimate")
    );
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 0);
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Attempt.AttemptId, "Gateway.QuotaEstimate", 1100)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn WorkerGrantsRequireTheJournalFenceAndRecheckBeforeEnteringDriver() {
    let (Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Target = Target("a", "brain");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers,
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Request:AgentStartRequest=serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Context.RunId},"Budget":{"MaxTurns":4,"MaxOutputTokens":100,"MaxTokensPerTurn":60,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Agent = Store.AcceptAgent("s", "worker", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Agent.AgentId, &Agent.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
        .await
        .unwrap();
    let Authority = Journal.GatewayAuthority();
    for (Id, Valid) in [("worker-measure", true), ("stale-before-driver", false)] {
        let Intent = GatewayCallIntent {
            CallId: Id.into(),
            Owner: Authority.Owner.clone(),
            ExecutionFence: Authority.Fence.clone(),
            Consumer: "main".into(),
            Purpose: GatewayPurpose::Measure,
            RequestDigest: Prepared.RequestDigest().into(),
            CreatedAtUnixMs: 1000,
        };
        let Attempt = FixtureAdmission(
            &Store,
            &Prepared,
            FixtureRoute(&Store, &Prepared, &Target.Id).await,
            Intent,
            vec![],
            None,
        )
        .await;
        assert!(
            matches!(Prepared.Grant(Arc::new(Store.clone()),&Attempt.AttemptId,ModelPhase::Measure).await,Err(Error) if Error.Code=="Gateway.ExecutionFence")
        );
        let mut Wrong = Authority.clone();
        Wrong.Fence.as_mut().unwrap().Epoch += 1;
        assert!(
            Prepared
                .GrantFor(
                    Arc::new(Store.clone()),
                    &Attempt.AttemptId,
                    ModelPhase::Measure,
                    &Wrong
                )
                .await
                .is_err()
        );
        let Grant = Prepared
            .GrantFor(
                Arc::new(Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Measure,
                &Authority,
            )
            .await
            .unwrap();
        if Valid {
            Prepared.Measure(Grant).await.unwrap();
        } else {
            let Pool = sqlx::SqlitePool::connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(Dir.path().join("armillarium.sqlite3")),
            )
            .await
            .unwrap();
            sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
                .bind(&Agent.ExecutionId)
                .execute(&Pool)
                .await
                .unwrap();
            assert_eq!(
                Prepared.Measure(Grant).await.unwrap_err().Code,
                "Gateway.ExecutionFence"
            );
        }
    }
    assert_eq!(Native.Bodies.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn QueueFullTimeoutCancelAndDroppedFutureRefundUnsentBudget() {
    for Mode in ["Full", "Timeout", "Cancel", "drop"] {
        let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
        let Target = Target("a", "brain");
        let mut Policy = Policy();
        Policy.MaxQueued = if Mode == "Full" { 0 } else { 1 };
        Policy.MaxQueueMs = if Mode == "Timeout" { 30 } else { 2000 };
        PersistTarget(&Store, &Target, &Policy, &Requirements()).await;
        let Prepared = Arc::new(
            PreparedModel::Admit(
                Drivers.clone(),
                &Target,
                &Policy,
                &Requirements(),
                ModelInput {
                    Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
                    Messages: &[],
                    Tools: &[],
                    Remaining: 20,
                },
            )
            .unwrap(),
        );
        let Admitted = AdmitAttempt(
            &Store,
            &Context,
            &Prepared,
            "Measure",
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let Grant = Prepared
            .Grant(
                Arc::new(Store.clone()),
                &Admitted.AttemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        Prepared.Measure(Grant).await.unwrap();
        let Attempt = AdmitAttempt(
            &Store,
            &Context,
            &Prepared,
            "Generate",
            GatewayPurpose::Generate,
            Some(3),
        )
        .await;
        let Occupied = Drivers
            .Transport
            .Scheduler
            .Acquire("gpu", 1, &CancellationToken::new())
            .await
            .unwrap();
        let Task = {
            let Prepared = Prepared.clone();
            let Ledger = Arc::new(Store.clone());
            let Id = Attempt.AttemptId.clone();
            tokio::spawn(async move { Prepared.Grant(Ledger, &Id, ModelPhase::Generate).await })
        };
        if Mode == "Cancel" || Mode == "drop" {
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert!(!Task.is_finished());
            if Mode == "Cancel" {
                Context.Control.Cancel.cancel();
            } else {
                Task.abort();
            }
        }
        if Mode == "drop" {
            assert!(matches!(Task.await, Err(Error) if Error.is_cancelled()));
        } else {
            let Result = Task.await.unwrap();
            let Error = match Result {
                Err(Error) => Error,
                Ok(_) => panic!("queued request was sent"),
            };
            assert_eq!(
                Error.Code,
                match Mode {
                    "Full" => "Gateway.QueueFull",
                    "Timeout" => "Gateway.QueueTimeout",
                    _ => "Run.Cancelled",
                }
            );
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if Store
                    .GatewayAttempt(&Attempt.AttemptId)
                    .await
                    .unwrap()
                    .State
                    == GatewayAttemptState::Cancelled
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let Budget = Store
            .Journal("s", &Context.RunId)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!(Budget.ChargedTokens(), 0);
        assert_eq!(Budget.Turns, 1);
        assert_eq!(Native.Calls.load(Ordering::SeqCst), 0);
        drop(Occupied);
        Drivers
            .Transport
            .Scheduler
            .AcquireBounded("gpu", 1, 0, 50, &CancellationToken::new())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn QueueCapacityIsSharedAndAbortedWaitersReleaseTheirSlot() {
    let Scheduler = Arc::new(ArmillaryServerPorts::ResourceScheduler::default());
    let Occupied = Scheduler
        .Acquire("gpu", 1, &CancellationToken::new())
        .await
        .unwrap();
    let Task = {
        let Scheduler = Scheduler.clone();
        tokio::spawn(async move {
            Scheduler
                .AcquireBounded("gpu", 1, 1, 2000, &CancellationToken::new())
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!Task.is_finished());
    assert!(
        matches!(Scheduler.AcquireBounded("gpu",1,1,2000,&CancellationToken::new()).await,Err(Error) if Error.Code=="Gateway.QueueFull")
    );
    Task.abort();
    assert!(Task.await.is_err());
    // A new waiter reaches the deadline instead of inheriting a leaked queue slot.
    assert!(
        matches!(Scheduler.AcquireBounded("gpu",1,1,20,&CancellationToken::new()).await,Err(Error) if Error.Code=="Gateway.QueueTimeout")
    );
    drop(Occupied);
    Scheduler
        .AcquireBounded("gpu", 1, 0, 50, &CancellationToken::new())
        .await
        .unwrap();
}

#[tokio::test]
async fn DeadlineExpiringWhileWaitingRefundsWithoutNativeSend() {
    let (Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Target = Target("a", "brain");
    let mut Policy = Policy();
    Policy.MaxQueueMs = 2000;
    PersistTarget(&Store, &Target, &Policy, &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &Target,
        &Policy,
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let Occupied = Drivers
        .Transport
        .Scheduler
        .Acquire("gpu", 1, &CancellationToken::new())
        .await
        .unwrap();
    let Request = Prepared.Grant(
        Arc::new(Store.clone()),
        &Attempt.AttemptId,
        ModelPhase::Generate,
    );
    tokio::pin!(Request);
    tokio::select! {biased; _=&mut Request=>panic!("GPU slot was not held"), _=tokio::time::sleep(Duration::from_millis(15))=>{}}
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z' WHERE Id=?")
        .bind(&Attempt.ExecutionBudget.as_ref().unwrap().AccountId)
        .execute(&Pool)
        .await
        .unwrap();
    drop(Occupied);
    assert!(matches!(Request.await,Err(Error) if Error.Code=="Budget.Timeout"));
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
    assert_eq!(
        Store
            .Journal("s", &Context.RunId)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        0
    );
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn MeasuredGenerationReservesOnceSettlesReportedUsageAndRefusesBeforeSend() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let mut Target = Target("a", "rate-report");
    Target.InstancePolicy.Rate=Some(serde_json::from_value(json!({"RequestsPerMinute":1,"InputTokensPerMinute":20,"OutputTokensPerMinute":6,"Concurrent":1})).unwrap());
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Ledger = Arc::new(Store.clone());
    let Read = || {
        Drivers
            .Transport
            .Scheduler
            .RateReadings(GatewayRateQuery {
                Offset: 0,
                Limit: 10,
            })
            .Items
    };
    let M = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(Ledger.clone(), &M.AttemptId, ModelPhase::Measure)
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    assert!(Read().is_empty());
    let First = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "first",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let Grant = Prepared
        .Grant(Ledger.clone(), &First.AttemptId, ModelPhase::Generate)
        .await
        .unwrap();
    let Usage = Read().remove(0).Usage;
    assert_eq!(
        (
            Usage.RequestsPerMinute,
            Usage.InputTokensPerMinute,
            Usage.OutputTokensPerMinute,
            Usage.Concurrent
        ),
        (1, 10, 3, 1)
    );
    Prepared
        .Generate(
            Grant,
            &Events {
                Store: Store.clone(),
                Attempt: First.AttemptId,
            },
        )
        .await
        .unwrap();
    let Usage = Read().remove(0).Usage;
    assert_eq!((Usage.OutputTokensPerMinute, Usage.Concurrent), (2, 0));
    let Next = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "next",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let Error = Prepared
        .Grant(Ledger, &Next.AttemptId, ModelPhase::Generate)
        .await
        .err()
        .unwrap();
    assert_eq!(Error.Code, "Gateway.RateLimited");
    assert_eq!(Error.Params["Limiter"]["Measure"], "RequestsPerMinute");
    assert_eq!(FaultHttpStatus(&ClassifyFault(&Error.Code)), 429);
    let Refused = Store.GatewayAttempt(&Next.AttemptId).await.unwrap();
    assert_eq!(Refused.State, GatewayAttemptState::Cancelled);
    assert!(Refused.DispatchedAtUnixMs.is_none());
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 1);
}
