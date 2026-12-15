//! Eight independent Agent journals compete for four account slots on an
//! eight-lane resource. Hold each model response until its wave is observed.
use super::*;
use ArmillaryServerPorts::AgentJournal;
use tokio::sync::Semaphore;

struct Gate {
    Entered: Semaphore,
    Release: Semaphore,
}
#[async_trait]
impl EventSink for Gate {
    async fn Emit(&self, Kind: &str, _: Value) -> Result<()> {
        if Kind == "Model.Text" {
            self.Entered.add_permits(1);
            self.Release.acquire().await.unwrap().forget();
        }
        Ok(())
    }
}

#[tokio::test]
async fn EightAgentsDispatchInTwoWavesWithoutProviderRejection() {
    let (_Dir, Store, Context, Drivers, Native) = FixtureWith(|Snapshot| {
        let Policy = Snapshot.Recipe.Agents.as_mut().unwrap();
        Policy.MaxAgents = 8;
        Policy.MaxActiveExecutions = 8;
    })
    .await;
    let mut Target = Target("a", "brain");
    Target.Model.Instance.MaxConcurrency = 8;
    Target.InstancePolicy.Rate = Some(serde_json::from_value(json!({"Concurrent":4})).unwrap());
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Ledger = Arc::new(Store);
    let Gate = Arc::new(Gate {
        Entered: Semaphore::new(0),
        Release: Semaphore::new(0),
    });
    let Request:AgentStartRequest=serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Context.RunId},"Budget":{"MaxTurns":4,"MaxOutputTokens":100,"MaxTokensPerTurn":60,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let mut Ready = Vec::new();
    for N in 0..8 {
        let Agent = Ledger
            .AcceptAgent("s", &format!("worker-{N}"), &Request)
            .await
            .unwrap();
        Ledger
            .ClaimAgentExecution("s", &Agent.AgentId, &Agent.ExecutionId)
            .await
            .unwrap();
        let Journal = Ledger
            .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
            .await
            .unwrap();
        let Authority = Journal.GatewayAuthority();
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
        let Intent = |Purpose| GatewayCallIntent {
            CallId: format!("burst-{N}-{Purpose:?}"),
            Owner: Authority.Owner.clone(),
            ExecutionFence: Authority.Fence.clone(),
            Consumer: "Epicycle".into(),
            Purpose,
            RequestDigest: Prepared.RequestDigest().into(),
            CreatedAtUnixMs: 1000,
        };
        let Route = FixtureRoute(&Ledger, &Prepared, &Target.Id).await;
        let Measure = FixtureAdmission(
            &Ledger,
            &Prepared,
            Route.clone(),
            Intent(GatewayPurpose::Measure),
            vec![],
            None,
        )
        .await;
        let Grant = Prepared
            .GrantFor(
                Ledger.clone(),
                &Measure.AttemptId,
                ModelPhase::Measure,
                &Authority,
            )
            .await
            .unwrap();
        Prepared.Measure(Grant).await.unwrap();
        let Reservation = Journal.ReserveModel(3).await.unwrap();
        let Generate = AdmitWithReservation(
            &Ledger,
            &Prepared,
            Route,
            Intent(GatewayPurpose::Generate),
            vec![],
            Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
                AccountId: format!("agent:{}", Agent.ExecutionId),
                ReservationId: Reservation,
                ReservedOutputTokens: 3,
            })),
        )
        .await;
        Ready.push((Prepared, Authority, Generate.AttemptId));
    }
    let mut Tasks = tokio::task::JoinSet::new();
    for (Prepared, Authority, Id) in Ready {
        let (Gate, Ledger) = (Gate.clone(), Ledger.clone());
        Tasks.spawn(async move {
            let Grant = Prepared
                .GrantFor(Ledger, &Id, ModelPhase::Generate, &Authority)
                .await?;
            Prepared.Generate(Grant, Gate.as_ref()).await
        });
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        Gate.Entered.acquire_many(4).await.unwrap().forget();
        let Scheduler = &Drivers.Transport.Scheduler;
        while Scheduler.Observe().await[0].Queued != 4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(Native.Calls.load(Ordering::SeqCst), 4);
        assert_eq!(Scheduler.Observe().await[0].Available, 4);
        Gate.Release.add_permits(4);
        Gate.Entered.acquire_many(4).await.unwrap().forget();
        assert_eq!(Native.Calls.load(Ordering::SeqCst), 8);
        Gate.Release.add_permits(4);
        while let Some(Task) = Tasks.join_next().await {
            Task.unwrap().unwrap();
        }
        let Readings = Scheduler.RateReadings(GatewayRateQuery {
            Offset: 0,
            Limit: 10,
        });
        assert_eq!(Readings.Items[0].Usage.RequestsPerMinute, 8);
        assert_eq!(Readings.Items[0].Usage.Concurrent, 0);
    })
    .await
    .unwrap();
}
