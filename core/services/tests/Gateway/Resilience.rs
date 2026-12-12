use super::*;

fn Time() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn ChatTarget(Drivers: &ModelDrivers, Id: &str, Endpoint: String) -> GatewayFrozenModelTarget {
    let mut Target = Target(Id, "local-brain");
    Target.Model.Instance.Endpoint = Endpoint;
    VllmTarget(&mut Target, Drivers);
    Target
}

#[tokio::test]
async fn RealConnectFailureRefundsThenExplicitFallbackUsesSameNativePipeline() {
    let (_Dir, Store, Context, Drivers, _) = Fixture().await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Closed = format!("http://{}/v1", Listener.local_addr().unwrap());
    drop(Listener);
    let (Url, Calls, Server) = Http().await;
    let Targets = vec![
        ChatTarget(&Drivers, "closed", Closed),
        ChatTarget(&Drivers, "working", Url),
    ];
    let mut Policy = Policy();
    Policy.Retry.MaxAttempts = 2;
    Policy.Retry.AllowFallback = true;
    Policy.Retry.BackoffMs = Some(0);
    let mut NativeRequirements = Requirements();
    NativeRequirements.Profiles.clear();
    for Target in &Targets {
        PersistTarget(&Store, Target, &Policy, &NativeRequirements).await;
    }
    let Route: GatewayRoute = serde_json::from_value(json!({"Id":"resilience","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"Priority","Policy":{"Id":"local","Revision":1},"Requirements":NativeRequirements,"Candidates":Targets.iter().enumerate().map(|(Index,Target)|json!({"Id":Target.Id,"Target":{"Kind":"Model","Reference":{"Id":Target.Id,"Revision":1}},"Priority":Index,"Weight":1})).collect::<Vec<_>>()})).unwrap();
    Store
        .PublishGatewayConfiguration(&Publish("Routes", json!(Route)))
        .await
        .unwrap();
    let Snapshot = GatewayRouteSnapshot {
        Route,
        Policy,
        Targets: Targets
            .into_iter()
            .map(GatewayFrozenTarget::Model)
            .collect(),
    };
    let Messages = [TextMessage("User", "hello")];
    let Pool = AdmitModelRoute(
        Drivers,
        &Snapshot,
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &Messages,
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    for (Id, Prepared) in &Pool.Prepared {
        let Admitted = AdmitAttempt(
            &Store,
            &Context,
            Prepared,
            &format!("m-{Id}"),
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
    }
    let Call = CallSpec {
        SelectionId: None,
        Intent: GatewayCallIntent {
            ExecutionFence: None,
            CallId: "connect-fallback".into(),
            Owner: GatewayCallOwner::Run(GatewayRunOwner {
                Kind: "Run".into(),
                SessionId: Context.SessionId.clone(),
                RunId: Context.RunId.clone(),
                AgentExecutionId: None,
            }),
            Consumer: "main".into(),
            Purpose: GatewayPurpose::Generate,
            RequestDigest: Pool.Prepared["closed"].RequestDigest().into(),
            CreatedAtUnixMs: Time(),
        },
        Route: Some(Snapshot),
        FixedTarget: None,
    };
    let Request = |Id: &'static str| RoutedAdmission {
        Bound: None,
        AttemptId: Id,
        Candidates: &Pool.Admissions,
        Estimates: vec![],
        Execution: Some(ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens: 20,
        }),
        NowUnixMs: Time(),
        EffectiveRequestDigests: Pool.EffectiveRequestDigests(),
    };
    let First = PrepareRoutedCall(&Store, &Call, Request("connect-first"))
        .await
        .unwrap();
    let Prepared = &Pool.Prepared["closed"];
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &First.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Error = Prepared
        .Generate(
            Grant,
            &Events {
                Store: Store.clone(),
                Attempt: First.AttemptId.clone(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Model.Unavailable");
    let Saved = Store.GatewayAttempt(&First.AttemptId).await.unwrap();
    assert_eq!(Saved.DispatchEvidence, GatewayDispatchEvidence::NotSent);
    assert_eq!(Calls.Chat.load(Ordering::SeqCst), 0);
    let Next = PrepareRoutedRetry(&Store, &Call, Request("connect-second"), "working")
        .await
        .unwrap();
    let Prepared = &Pool.Prepared["working"];
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Next.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Result = Prepared
        .Generate(
            Grant,
            &Events {
                Store: Store.clone(),
                Attempt: Next.AttemptId.clone(),
            },
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Context.RunId)
        .CommitSampling(
            &SamplingReservation {
                Id: Next.AttemptId.clone(),
                Tokens: 20,
            },
            &Result,
        )
        .await
        .unwrap();
    assert_eq!(Calls.Chat.load(Ordering::SeqCst), 1);
    assert_eq!(
        Store.GatewayAttempt(&Next.AttemptId).await.unwrap().State,
        GatewayAttemptState::Settled
    );
    assert!(
        Prepared
            .Grant(
                Arc::new(Store.clone()),
                &Next.AttemptId,
                ModelPhase::Generate
            )
            .await
            .is_err()
    );
    Server.abort();
}

#[tokio::test]
async fn Http429SettlesAsNotExecutedAndPersistsRetryAfterWithoutAnAutomaticSend() {
    let (_Dir, Store, Context, Drivers, _) = Fixture().await;
    let Calls = Arc::new(AtomicUsize::new(0));
    let Count = Calls.clone();
    let Router = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let Count = Count.clone();
            async move {
                Count.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "30")],
                    "limited",
                )
            }
        }),
    );
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}/v1", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    // 429 proves non-execution only for a provider that documents it as a
    // refusal; DeepSeek does.
    let mut Target = ChatTarget(&Drivers, "limited", Url);
    NativeTarget(&mut Target, &Drivers, "DeepSeek");
    let mut NativeRequirements = Requirements();
    NativeRequirements.Profiles.clear();
    PersistTarget(&Store, &Target, &Policy(), &NativeRequirements).await;
    let Prepared = PreparedModel::Admit(
        Drivers,
        &Target,
        &Policy(),
        &NativeRequirements,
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
        "rate-measure",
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
        "rate-generate",
        GatewayPurpose::Generate,
        Some(20),
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Attempt.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Before = Time();
    assert_eq!(
        Prepared
            .Generate(
                Grant,
                &Events {
                    Store: Store.clone(),
                    Attempt: Attempt.AttemptId.clone()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Model.Http"
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    assert!(
        Store
            .GatewayHealth(&Prepared.Target().Instance, Time())
            .await
            .unwrap()
            .CooldownUntilMs
            .unwrap()
            >= Before + 30000
    );
    assert_eq!(Calls.load(Ordering::SeqCst), 1);
    Server.abort();
}
