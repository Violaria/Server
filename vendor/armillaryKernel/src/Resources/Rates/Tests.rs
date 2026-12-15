use super::*;
use serde_json::json;
use tokio::time::advance;

fn Policy() -> GatewayPolicy {
    serde_json::from_value(json!({"Id":"q","Revision":1,"MaxQueueMs":50,"MaxQueued":4,"Retry":{"MaxAttempts":1,"AllowFallback":false}})).unwrap()
}
fn Instance(Rate: serde_json::Value) -> GatewayInstancePolicy {
    serde_json::from_value(
        json!({"Id":"p","Revision":1,"Instance":{"Id":"i"},"Enabled":true,"Rate":Rate}),
    )
    .unwrap()
}
fn Request<'a>(
    I: &'a GatewayInstancePolicy,
    P: &'a GatewayPolicy,
    C: &'a CancellationToken,
) -> GatewayAdmission<'a> {
    GatewayAdmission {
        Group: "shared",
        Capacity: 10,
        Job: None,
        Policy: P,
        Instance: I,
        Principal: None,
        Charge: RateCharge {
            Input: 4,
            Output: 8,
        },
        Interactive: true,
        Cancel: C,
    }
}
fn Read(S: &ResourceScheduler) -> Vec<GatewayRateReading> {
    S.RateReadings(GatewayRateQuery {
        Offset: 0,
        Limit: 100,
    })
    .Items
}

#[tokio::test(start_paused = true)]
async fn SlidingBucketsAndLateSettlementKeepTheOriginalSecond() {
    let S = ResourceScheduler::default();
    let (I, P, C) = (
        Instance(json!({"RequestsPerMinute":2,"OutputTokensPerMinute":10})),
        Policy(),
        CancellationToken::new(),
    );
    let mut A = S.AcquireGateway(Request(&I, &P, &C)).await.unwrap();
    A.CommitRate("a");
    drop(A);
    let Error = S.AcquireGateway(Request(&I, &P, &C)).await.err().unwrap();
    assert_eq!(Error.Code, "Gateway.RateLimited");
    assert_eq!(Error.Params["Limiter"]["Measure"], "OutputTokensPerMinute");
    assert!(Error.Params["RetryAfterMs"].as_u64().unwrap() > 59000);
    advance(Duration::from_secs(12)).await;
    S.SettleRate("a", 2);
    S.SettleRate("a", 5);
    let mut B = S.AcquireGateway(Request(&I, &P, &C)).await.unwrap();
    B.CommitRate("b");
    drop(B);
    assert_eq!(Read(&S)[0].Usage.OutputTokensPerMinute, 10);
    advance(Duration::from_secs(48)).await;
    S.SettleRate("a", 0);
    let Usage = Read(&S).remove(0).Usage;
    assert_eq!(
        (
            Usage.RequestsPerMinute,
            Usage.InputTokensPerMinute,
            Usage.OutputTokensPerMinute
        ),
        (1, 4, 8)
    );
    advance(Duration::from_secs(12)).await;
    assert!(Read(&S).is_empty());
}

#[tokio::test(start_paused = true)]
async fn PrincipalDenialNeverConsumesTheOtherWindow() {
    let S = ResourceScheduler::default();
    let (mut I, P, C) = (
        Instance(json!({"Concurrent":4})),
        Policy(),
        CancellationToken::new(),
    );
    let Principal =
        serde_json::from_value::<GatewayRateLimit>(json!({"InputTokensPerMinute":5})).unwrap();
    let mut First = Request(&I, &P, &C);
    First.Principal = Some(("alice".into(), Principal.clone()));
    let mut Lease = S.AcquireGateway(First).await.unwrap();
    Lease.CommitRate("a");
    drop(Lease);
    I.Revision = 2;
    let mut Next = Request(&I, &P, &C);
    Next.Principal = Some(("alice".into(), Principal));
    let Error = S.AcquireGateway(Next).await.err().unwrap();
    assert_eq!(
        Error.Params["Limiter"],
        json!({"Scope":"Principal","Id":"alice","Measure":"InputTokensPerMinute"})
    );
    assert_eq!(Read(&S).len(), 2);
    let Unsent = S.AcquireGateway(Request(&I, &P, &C)).await.unwrap();
    assert_eq!(Read(&S).len(), 3);
    drop(Unsent);
    assert_eq!(Read(&S)[1].Usage.RequestsPerMinute, 0);
    assert_eq!(Read(&S)[2].Usage.InputTokensPerMinute, 4);
}

#[tokio::test(start_paused = true)]
async fn FourOfEightBackgroundCallsWaitLocallyAndCancelReleasesTheQueue() {
    let S = Arc::new(ResourceScheduler::default());
    let (I, P, C) = (
        Instance(json!({"Concurrent":4})),
        Policy(),
        CancellationToken::new(),
    );
    let mut Running = Vec::new();
    for N in 0..4 {
        let mut Permit = S.AcquireGateway(Request(&I, &P, &C)).await.unwrap();
        Permit.CommitRate(&N.to_string());
        Running.push(Permit);
    }
    let Spawn = |C: CancellationToken| {
        let (S, I, P) = (S.clone(), I.clone(), P.clone());
        tokio::spawn(async move {
            let mut R = Request(&I, &P, &C);
            R.Interactive = false;
            S.AcquireGateway(R).await
        })
    };
    let Stop = C.child_token();
    let Cancelled = Spawn(Stop.clone());
    let mut Waiting: Vec<_> = (0..3).map(|_| Spawn(C.clone())).collect();
    tokio::task::yield_now().await;
    advance(Duration::from_millis(100)).await;
    let Group = &S.Observe().await[0];
    assert_eq!((Group.Queued, Group.Available), (4, 6));
    let Error = S.AcquireGateway(Request(&I, &P, &C)).await.err().unwrap();
    assert_eq!(Error.Code, "Gateway.RateLimited");
    assert_eq!(Error.Params["Limiter"]["Measure"], "Concurrent");
    Stop.cancel();
    assert_eq!(
        Cancelled.await.unwrap().err().unwrap().Code,
        "Run.Cancelled"
    );
    Waiting.push(Spawn(C.clone()));
    tokio::task::yield_now().await;
    drop(Running);
    let mut Active = Vec::new();
    for Task in Waiting {
        Active.push(Task.await.unwrap().unwrap());
    }
    assert_eq!(Read(&S)[0].Usage.Concurrent, 4);
    assert_eq!(S.Observe().await[0].Queued, 0);
}

#[tokio::test(start_paused = true)]
async fn BackgroundWaitsForExpiryAndAnOversizedCallDoesNotWait() {
    let S = ResourceScheduler::default();
    let (I, P, C) = (
        Instance(json!({"RequestsPerMinute":1,"InputTokensPerMinute":4})),
        Policy(),
        CancellationToken::new(),
    );
    let mut A = S.AcquireGateway(Request(&I, &P, &C)).await.unwrap();
    A.CommitRate("a");
    drop(A);
    let Started = Instant::now();
    let mut R = Request(&I, &P, &C);
    R.Charge.Input = 5;
    let Error = S.AcquireGateway(R).await.err().unwrap();
    assert_eq!(Error.Params["RetryAfterMs"], 0);
    assert_eq!(Started.elapsed(), Duration::ZERO);
    let mut R = Request(&I, &P, &C);
    R.Interactive = false;
    let _Permit = S.AcquireGateway(R).await.unwrap();
    assert_eq!(Started.elapsed().as_secs(), 60);
}
