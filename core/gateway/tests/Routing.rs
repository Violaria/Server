use ArmillaryGateway::*;
use ArmillaryProtocol::*;
use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn Snapshot(Strategy: &str) -> GatewayRouteSnapshot {
    let Policy = json!({"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16});
    let mut Candidates = Vec::new();
    let mut Targets = Vec::new();
    for (Id, Weight, Priority) in [("a", 2, 1), ("b", 1, 0)] {
        let Reference = json!({"Id":Id});
        let Binding = json!({"Id":Id,"Revision":1,"Instance":Reference,"ProviderModel":"same-model","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{"native_extension":{"opaque":true}},"Recipe":{"Version":"1","Profile":"Agent"}});
        let Instance = json!({"Id":Id,"Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:8000","SecretRef":Id,"ResourceGroup":"shared-gpu","MaxConcurrency":1,"Parameters":{"contextMeter":"Utf8Estimate"}});
        Candidates.push(json!({"Id":Id,"Target":{"Kind":"Model","Reference":Reference},"Weight":Weight,"Priority":Priority}));
        Targets.push(json!({"Id":Id,"Kind":"Model","Model":{"Binding":Binding,"Instance":Instance},"DriverDigest":"a".repeat(64),"InstancePolicy":{"Id":Id,"Revision":1,"Instance":Reference,"Enabled":true}}));
    }
    serde_json::from_value(json!({"Route":{"Id":"main","Revision":1,"Enabled":true,"Aliases":["brain"],"Strategy":Strategy,"Policy":{"Id":"local","Revision":1},"Requirements":{"Capabilities":["Chat"],"Profiles":[],"ContinuationFormats":[]},"Candidates":Candidates},"Policy":Policy,"Targets":Targets})).unwrap()
}

fn Admissions() -> Vec<CandidateAdmission> {
    ["a", "b"]
        .into_iter()
        .map(|Id| CandidateAdmission {
            Id: Id.into(),
            Rejection: None,
        })
        .collect()
}
fn Select(
    Snapshot: &GatewayRouteSnapshot,
    Ordinal: u64,
    Admissions: &[CandidateAdmission],
) -> ArmillaryServerPorts::Result<GatewayRouteDecision> {
    SelectTarget(
        Snapshot,
        Admissions,
        DecisionContext {
            CallId: "Call",
            AttemptId: "attempt",
            Consumer: "main",
            Ordinal,
            NowUnixMs: 1000,
        },
    )
}

#[test]
fn PriorityRoundRobinAndWeightingAreDeterministicNotRetries() {
    let Admissions = Admissions();
    assert_eq!(
        Select(&Snapshot("Priority"), 0, &Admissions)
            .unwrap()
            .Target
            .Instance
            .Id,
        "b"
    );
    let Round = Snapshot("RoundRobin");
    assert_eq!(
        (0..4)
            .map(|Index| Select(&Round, Index, &Admissions)
                .unwrap()
                .Target
                .Instance
                .Id)
            .collect::<Vec<_>>(),
        ["a", "b", "a", "b"]
    );
    let Weighted = Snapshot("Weighted");
    assert_eq!(
        (0..6)
            .map(|Index| Select(&Weighted, Index, &Admissions)
                .unwrap()
                .Target
                .Instance
                .Id)
            .collect::<Vec<_>>(),
        ["a", "a", "b", "a", "a", "b"]
    );
    assert_eq!(
        Select(&Weighted, 9007199254740991, &Admissions).unwrap(),
        Select(&Weighted, 9007199254740991, &Admissions).unwrap()
    );
    assert_eq!(Weighted.Policy.Retry.MaxAttempts, 1);
}

#[test]
fn CandidateRefusalsDoNotCreateAnUnlistedFallback() {
    let mut Snapshot = Snapshot("Priority");
    let mut Admissions = Admissions();
    Admissions[1].Rejection = Some(GatewayRejection::Continuation);
    let Decision = Select(&Snapshot, 0, &Admissions).unwrap();
    assert_eq!(Decision.Target.Instance.Id, "a");
    assert_eq!(
        Decision.Candidates[1].Reason,
        Some(GatewayRejection::Continuation)
    );
    if let GatewayFrozenTarget::Model(Target) = &mut Snapshot.Targets[0] {
        Target.InstancePolicy.Enabled = false;
    }
    let Error = Select(&Snapshot, 0, &Admissions).unwrap_err();
    assert_eq!(Error.Code, "Gateway.NoAdmissibleTarget");
    assert_eq!(Error.Params["Candidates"][0]["Reason"], "Disabled");
}

#[test]
fn NoCandidateMaySkipAdmissionAndDisabledInstancesFail() {
    let Snapshot = Snapshot("Priority");
    let Admissions = Admissions();
    assert!(Select(&Snapshot, 0, &Admissions[..1]).is_err());
    let mut Snapshot = Snapshot;
    for Target in &mut Snapshot.Targets {
        if let GatewayFrozenTarget::Model(Target) = Target {
            Target.InstancePolicy.Enabled = false;
        }
    }
    assert_eq!(
        Select(&Snapshot, 0, &Admissions).unwrap_err().Code,
        "Gateway.NoAdmissibleTarget"
    );
}

#[test]
fn FrozenTargetClosureAndNativeJsonArePreserved() {
    let Snapshot = Snapshot("Weighted");
    let Serialized = json!(Snapshot);
    ValidateSnapshot(&Snapshot).unwrap();
    let Decision = Select(&Snapshot, 0, &Admissions()).unwrap();
    assert_eq!(json!(Snapshot), Serialized);
    assert_eq!(Decision.Target.Instance.Id, "a");
    let mut Mismatched = Snapshot.clone();
    if let GatewayFrozenTarget::Model(Target) = &mut Mismatched.Targets[0] {
        Target.Model.Binding.Instance.Id = "b".into();
    }
    assert!(ValidateSnapshot(&Mismatched).is_err());
    let mut Missing = Snapshot.clone();
    Missing.Targets.pop();
    assert!(ValidateSnapshot(&Missing).is_err());
    // The route names its policy by ID; the frozen policy must be that one.
    let mut Policy = Snapshot;
    Policy.Policy.Id = "other".into();
    assert!(ValidateSnapshot(&Policy).is_err());
}

async fn Publish(Store: &Store, Operation: &str, Kind: &str, Value: Value) {
    let Request=serde_json::from_value(json!({"OperationId":Operation,"ExpectedRevision":Value["Revision"].as_u64().unwrap()-1,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap();
    Store.PublishGatewayConfiguration(&Request).await.unwrap();
}
async fn Seed(Store: &Store) -> GatewayRouteSnapshot {
    let Snapshot = Snapshot("Priority");
    for Target in &Snapshot.Targets {
        if let GatewayFrozenTarget::Model(Target) = Target {
            Store
                .PublishConfig("Instances", 0, json!(Target.Model.Instance))
                .await
                .unwrap();
            Store
                .PublishConfig("Bindings", 0, json!(Target.Model.Binding))
                .await
                .unwrap();
        }
    }
    Publish(Store, "policy", "Policies", json!(Snapshot.Policy)).await;
    Publish(Store, "route", "Routes", json!(Snapshot.Route)).await;
    Snapshot
}

#[tokio::test]
async fn AstraExplicitConsumerDefaultPrecedenceFollowsTheNewestRoute() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let Reference = VersionRef {
        Id: "main".into(),
        Revision: 1,
    };
    assert_eq!(
        ResolveRoute(&Store, None, "Unknown", None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RouteUnknown"
    );
    assert_eq!(
        ResolveRoute(&Store, None, "Unknown", Some(&Reference))
            .await
            .unwrap()
            .Source,
        ResolutionSource::Default
    );
    Publish(
        &Store,
        "Consumer",
        "Consumers",
        json!({"Id":"researcher","Revision":1,"Consumer":"researcher","Enabled":true,"Route":Reference}),
    )
    .await;
    let Chosen = ResolveRoute(&Store, None, "researcher", Some(&Reference))
        .await
        .unwrap();
    assert_eq!(Chosen.Source, ResolutionSource::Consumer);
    let Explicit = ResolveRoute(
        &Store,
        Some(RouteSelector::Name("brain")),
        "researcher",
        Some(&Reference),
    )
    .await
    .unwrap();
    assert_eq!(Explicit.Source, ResolutionSource::Explicit);
    assert_eq!(
        ResolveRoute(
            &Store,
            Some(RouteSelector::Name("missing")),
            "researcher",
            Some(&Reference)
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.RouteUnknown"
    );
    let mut Changed = json!(Snapshot.Route);
    Changed["Revision"] = json!(2);
    Changed["Strategy"] = json!("Weighted");
    Publish(&Store, "change", "Routes", Changed).await;
    // A consumer names its route by ID and follows its newest revision; a
    // Session keeps the revision it resolved when it was created.
    assert_eq!(
        ResolveRoute(&Store, None, "researcher", None)
            .await
            .unwrap()
            .Route
            .Revision,
        2
    );
    assert_eq!(
        ResolveRoute(
            &Store,
            Some(RouteSelector::Name("brain")),
            "researcher",
            None
        )
        .await
        .unwrap()
        .Route
        .Revision,
        2
    );
}

#[tokio::test]
async fn DisabledExplicitRouteAndConsumerNeverFallBack() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let mut Fallback = Snapshot.Route.clone();
    Fallback.Id = "fallback".into();
    Fallback.Aliases.clear();
    Publish(&Store, "fallback", "Routes", json!(Fallback)).await;
    let Default = VersionRef {
        Id: "fallback".into(),
        Revision: 1,
    };
    let mut Disabled = Snapshot.Route;
    Disabled.Revision = 2;
    Disabled.Enabled = false;
    Publish(&Store, "disable", "Routes", json!(Disabled)).await;
    assert_eq!(
        ResolveRoute(
            &Store,
            Some(RouteSelector::Name("brain")),
            "Unknown",
            Some(&Default)
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.RouteDisabled"
    );
    assert_eq!(
        ResolveRoute(
            &Store,
            Some(RouteSelector::Revision(&VersionRef {
                Id: "main".into(),
                Revision: 1
            })),
            "Unknown",
            Some(&Default)
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.RouteDisabled"
    );
    Publish(
        &Store,
        "disabled-consumer",
        "Consumers",
        json!({"Id":"Consumer","Revision":1,"Consumer":"main","Enabled":false,"Route":Default}),
    )
    .await;
    assert_eq!(
        ResolveRoute(&Store, None, "main", Some(&Default))
            .await
            .unwrap_err()
            .Code,
        "Gateway.ConsumerDisabled"
    );
}
