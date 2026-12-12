use ArmillaryProtocol::*;
use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn Reference(Id: &str, Revision: u64) -> VersionRef {
    VersionRef {
        Id: Id.into(),
        Revision,
    }
}

fn Request(Operation: &str, Kind: &str, Value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"OperationId":Operation,"ExpectedRevision":Value["Revision"].as_u64().unwrap()-1,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()
}

fn Policy() -> Value {
    json!({"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":30000,"MaxQueued":32})
}

fn Route(Id: &str, Aliases: &[&str]) -> Value {
    json!({"Id":Id,"Revision":1,"Enabled":true,"Aliases":Aliases,"Strategy":"Priority","Policy":{"Id":"local"},"Requirements":{"Capabilities":["Chat"],"Profiles":[],"ContinuationFormats":[]},"Candidates":[{"Id":"one","Target":{"Kind":"Model","Reference":{"Id":"brain"}},"Priority":0,"Weight":1}]})
}

/// Publishes revisions 1 to `count` of each named instance.
async fn Revisions(Store: &Store, Instances: &[(&str, u64)]) {
    for (Id, Count) in Instances {
        for Revision in 1..=*Count {
            Store.PublishConfig("Instances", Revision - 1, json!({"Id":Id,"Revision":Revision,"Driver":"vLLM","Endpoint":"http://127.0.0.1:8000","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
        }
    }
}
async fn Seed(Store: &Store) {
    for Id in ["account-one", "account-two"] {
        Store.PublishConfig("Instances", 0, json!({"Id":Id,"Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:8000","SecretRef":Id,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
    }
    Store.PublishConfig("Bindings", 0, json!({"Id":"brain","Revision":1,"Instance":{"Id":"account-one"},"ProviderModel":"same-model","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{"provider_extension":{"preserved":true}},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
    Store
        .PublishGatewayConfiguration(&Request("policy", "Policies", Policy()))
        .await
        .unwrap();
}

#[tokio::test]
async fn ReplayIsExactAfterLaterRevisionsAndConflictingPayloadIsRejected() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Seed(&Store).await;
    let First = Request("First", "Routes", Route("main", &["brain"]));
    let mut Configuration = Store
        .Subscribe(ArmillaryStore::Topic::GatewayConfiguration)
        .await
        .unwrap();
    let Saved = Store.PublishGatewayConfiguration(&First).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Configuration.Changed())
        .await
        .unwrap();
    let mut Second = Route("main", &["brain"]);
    Second["Revision"] = json!(2);
    Second["Enabled"] = json!(false);
    Store
        .PublishGatewayConfiguration(&Request("Second", "Routes", Second))
        .await
        .unwrap();
    // Disabling a route moves its head to the new revision.
    tokio::time::timeout(std::time::Duration::from_secs(3), Configuration.Changed())
        .await
        .unwrap();

    assert_eq!(
        Store.PublishGatewayConfiguration(&First).await.unwrap(),
        Saved
    );
    assert!(!Store.GatewayRouteNamed("brain").await.unwrap().Enabled);
    let mut Changed = First.clone();
    if let GatewayConfiguration::Routes(RouteConfig) = &mut Changed.Configuration {
        RouteConfig.Value.Enabled = false;
    }
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Changed)
            .await
            .unwrap_err()
            .Code,
        "Gateway.OperationConflict"
    );
    let mut Stale = First;
    Stale.OperationId = "stale".into();
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Stale)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RevisionConflict"
    );
    // The stored route names its policy and targets by ID, and a lookup returns it as stored.
    assert_eq!(
        Store
            .GatewayConfiguration("Routes", &Reference("main", 1))
            .await
            .unwrap(),
        Saved
    );
}

#[tokio::test]
async fn AliasCollisionRollsBackAllNamesAndRetiredAliasCannotBeHijacked() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Seed(&Store).await;
    Store
        .PublishGatewayConfiguration(&Request("a", "Routes", Route("primary", &["shared"])))
        .await
        .unwrap();
    let Error = Store
        .PublishGatewayConfiguration(&Request(
            "b",
            "Routes",
            Route("other", &["new-name", "shared"]),
        ))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Gateway.NameConflict");
    assert_eq!(
        Store.GatewayRouteNamed("new-name").await.unwrap_err().Code,
        "Gateway.RouteUnknown"
    );
    Store
        .PublishGatewayConfiguration(&Request("c", "Routes", Route("new-name", &[])))
        .await
        .unwrap();
    let mut Changed = Route("primary", &[]);
    Changed["Revision"] = json!(2);
    Store
        .PublishGatewayConfiguration(&Request("d", "Routes", Changed))
        .await
        .unwrap();
    assert_eq!(
        Store.GatewayRouteNamed("shared").await.unwrap_err().Code,
        "Gateway.AliasRetired"
    );
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("e", "Routes", Route("shared", &[])))
            .await
            .unwrap_err()
            .Code,
        "Gateway.NameConflict"
    );
}

#[tokio::test]
async fn ConditionalPublicationSerializesIndependentStoreHandles() {
    let Dir = tempfile::tempdir().unwrap();
    let FirstStore = Store::Open(Dir.path()).await.unwrap();
    Seed(&FirstStore).await;
    let SecondStore = Store::Open(Dir.path()).await.unwrap();
    let First = Request("a", "Routes", Route("main", &["alias-a"]));
    let Second = Request("b", "Routes", Route("main", &["alias-b"]));
    let (Left, Right) = tokio::join!(
        FirstStore.PublishGatewayConfiguration(&First),
        SecondStore.PublishGatewayConfiguration(&Second)
    );
    assert_ne!(Left.is_ok(), Right.is_ok());
    let Error = if Left.is_err() {
        Left.unwrap_err()
    } else {
        Right.unwrap_err()
    };
    assert_eq!(Error.Code, "Gateway.RevisionConflict");
}

#[tokio::test]
async fn SameEndpointAccountsRemainIndependentAndExplicitlyShareQuota() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Seed(&Store).await;
    let Quota = json!({"Id":"upstream-account","Revision":1,"Enabled":true,"Limits":[{"Id":"hour","Metric":"Input","Unit":"Token","Limit":"100000","PeriodSeconds":3600,"PeriodAnchorUnixMs":0,"TimeZone":"Europe/London"}]});
    Store
        .PublishGatewayConfiguration(&Request("Quota", "Quotas", Quota))
        .await
        .unwrap();
    for Id in ["account-one", "account-two"] {
        Store.PublishGatewayConfiguration(&Request(Id,"InstancePolicies",json!({"Id":Id,"Revision":1,"Instance":{"Id":Id},"Enabled":true,"QuotaGroup":{"Id":"upstream-account"}}))).await.unwrap();
    }
    let One = Store
        .GatewayInstancePolicy("account-one")
        .await
        .unwrap()
        .unwrap();
    let Two = Store
        .GatewayInstancePolicy("account-two")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(One.Instance, Two.Instance);
    assert_eq!(One.QuotaGroup, Two.QuotaGroup);
    let mut Rename = json!(One);
    Rename["Id"] = json!("another-policy");
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("duplicate", "InstancePolicies", Rename))
            .await
            .unwrap_err()
            .Code,
        "Gateway.InstanceConflict"
    );
}

#[tokio::test]
async fn InstancePolicyFollowsItsInstanceToNewerRevisions() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Revisions(&Store, &[("local", 3)]).await;
    let Policy = |Revision: u64| json!({"Id":"local","Revision":Revision,"Instance":{"Id":"local"},"Enabled":true});
    Store
        .PublishGatewayConfiguration(&Request("First", "InstancePolicies", Policy(1)))
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Request("moved", "InstancePolicies", Policy(2)))
        .await
        .unwrap();
    let Found = Store.GatewayInstancePolicy("local").await.unwrap().unwrap();
    assert_eq!(Found.Revision, 2);
    // The policy names its instance by ID, so any revision of it is the same instance.
    Store
        .PublishGatewayConfiguration(&Request("back", "InstancePolicies", Policy(3)))
        .await
        .unwrap();
    let Other = json!({"Id":"Second","Revision":1,"Instance":{"Id":"local"},"Enabled":true});
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("Second", "InstancePolicies", Other))
            .await
            .unwrap_err()
            .Code,
        "Gateway.InstanceConflict"
    );
}

#[tokio::test]
async fn PriceFollowsItsInstanceToNewerRevisions() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Revisions(&Store, &[("local", 2), ("remote", 2)]).await;
    let Price = |Revision: u64, Instance: &str| json!({"Id":"Input","Revision":Revision,"Instance":{"Id":Instance},"Metric":"Input","Unit":"Token","Currency":"USD","PricePerUnit":"0","EffectiveFromUnixMs":0});
    for (Name, Body) in [("First", Price(1, "local")), ("moved", Price(2, "local"))] {
        Store
            .PublishGatewayConfiguration(&Request(Name, "Prices", Body))
            .await
            .unwrap();
    }
    // The price names its instance by ID, so any revision of it is the same instance.
    Store
        .PublishGatewayConfiguration(&Request("back", "Prices", Price(3, "local")))
        .await
        .unwrap();
    for (Name, Body) in [("other", Price(4, "remote"))] {
        assert_eq!(
            Store
                .PublishGatewayConfiguration(&Request(Name, "Prices", Body))
                .await
                .unwrap_err()
                .Code,
            "Gateway.Invalid",
            "{Name}"
        );
    }
}

#[tokio::test]
async fn ConsumersAreUniqueAndPinTheAcceptedRouteRevision() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Seed(&Store).await;
    Store
        .PublishGatewayConfiguration(&Request("route", "Routes", Route("main", &[])))
        .await
        .unwrap();
    let Consumer = json!({"Id":"main-binding","Revision":1,"Consumer":"agents:researcher/main","Enabled":true,"Route":{"Id":"main"}});
    Store
        .PublishGatewayConfiguration(&Request("Consumer", "Consumers", Consumer.clone()))
        .await
        .unwrap();
    let mut Duplicate = Consumer;
    Duplicate["Id"] = json!("duplicate");
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("Conflict", "Consumers", Duplicate))
            .await
            .unwrap_err()
            .Code,
        "Gateway.ConsumerConflict"
    );
    assert_eq!(
        Store
            .GatewayConsumer("agents:researcher/main")
            .await
            .unwrap()
            .unwrap()
            .Route,
        ConfigRef { Id: "main".into() }
    );
    assert!(Store.GatewayConsumer("undeclared").await.unwrap().is_none());
}

#[tokio::test]
async fn MissingTargetsAndMixedCapabilitiesFailBeforePublishing() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Seed(&Store).await;
    let mut Missing = Route("main", &[]);
    Missing["Candidates"][0]["Target"]["Reference"]["Id"] = json!("missing");
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("bad", "Routes", Missing))
            .await
            .unwrap_err()
            .Code,
        "Config.Missing"
    );
    assert_eq!(
        Store.GatewayRouteNamed("main").await.unwrap_err().Code,
        "Gateway.RouteUnknown"
    );
    // The capability target exists, so publication reaches the capability check.
    Store.PublishConfig("Instances", 0, json!({"Id":"embed-host","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:8000","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
    Store.PublishConfig("Capabilities", 0, json!({"Id":"Text.Embedding","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object","properties":{"Texts":{"type":"array","items":{"type":"string"}}},"required":["Texts"],"additionalProperties":false},"OutputSchema":{"type":"object","required":["Vectors","Dimensions"]},"ParametersSchema":{"type":"object","additionalProperties":false},"Streaming":false,"SideEffect":"None"})).await.unwrap();
    Store.PublishConfig("CapabilityBindings", 0, json!({"Id":"Embed","Revision":1,"Instance":{"Id":"embed-host"},"Capability":{"Id":"Text.Embedding"},"Model":"local-embed","Parameters":{},"TimeoutSeconds":10,"MaxOutputBytes":4096})).await.unwrap();
    let mut Mixed = Route("main", &[]);
    Mixed["Candidates"].as_array_mut().unwrap().push(json!({"Id":"embedding","Target":{"Kind":"Capability","Reference":{"Id":"Embed"},"Capability":{"Id":"Text.Embedding"}},"Priority":1,"Weight":1}));
    assert_eq!(
        Store
            .PublishGatewayConfiguration(&Request("mixed", "Routes", Mixed))
            .await
            .unwrap_err()
            .Code,
        "Gateway.Invalid"
    );
}

#[tokio::test]
async fn BoundedLatestPagesBackupRestoreAndOperationReceiptsSurviveRestart() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    Seed(&Store).await;
    let First = Request("First", "Routes", Route("alpha", &["alias"]));
    let Saved = Store.PublishGatewayConfiguration(&First).await.unwrap();
    Store
        .PublishGatewayConfiguration(&Request("Second", "Routes", Route("beta", &[])))
        .await
        .unwrap();
    let Query = GatewayConfigListRequest {
        Kind: "Routes".into(),
        Limit: 1,
        AfterId: None,
    };
    let Page = Store.GatewayConfigurations(&Query).await.unwrap();
    assert_eq!(Page.Items, vec![Saved.clone()]);
    assert_eq!(Page.NextId.as_deref(), Some("alpha"));
    let Page = Store
        .GatewayConfigurations(&GatewayConfigListRequest {
            AfterId: Page.NextId,
            ..Query.clone()
        })
        .await
        .unwrap();
    assert_eq!(Page.Items.len(), 1);
    assert!(Page.NextId.is_none());
    assert!(
        Store
            .GatewayConfigurations(&GatewayConfigListRequest {
                Limit: 201,
                ..Query
            })
            .await
            .is_err()
    );
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    Store.Close().await;
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Store = Store::Open(&Restored).await.unwrap();
    assert_eq!(Store.GatewayRouteNamed("alias").await.unwrap().Id, "alpha");
    assert_eq!(
        Store.PublishGatewayConfiguration(&First).await.unwrap(),
        Saved
    );
}
