//! Publish a single-candidate route for an enrolled fixture model.
use ArmillaryCore::Gateway::GatewayConfigurationStore;
use ArmillaryProtocol::VersionRef;
use ArmillaryStore::Store;
use serde_json::{Value, json};

async fn Publish(Store: &Store, Kind: &str, Value: Value) {
    let Reference = VersionRef {
        Id: Value["Id"].as_str().unwrap().into(),
        Revision: Value["Revision"].as_u64().unwrap(),
    };
    match Store.GatewayConfiguration(Kind, &Reference).await {
        Ok(_) => return,
        Err(Fault) => assert_eq!(Fault.Code, "Gateway.ConfigMissing"),
    }
    Store
        .PublishGatewayConfiguration(
            &serde_json::from_value(json!({
                "OperationId":ArmillaryCore::Id(),"ExpectedRevision":Reference.Revision-1,
                "Configuration":{"Kind":Kind,"Value":Value}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

pub(crate) async fn Single(Store: &Store, Id: &str, Revision: u64) {
    let Binding = Store.Config("Bindings", Id, Revision).await.unwrap();
    let Instance = &Binding["Instance"];
    Publish(
        Store,
        "InstancePolicies",
        json!({"Id":Instance["Id"],"Revision":1,"Instance":Instance,"Enabled":true}),
    )
    .await;
    Publish(Store, "Policies", json!({"Id":"fixturePolicy","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16})).await;
    Publish(Store, "Routes", json!({"Id":Id,"Revision":Revision,"Enabled":true,"Aliases":[],"Strategy":"Priority","Policy":{"Id":"fixturePolicy","Revision":1},"Requirements":{"Capabilities":["Chat"],"Profiles":[Binding["Recipe"]["Profile"]],"ContinuationFormats":[]},"Candidates":[{"Id":Id,"Target":{"Kind":"Model","Reference":{"Id":Id,"Revision":Revision}},"Priority":0,"Weight":1}]})).await;
}
