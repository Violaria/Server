//! Publish a single-candidate route for an enrolled fixture model.
use ArmillaryCore::Gateway::GatewayConfigurationStore;
use ArmillaryProtocol::VersionRef;
use ArmillaryStore::Store;
use serde_json::{Value, json};

async fn publish(store: &Store, kind: &str, value: Value) {
    let reference = VersionRef {
        id: value["id"].as_str().unwrap().into(),
        revision: value["revision"].as_u64().unwrap(),
    };
    match store.gatewayConfiguration(kind, &reference).await {
        Ok(_) => return,
        Err(fault) => assert_eq!(fault.code, "gateway.configMissing"),
    }
    store
        .publishGatewayConfiguration(
            &serde_json::from_value(json!({
                "operationId":ArmillaryCore::id(),"expectedRevision":reference.revision-1,
                "configuration":{"kind":kind,"value":value}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

pub(crate) async fn single(store: &Store, id: &str, revision: u64) {
    let binding = store.config("bindings", id, revision).await.unwrap();
    let instance = &binding["instance"];
    publish(store, "instancePolicies", json!({"id":instance["id"],"revision":1,"instance":instance,"enabled":true})).await;
    publish(store, "policies", json!({"id":"fixturePolicy","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16})).await;
    publish(store, "routes", json!({"id":id,"revision":revision,"enabled":true,"aliases":[],"strategy":"priority","policy":{"id":"fixturePolicy","revision":1},"requirements":{"capabilities":["chat"],"profiles":[binding["recipe"]["profile"]],"continuationFormats":[]},"candidates":[{"id":id,"target":{"kind":"model","reference":{"id":id,"revision":revision}},"priority":0,"weight":1}]})).await;
}
