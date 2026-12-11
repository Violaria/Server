use ArmillaryProtocol::{
    GatewayCallOwner, GatewayTargetRef, GatewayTargetVersion, SessionSnapshot, ValidateDocument,
};
use serde_json::{Value, json};

#[test]
fn OldSnapshotRoundTripDoesNotAcquireARoutePool() {
    let Fixtures: Vec<Value> = serde_json::from_str(include_str!("../fixtures.json")).unwrap();
    let Old = &Fixtures
        .iter()
        .find(|V| V["Name"] == "gateway old exact-binding snapshot has no routing")
        .unwrap()["Value"];
    ValidateDocument("SessionSnapshot", Old).unwrap();
    let Snapshot: SessionSnapshot = serde_json::from_value(Old.clone()).unwrap();
    assert!(Snapshot.GatewayRoutes.is_none());
    let Encoded = serde_json::to_value(Snapshot).unwrap();
    assert_eq!(Encoded["Binding"], Old["Binding"]);
    assert_eq!(Encoded["Instance"], Old["Instance"]);
    assert!(Encoded.get("GatewayRoutes").is_none());
}

#[test]
fn HostSpaceJobsHaveNoSessionIdentity() {
    let Value = json!({"Kind":"SpaceJob","Authority":"Host","SpaceId":"Project","JobId":"index-1"});
    ValidateDocument("GatewayCallOwner", &Value).unwrap();
    let Owner: GatewayCallOwner = serde_json::from_value(Value.clone()).unwrap();
    assert!(matches!(Owner, GatewayCallOwner::SpaceJob(_)));
    assert_eq!(serde_json::to_value(Owner).unwrap(), Value);
}

#[test]
fn CapabilityTargetPreservesItsDiscriminatorAndCapability() {
    let Value = json!({"Kind":"Capability","Reference":{"Id":"Embed"},"Capability":{"Id":"Text.Embedding"}});
    ValidateDocument("GatewayTargetRef", &Value).unwrap();
    let Target: GatewayTargetRef = serde_json::from_value(Value.clone()).unwrap();
    assert!(matches!(Target, GatewayTargetRef::Capability(_)));
    assert_eq!(serde_json::to_value(Target).unwrap(), Value);
    for Invalid in [
        json!({"Kind":"Capability","Reference":{"Id":"Embed"}}),
        json!({"Kind":"Unknown","Reference":{"Id":"Embed"}}),
        json!({"Reference":{"Id":"Embed"}}),
    ] {
        assert!(serde_json::from_value::<GatewayTargetRef>(Invalid).is_err());
    }
}

#[test]
fn AFrozenTargetNamesItsExactRevisions() {
    let Value = json!({"Kind":"Capability","Reference":{"Id":"Embed","Revision":3},"Capability":{"Id":"Text.Embedding","Revision":1}});
    ValidateDocument("GatewayTargetVersion", &Value).unwrap();
    let Target: GatewayTargetVersion = serde_json::from_value(Value.clone()).unwrap();
    assert!(
        matches!(&Target, GatewayTargetVersion::Capability(Target) if Target.Reference.Revision == 3)
    );
    assert_eq!(serde_json::to_value(Target).unwrap(), Value);
    assert!(ValidateDocument("GatewayTargetRef", &Value).is_err());
    assert!(
        ValidateDocument(
            "GatewayTargetVersion",
            &json!({"Kind":"Model","Reference":{"Id":"Flash"}})
        )
        .is_err()
    );
}

#[test]
fn SharedUnionFixturesRoundTripThroughRustDtos() {
    use ArmillaryProtocol::*;
    let Fixtures: Vec<Value> = serde_json::from_str(include_str!("../fixtures.json")).unwrap();
    macro_rules! Check {
        ($Value:expr, $($Name:ident),+) => {
            match $Value["Type"].as_str().unwrap() {
                $(stringify!($Name) => serde_json::to_value(
                    serde_json::from_value::<$Name>($Value["Value"].clone()).unwrap()
                ).unwrap(),)+
                _ => continue,
            }
        };
    }
    for Fixture in Fixtures.iter().filter(|V| V["Valid"] == true) {
        let Encoded = Check!(
            Fixture,
            ToolPreview,
            EffectReceipt,
            TriggerSchedule,
            TriggerAction,
            AgentOrigin,
            MemoryExecutionScope,
            MemoryTransferRecord,
            GatewayTargetRef,
            GatewayTargetVersion,
            GatewayFrozenTarget,
            GatewayCallOwner,
            GatewayConfiguration
        );
        assert_eq!(Encoded, Fixture["Value"], "{}", Fixture["Name"]);
    }
}

#[test]
fn FaultCodesTakeTheFirstMatchingRegistryClass() {
    use ArmillaryProtocol::{ClassifyFault, FaultClass, FaultHttpStatus, IsFaultRetryable};
    for (Code, Class, Status) in [
        ("Auth.Required", FaultClass::Unauthorized, 401),
        ("Auth.Csrf", FaultClass::Forbidden, 403),
        ("Session.NotFound", FaultClass::NotFound, 404),
        ("Agent.IdempotencyConflict", FaultClass::Conflict, 409),
        ("Run.InvalidTransition", FaultClass::Conflict, 409),
        ("Request.TooLarge", FaultClass::Limit, 413),
        ("Storage.Failure", FaultClass::Internal, 500),
        ("Cron.Unavailable", FaultClass::Unsupported, 501),
        ("Model.ParameterType", FaultClass::Invalid, 400),
        ("Model.Transport", FaultClass::Upstream, 502),
        ("Server.Stopping", FaultClass::Unavailable, 503),
        ("Request.Timeout", FaultClass::Timeout, 504),
        ("Workflow.InvalidNode", FaultClass::Invalid, 400),
    ] {
        assert_eq!(ClassifyFault(Code), Class, "{Code}");
        assert_eq!(FaultHttpStatus(&Class), Status, "{Code}");
    }
    assert!(IsFaultRetryable("Server.Stopping"));
    assert!(!IsFaultRetryable("Session.NotFound"));
}
