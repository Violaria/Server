use ArmillaryProtocol::{GatewayCallOwner, GatewayTargetRef, SessionSnapshot, ValidateDocument};
use serde_json::{Value, json};

#[test]
fn oldSnapshotRoundTripDoesNotAcquireARoutePool() {
    let fixtures: Vec<Value> = serde_json::from_str(include_str!("../fixtures.json")).unwrap();
    let old = &fixtures
        .iter()
        .find(|v| v["name"] == "gateway old exact-binding snapshot has no routing")
        .unwrap()["value"];
    ValidateDocument("SessionSnapshot", old).unwrap();
    let snapshot: SessionSnapshot = serde_json::from_value(old.clone()).unwrap();
    assert!(snapshot.gatewayRoutes.is_none());
    let encoded = serde_json::to_value(snapshot).unwrap();
    assert_eq!(encoded["binding"], old["binding"]);
    assert_eq!(encoded["instance"], old["instance"]);
    assert!(encoded.get("gatewayRoutes").is_none());
}

#[test]
fn hostSpaceJobsHaveNoSessionIdentity() {
    let value = json!({"kind":"spaceJob","authority":"host","spaceId":"project","jobId":"index-1"});
    ValidateDocument("GatewayCallOwner", &value).unwrap();
    let owner: GatewayCallOwner = serde_json::from_value(value.clone()).unwrap();
    assert!(matches!(owner, GatewayCallOwner::SpaceJob(_)));
    assert_eq!(serde_json::to_value(owner).unwrap(), value);
}

#[test]
fn capabilityTargetPreservesItsDiscriminatorAndCapability() {
    let value = json!({"kind":"capability","reference":{"id":"embed","revision":1},"capability":{"id":"text.embedding","revision":1}});
    ValidateDocument("GatewayTargetRef", &value).unwrap();
    let target: GatewayTargetRef = serde_json::from_value(value.clone()).unwrap();
    assert!(matches!(target, GatewayTargetRef::Capability(_)));
    assert_eq!(serde_json::to_value(target).unwrap(), value);
    for invalid in [
        json!({"kind":"capability","reference":{"id":"embed","revision":1}}),
        json!({"kind":"unknown","reference":{"id":"embed","revision":1}}),
        json!({"reference":{"id":"embed","revision":1}}),
    ] {
        assert!(serde_json::from_value::<GatewayTargetRef>(invalid).is_err());
    }
}

#[test]
fn sharedUnionFixturesRoundTripThroughRustDtos() {
    use ArmillaryProtocol::*;
    let fixtures: Vec<Value> = serde_json::from_str(include_str!("../fixtures.json")).unwrap();
    macro_rules! check {
        ($value:expr, $($name:ident),+) => {
            match $value["type"].as_str().unwrap() {
                $(stringify!($name) => serde_json::to_value(
                    serde_json::from_value::<$name>($value["value"].clone()).unwrap()
                ).unwrap(),)+
                _ => continue,
            }
        };
    }
    for fixture in fixtures.iter().filter(|v| v["valid"] == true) {
        let encoded = check!(
            fixture,
            ToolPreview,
            EffectReceipt,
            TriggerSchedule,
            TriggerAction,
            AgentOrigin,
            MemoryExecutionScope,
            MemoryTransferRecord,
            GatewayTargetRef,
            GatewayFrozenTarget,
            GatewayCallOwner,
            GatewayConfiguration
        );
        assert_eq!(encoded, fixture["value"], "{}", fixture["name"]);
    }
}

#[test]
fn faultCodesTakeTheFirstMatchingRegistryClass() {
    use ArmillaryProtocol::{FaultClass, ClassifyFault, IsFaultRetryable, FaultHttpStatus};
    for (code, class, status) in [
        ("auth.required", FaultClass::Unauthorized, 401),
        ("auth.csrf", FaultClass::Forbidden, 403),
        ("session.notFound", FaultClass::NotFound, 404),
        ("agent.idempotencyConflict", FaultClass::Conflict, 409),
        ("run.invalidTransition", FaultClass::Conflict, 409),
        ("request.tooLarge", FaultClass::Limit, 413),
        ("storage.failure", FaultClass::Internal, 500),
        ("cron.unavailable", FaultClass::Unsupported, 501),
        ("model.parameterType", FaultClass::Invalid, 400),
        ("model.transport", FaultClass::Upstream, 502),
        ("server.stopping", FaultClass::Unavailable, 503),
        ("request.timeout", FaultClass::Timeout, 504),
        ("workflow.invalidNode", FaultClass::Invalid, 400),
    ] {
        assert_eq!(ClassifyFault(code), class, "{code}");
        assert_eq!(FaultHttpStatus(&class), status, "{code}");
    }
    assert!(IsFaultRetryable("server.stopping"));
    assert!(!IsFaultRetryable("session.notFound"));
}
