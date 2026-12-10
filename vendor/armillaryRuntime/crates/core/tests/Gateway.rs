use ArmillaryCore::Gateway::validateUsage;
use ArmillaryProtocol::GatewayUsage;
use serde_json::json;

#[test]
fn usageRetainsOverlappingNativeCountersAndExplicitUnknowns() {
    let value = json!({"quantities":[{"metric":"input","unit":"token","quantity":"100","provenance":"reported"},{"metric":"cacheRead","unit":"token","quantity":"75","provenance":"reported","includedIn":"input"},{"metric":"output","unit":"token","provenance":"unavailable"}],"raw":{"input_tokens":100,"cached_tokens":75}});
    let usage: GatewayUsage = serde_json::from_value(value.clone()).unwrap();
    validateUsage(&usage).unwrap();
    assert_eq!(serde_json::to_value(usage).unwrap(), value);
}

#[test]
fn usageRejectsInclusionCyclesDifferentUnitsAndOversizedRawData() {
    let base = json!({"quantities":[{"metric":"input","unit":"token","quantity":"100","provenance":"reported"},{"metric":"cache","unit":"token","quantity":"75","provenance":"reported","includedIn":"input"}]});
    for value in [
        {
            let mut usage = base.clone();
            usage["quantities"][0]["includedIn"] = json!("cache");
            usage
        },
        {
            let mut usage = base.clone();
            usage["quantities"][1]["unit"] = json!("image");
            usage
        },
        {
            let mut usage = base.clone();
            usage["quantities"][1]["includedIn"] = json!("missing");
            usage
        },
        {
            let mut usage = base.clone();
            usage["quantities"][1]["metric"] = json!("input");
            usage
        },
        {
            let mut usage = base;
            usage["raw"] = json!({"payload":"x".repeat(16384)});
            usage
        },
    ] {
        let usage = serde_json::from_value(value).unwrap();
        assert!(validateUsage(&usage).is_err());
    }
}
