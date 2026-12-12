use ArmillaryProtocol::GatewayUsage;
use ArmillaryServerPorts::Gateway::ValidateUsage;
use serde_json::json;

#[test]
fn UsageRetainsOverlappingNativeCountersAndExplicitUnknowns() {
    let Value = json!({"Quantities":[{"Metric":"Input","Unit":"Token","Quantity":"100","Provenance":"Reported"},{"Metric":"cacheRead","Unit":"Token","Quantity":"75","Provenance":"Reported","IncludedIn":"Input"},{"Metric":"Output","Unit":"Token","Provenance":"Unavailable"}],"Raw":{"input_tokens":100,"cached_tokens":75}});
    let Usage: GatewayUsage = serde_json::from_value(Value.clone()).unwrap();
    ValidateUsage(&Usage).unwrap();
    assert_eq!(serde_json::to_value(Usage).unwrap(), Value);
}

#[test]
fn UsageRejectsInclusionCyclesDifferentUnitsAndOversizedRawData() {
    let Base = json!({"Quantities":[{"Metric":"Input","Unit":"Token","Quantity":"100","Provenance":"Reported"},{"Metric":"cache","Unit":"Token","Quantity":"75","Provenance":"Reported","IncludedIn":"Input"}]});
    for Value in [
        {
            let mut Usage = Base.clone();
            Usage["Quantities"][0]["IncludedIn"] = json!("cache");
            Usage
        },
        {
            let mut Usage = Base.clone();
            Usage["Quantities"][1]["Unit"] = json!("Image");
            Usage
        },
        {
            let mut Usage = Base.clone();
            Usage["Quantities"][1]["IncludedIn"] = json!("missing");
            Usage
        },
        {
            let mut Usage = Base.clone();
            Usage["Quantities"][1]["Metric"] = json!("Input");
            Usage
        },
        {
            let mut Usage = Base;
            Usage["Raw"] = json!({"Payload":"x".repeat(16384)});
            Usage
        },
    ] {
        let Usage = serde_json::from_value(Value).unwrap();
        assert!(ValidateUsage(&Usage).is_err());
    }
}
