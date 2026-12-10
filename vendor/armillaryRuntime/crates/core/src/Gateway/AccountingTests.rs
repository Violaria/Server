use super::Accounting::*;
use ArmillaryProtocol::*;
use serde_json::json;

fn price(metric: &str, unit: &str, rate: &str) -> GatewayPrice {
    serde_json::from_value(json!({"id":metric,"revision":1,"instance":{"id":"a","revision":1},"metric":metric,"unit":unit,"currency":"USD","pricePerUnit":rate,"effectiveFromUnixMs":0,"precision":6})).unwrap()
}
fn usage() -> GatewayUsage {
    serde_json::from_value(json!({"quantities":[
        {"metric":"input","unit":"token","quantity":"100","provenance":"reported"},
        {"metric":"cacheRead","unit":"token","quantity":"80","provenance":"reported","includedIn":"input"},
        {"metric":"output","unit":"token","quantity":"20","provenance":"reported"},
        {"metric":"reasoning","unit":"token","quantity":"12","provenance":"reported","includedIn":"output"}
    ]})).unwrap()
}
#[test]
fn cacheDiscountsAreExplicitAndIncludedReasoningIsNotChargedTwice() {
    let mut input = price("input", "token", "0.000002");
    input.excludeMetrics = Some(vec!["cacheRead".into()]);
    let prices = vec![
        input,
        price("cacheRead", "token", "0.000001"),
        price("output", "token", "0.000004"),
    ];
    let costs = estimate(&prices, &usage());
    assert_eq!(costs[0].amount.as_deref(), Some("0.0002"));
    assert_eq!(costs[0].provenance, "estimated");
    assert_eq!(costs[0].lines.as_ref().unwrap()[0].quantity, "20");
    ArmillaryProtocol::ValidateDocument("GatewayCost", &json!(costs[0])).unwrap();
    let mut overlap = prices.clone();
    overlap[0].excludeMetrics = None;
    assert_eq!(estimate(&overlap, &usage())[0].provenance, "unavailable");
    let mut absent = usage();
    absent
        .quantities
        .retain(|quantity| quantity.metric != "cacheRead");
    let missing = estimate(&prices, &absent);
    assert_eq!(missing[0].provenance, "partial");
    assert_eq!(missing[0].amount.as_deref(), Some("0.00008"));
    assert!(
        missing[0]
            .missingMetrics
            .as_ref()
            .unwrap()
            .contains(&"cacheRead".into())
    );
}
#[test]
fn unpricedUnitsAndPartialObservationsRemainUnknown() {
    let usage: GatewayUsage = serde_json::from_value(json!({"quantities":[
        {"metric":"audio","unit":"second","quantity":"1.23456789","provenance":"reported"},
        {"metric":"images","unit":"image","quantity":"2","provenance":"reported"}
    ]}))
    .unwrap();
    let prices = vec![price("audio", "second", "0.1")];
    let costs = estimate(&prices, &usage);
    assert_eq!(costs[0].amount.as_deref(), Some("0.123457"));
    assert_eq!(costs[0].provenance, "partial");
    assert_eq!(costs[0].missingMetrics.as_ref().unwrap(), &["images"]);
    let mut all = prices;
    all.push(price("images", "image", "0.01"));
    assert_eq!(estimate(&all, &usage)[0].provenance, "estimated");
    assert_eq!(estimate(&all, &partial(&usage))[0].provenance, "partial");
    assert_eq!(estimate(&[], &usage)[0].amount, None);
    let mut eur = all[0].clone();
    eur.currency = "EUR".into();
    all.push(eur);
    assert_eq!(estimate(&all, &usage).len(), 2);
}
