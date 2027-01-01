use super::Accounting::*;
use ArmillaryProtocol::*;
use serde_json::json;

fn Price(Metric: &str, Unit: &str, Rate: &str) -> GatewayPrice {
    serde_json::from_value(json!({"Id":Metric,"Revision":1,"Instance":{"Id":"a","Revision":1},"Metric":Metric,"Unit":Unit,"Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0,"Precision":6})).unwrap()
}
fn Usage() -> GatewayUsage {
    serde_json::from_value(json!({"Quantities":[
        {"Metric":"Input","Unit":"Token","Quantity":"100","Provenance":"Reported"},
        {"Metric":"CacheRead","Unit":"Token","Quantity":"80","Provenance":"Reported","IncludedIn":"Input"},
        {"Metric":"Output","Unit":"Token","Quantity":"20","Provenance":"Reported"},
        {"Metric":"Reasoning","Unit":"Token","Quantity":"12","Provenance":"Reported","IncludedIn":"Output"}
    ]})).unwrap()
}
#[test]
fn CacheDiscountsAreExplicitAndIncludedReasoningIsNotChargedTwice() {
    let mut Input = Price("Input", "Token", "0.000002");
    Input.ExcludeMetrics = Some(vec!["CacheRead".into()]);
    let Prices = vec![
        Input,
        Price("CacheRead", "Token", "0.000001"),
        Price("Output", "Token", "0.000004"),
    ];
    let Costs = Estimate(&Prices, &Usage());
    assert_eq!(Costs[0].Amount.as_deref(), Some("0.0002"));
    assert_eq!(Costs[0].Provenance, "Estimated");
    assert_eq!(Costs[0].Lines.as_ref().unwrap()[0].Quantity, "20");
    ArmillaryProtocol::ValidateDocument("GatewayCost", &json!(Costs[0])).unwrap();
    let mut Overlap = Prices.clone();
    Overlap[0].ExcludeMetrics = None;
    assert_eq!(Estimate(&Overlap, &Usage())[0].Provenance, "Unavailable");
    let mut Absent = Usage();
    Absent
        .Quantities
        .retain(|Quantity| Quantity.Metric != "CacheRead");
    let Missing = Estimate(&Prices, &Absent);
    assert_eq!(Missing[0].Provenance, "Partial");
    assert_eq!(Missing[0].Amount.as_deref(), Some("0.00008"));
    assert!(
        Missing[0]
            .MissingMetrics
            .as_ref()
            .unwrap()
            .contains(&"CacheRead".into())
    );
}
#[test]
fn UnpricedUnitsAndPartialObservationsRemainUnknown() {
    let Usage: GatewayUsage = serde_json::from_value(json!({"Quantities":[
        {"Metric":"audio","Unit":"Second","Quantity":"1.23456789","Provenance":"Reported"},
        {"Metric":"images","Unit":"Image","Quantity":"2","Provenance":"Reported"}
    ]}))
    .unwrap();
    let Prices = vec![Price("audio", "Second", "0.1")];
    let Costs = Estimate(&Prices, &Usage);
    assert_eq!(Costs[0].Amount.as_deref(), Some("0.123457"));
    assert_eq!(Costs[0].Provenance, "Partial");
    assert_eq!(Costs[0].MissingMetrics.as_ref().unwrap(), &["images"]);
    let mut All = Prices;
    All.push(Price("images", "Image", "0.01"));
    assert_eq!(Estimate(&All, &Usage)[0].Provenance, "Estimated");
    assert_eq!(Estimate(&All, &Partial(&Usage))[0].Provenance, "Partial");
    assert_eq!(Estimate(&[], &Usage)[0].Amount, None);
    let mut Eur = All[0].clone();
    Eur.Currency = "EUR".into();
    All.push(Eur);
    assert_eq!(Estimate(&All, &Usage).len(), 2);
}

#[test]
fn AbsentFreeMetricDoesNotInventUsageOrHideMissingCharges() {
    let Output = Price("Output", "Token", "0.01");
    let Input = Price("Input", "Token", "0.02");
    let Free = Price("Optional", "Question", "0.000");
    let mut Prices = vec![Input, Output, Free.clone()];
    let Usage = Usage();
    let Cost = Estimate(&Prices, &Usage).remove(0);
    assert_eq!(Cost.Provenance, "Estimated");
    assert_eq!(Cost.Amount.as_deref(), Some("2.2"));
    assert_eq!(Cost.Prices.len(), 3);
    assert_eq!(Cost.Lines.unwrap().len(), 2);
    assert!(Cost.MissingMetrics.unwrap().is_empty());
    assert_eq!(Estimate(&Prices, &Partial(&Usage))[0].Provenance, "Partial");
    Prices[2] = Price("Optional", "Question", "0.01");
    assert_eq!(Estimate(&Prices, &Usage)[0].Provenance, "Partial");
    Prices[2] = Price("Output", "Question", "0");
    assert_eq!(Estimate(&Prices, &Usage)[0].Provenance, "Partial");
    Prices[2] = Price("Optional", "Token", "0");
    Prices[0].ExcludeMetrics = Some(vec!["Optional".into()]);
    assert_eq!(Estimate(&Prices, &Usage)[0].Provenance, "Partial");
    let Empty = serde_json::from_value(json!({"Quantities":[]})).unwrap();
    assert_eq!(Estimate(&[Free], &Empty)[0].Provenance, "Unavailable");
}
