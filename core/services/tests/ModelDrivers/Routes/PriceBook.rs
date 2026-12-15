use super::*;
use ArmillaryServerCore::Caller;

#[tokio::test]
async fn ListPricePreviewRequiresGatewayReadAndLeavesHostPricesAlone() {
    let F = Fixture::New(false).await;
    let Read = json!({"Provider":"DeepSeek"});
    let Denied = F
        .Host
        .GatewayOperation(&Principal("alice"), "PriceBooks/Read", Read.clone())
        .await
        .unwrap_err();
    assert_eq!(Denied.Params["Scope"], "Gateway:Read");
    let Run = |Operation, Request| {
        F.Host
            .GatewayOperation(&Caller::LocalOwner, Operation, Request)
    };
    let List = json!({"Kind":"Prices","Limit":50});
    let Before = Run("Configurations/List", List.clone()).await.unwrap();
    let Book = Run("PriceBooks/Read", Read).await.unwrap();
    assert_eq!(Book["Provider"], "DeepSeek");
    let Quote = Run(
        "PriceBooks/Quote",
        json!({"Provider":"DeepSeek","Model":"deepseek-v4-flash",
        "AtUnixMs":1797206400000u64,"Batch":false,"InputTokens":1000000,"OutputTokens":0}),
    )
    .await
    .unwrap();
    assert_eq!(Quote["Total"], "0.15");
    assert_eq!(Quote["Revision"], Book["Revision"]);
    assert_eq!(Before, Run("Configurations/List", List).await.unwrap());
}

#[tokio::test]
async fn BillingSeparatesReadAndPublishAndReviewNeverMutates() {
    let F = Fixture::New(false).await;
    let Run = |Operation, Request| {
        F.Host
            .GatewayOperation(&Caller::LocalOwner, Operation, Request)
    };
    let Range = json!({"FromUnixMs":0,"UntilUnixMs":100});
    let Rule = json!({"Kind":"Reporting","Revision":1,"ReportingCurrency":"GBP"});
    for (Op, Body) in [
        ("Billing/Publish", Rule.clone()),
        ("Billing/Reestimate", Range.clone()),
    ] {
        let Denied = F
            .Host
            .GatewayOperation(&Principal("alice"), Op, Body)
            .await
            .unwrap_err();
        assert_eq!(Denied.Params["Scope"], "Configuration:Write");
    }
    let Initial = Run("Billing/Read", json!({})).await.unwrap();
    assert_eq!(Initial["ReportingCurrency"], "USD");
    let Review = Run("Billing/Review", Range.clone()).await.unwrap();
    assert_eq!(Review["Groups"], json!([]));
    assert_eq!(Run("Billing/Read", json!({})).await.unwrap(), Initial);
    assert_eq!(Run("Billing/Publish", Rule.clone()).await.unwrap(), Rule);
    assert_eq!(
        Run("Billing/Read", json!({})).await.unwrap()["ReportingCurrency"],
        "GBP"
    );
    assert_eq!(Run("Billing/Reestimate", Range).await.unwrap(), Review);
}
