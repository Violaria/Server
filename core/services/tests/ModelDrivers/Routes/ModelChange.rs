use super::*;
use ArmillaryServerCore::Caller;

async fn Change(Fixture: &Fixture, Request: &Value) -> Result<Value> {
    Fixture
        .Host
        .GatewayOperation(&Caller::LocalOwner, "Models/Change", Request.clone())
        .await
}

fn Request() -> Value {
    json!({"Source":{"Id":"a","Revision":1},"Target":"next","ProviderModel":"next-model","Routes":[{"Id":"pool","Revision":1}]})
}

async fn Setup() -> Fixture {
    let F = Fixture::New(false).await;
    F.Host
        .Store
        .RecordProbedModels(
            &VersionRef {
                Id: "a".into(),
                Revision: 1,
            },
            vec!["next-model".into()],
            None,
            None,
            100,
        )
        .await
        .unwrap();
    Publish(&F.Host,"Routes",json!({"Id":"second","Revision":1,"Enabled":true,"Aliases":["stable"],"Strategy":"Priority","Policy":{"Id":"p"},"Requirements":{"Capabilities":["Chat"],"Profiles":["Agent"],"ContinuationFormats":[]},"Candidates":[{"Id":"fixed","Target":{"Kind":"Model","Reference":{"Id":"a"}},"Priority":9,"Weight":7}]})).await;
    F
}

async fn Route(F: &Fixture, Id: &str) -> Value {
    json!(
        F.Host
            .Store
            .ResolvedGatewayConfiguration("Routes", &ConfigRef { Id: Id.into() })
            .await
            .unwrap()
    )["Value"]
        .clone()
}

#[tokio::test]
async fn PreviewAndReversePreserveReferencesAndFrozenSession() {
    let F = Setup().await;
    let mut Request = Request();
    let Before = Route(&F, "pool").await;
    let Other = Route(&F, "second").await;
    let Snapshot = F.Host.Store.SessionSnapshot(&F.Session).await.unwrap();
    let Preview = Change(&F, &Request).await.unwrap();
    assert_eq!(Preview["Applied"], false);
    assert_eq!(Preview["Target"]["Parameters"]["top_k"], 17);
    assert_eq!(Preview["Impact"][0]["Reference"]["Id"], "r");
    assert!(F.Host.Store.LatestConfig("Bindings", "next").await.is_err());
    Request["Confirm"] = Preview["Digest"].clone();
    assert_eq!(Change(&F, &Request).await.unwrap()["Applied"], true);
    let mut Expected = Before.clone();
    Expected["Revision"] = json!(2);
    Expected["Candidates"][0]["Target"]["Reference"]["Id"] = json!("next");
    assert_eq!(Route(&F, "pool").await, Expected);
    assert_eq!(Route(&F, "second").await, Other);
    assert_eq!(
        F.Host.Store.SessionSnapshot(&F.Session).await.unwrap(),
        Snapshot
    );
    assert_eq!(
        F.Host
            .Store
            .LatestConfig("Recipes", "r")
            .await
            .unwrap()
            .Revision,
        1
    );
    let Fresh = F
        .Host
        .CreateSession(
            &Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    let Resolved = F.Host.Store.SessionSnapshot(&Fresh.Id).await.unwrap();
    assert_eq!(Resolved.Binding.Id, "next");
    assert_eq!(Resolved.Binding.ProviderModel, "next-model");
    assert!(Change(&F, &Request).await.is_err());
    let mut Reverse = json!({"Source":{"Id":"next","Revision":1},"Target":"a","Routes":[{"Id":"pool","Revision":2}]});
    Reverse["Confirm"] = Change(&F, &Reverse).await.unwrap()["Digest"].clone();
    Change(&F, &Reverse).await.unwrap();
    Expected = Before;
    Expected["Revision"] = json!(3);
    assert_eq!(Route(&F, "pool").await, Expected);
}

#[tokio::test]
async fn StaleSecondRouteCannotPartiallyPublishAndDeletedNameContinues() {
    let F = Setup().await;
    let Store = &F.Host.Store;
    let mut Binding = Store.Config("Bindings", "a", 1).await.unwrap();
    Binding["Id"] = json!("next");
    Store.PublishConfig("Bindings", 0, Binding).await.unwrap();
    assert!(Change(&F, &Request()).await.is_err());
    Store
        .DeleteConfig("Bindings", "next", 1, None)
        .await
        .unwrap();
    let mut Request = Request();
    Request["Routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"second","Revision":1}));
    let Preview = Change(&F, &Request).await.unwrap();
    assert_eq!(Preview["Target"]["Revision"], 2);
    Request["Confirm"] = Preview["Digest"].clone();
    let mut Second = Route(&F, "second").await;
    Second["Revision"] = json!(2);
    Publish(&F.Host, "Routes", Second).await;
    assert_eq!(
        Change(&F, &Request).await.unwrap_err().Code,
        "Gateway.RevisionConflict"
    );
    assert!(Store.LatestConfig("Bindings", "next").await.is_err());
    assert_eq!(Route(&F, "pool").await["Revision"], 1);
    Request["Routes"][1]["Revision"] = json!(2);
    Request.as_object_mut().unwrap().remove("Confirm");
    Request["Confirm"] = Change(&F, &Request).await.unwrap()["Digest"].clone();
    Change(&F, &Request).await.unwrap();
    assert_eq!(
        Store
            .LatestConfig("Bindings", "next")
            .await
            .unwrap()
            .Revision,
        2
    );
    let Second = Route(&F, "second").await;
    assert_eq!(Second["Revision"], 3);
    assert_eq!(Second["Aliases"], json!(["stable"]));
    assert_eq!(Second["Candidates"][0]["Weight"], 7);
    assert_eq!(Second["Candidates"][0]["Id"], "fixed");
}

#[tokio::test]
async fn CrossInstanceChangeRejectsDuplicateAndUnpricedQuota() {
    let F = Setup().await;
    let mut Request = json!({"Source":{"Id":"a","Revision":1},"Target":"b","Routes":[{"Id":"pool","Revision":1}]});
    assert_eq!(
        Change(&F, &Request).await.unwrap_err().Code,
        "Gateway.ModelRoute"
    );
    Request["Routes"][0]["Id"] = json!("second");
    let Preview = Change(&F, &Request).await.unwrap();
    assert_eq!(Preview["Target"]["Instance"]["Id"], "b");
    Publish(&F.Host,"Quotas",json!({"Id":"cost","Revision":1,"Enabled":true,"Limits":[{"Id":"daily","Metric":"Cost","Unit":"Currency","Limit":"3","PeriodSeconds":86400,"PeriodAnchorUnixMs":0,"TimeZone":"UTC","Currency":"USD"}]})).await;
    Publish(&F.Host,"InstancePolicies",json!({"Id":"b","Revision":2,"Instance":{"Id":"b"},"Enabled":true,"QuotaGroup":{"Id":"cost"}})).await;
    let Missing = Change(&F, &Request).await.unwrap();
    assert_eq!(Missing["CostIssue"], "Gateway.QuotaEstimateUnavailable");
    Request["Confirm"] = Missing["Digest"].clone();
    assert_eq!(
        Change(&F, &Request).await.unwrap_err().Code,
        "Gateway.QuotaEstimateUnavailable"
    );
    Publish(&F.Host,"Prices",json!({"Id":"base","Revision":1,"Instance":{"Id":"b"},"Metric":"Input","Unit":"Token","Model":"b","Currency":"USD","PricePerUnit":"0","EffectiveFromUnixMs":0,"Precision":6})).await;
    assert_eq!(
        Change(&F, &Request).await.unwrap_err().Code,
        "Gateway.RevisionConflict"
    );
    Request.as_object_mut().unwrap().remove("Confirm");
    let Priced = Change(&F, &Request).await.unwrap();
    assert!(Priced.get("CostIssue").is_none());
    Request["Confirm"] = Priced["Digest"].clone();
    Change(&F, &Request).await.unwrap();
    assert_eq!(
        Route(&F, "second").await["Candidates"][0]["Target"]["Reference"]["Id"],
        "b"
    );
}

#[tokio::test]
async fn ReaderAndIncompatibleTargetCannotChangeRoutes() {
    let F = Setup().await;
    let Rejected = F
        .Host
        .GatewayOperation(&Principal("alice"), "Models/Change", Request())
        .await
        .unwrap_err();
    assert_eq!(Rejected.Code, "Auth.ScopeMissing");
    assert_eq!(Rejected.Params["Scope"], "Configuration:Write");
    let mut Second = Route(&F, "second").await;
    Second["Revision"] = json!(2);
    Second["Requirements"]["MinimumContextTokens"] = json!(8192);
    Publish(&F.Host, "Routes", Second).await;
    F.Host
        .Store
        .RecordProbedModels(
            &VersionRef {
                Id: "a".into(),
                Revision: 1,
            },
            vec!["next-model".into()],
            Some(BTreeMap::from([(
                "next-model".into(),
                GatewayDiscoveredModel {
                    Tensor: None,
                    Contract: None,
                    Capabilities: vec!["Chat".into()],
                    ContextTokens: Some(4096),
                    MaxOutputTokens: Some(256),
                },
            )])),
            None,
            101,
        )
        .await
        .unwrap();
    let mut Both = Request();
    Both["Routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"second","Revision":2}));
    let Refusal = Change(&F, &Both).await.unwrap_err();
    assert_eq!(Refusal.Params["Cause"], "Model.ContextCapacity");
    let Preview = Change(&F, &Request()).await.unwrap();
    assert_eq!(Preview["Target"]["ContextTokens"], 4096);
    assert_eq!(Preview["Target"]["MaxOutputTokens"], 256);
    assert_eq!(Route(&F, "pool").await["Revision"], 1);
    assert!(F.Evidence.Calls.lock().await.is_empty());
}

#[tokio::test]
async fn HostCostQuotaAndExplicitlyUnsupportedMediaBlockPublication() {
    let F = Setup().await;
    Publish(&F.Host,"Quotas",json!({"Id":"global","Revision":1,"Enabled":true,"Scope":{"Kind":"Host"},"Limits":[{"Id":"daily","Metric":"Cost","Unit":"Currency","Limit":"3","PeriodSeconds":86400,"PeriodAnchorUnixMs":0,"TimeZone":"UTC","Currency":"USD"}]})).await;
    let Preview = Change(&F, &Request()).await.unwrap();
    assert_eq!(Preview["CostIssue"], "Gateway.QuotaEstimateUnavailable");
    let mut Binding = F.Host.Store.Config("Bindings", "a", 1).await.unwrap();
    Binding["Revision"] = json!(2);
    Binding["Capabilities"] = json!(["Chat", "ImageInput"]);
    F.Host
        .Store
        .PublishConfig("Bindings", 1, Binding)
        .await
        .unwrap();
    F.Host
        .Store
        .RecordProbedModels(
            &VersionRef {
                Id: "a".into(),
                Revision: 1,
            },
            vec!["next-model".into()],
            None,
            Some(json!({"next-model":{"Media":{"ImageInput":false}}})),
            102,
        )
        .await
        .unwrap();
    let mut Input = Request();
    Input["Source"]["Revision"] = json!(2);
    let Rejection = Change(&F, &Input).await.unwrap_err();
    assert_eq!(Rejection.Code, "Binding.MediaUnsupported");
    assert!(F.Host.Store.LatestConfig("Bindings", "next").await.is_err());
}

#[tokio::test]
async fn ASharedAgentCannotAcquireTwoRoutesForOneBinding() {
    let F = Setup().await;
    crate::ModelRoutes::Single(&F.Host.Store, "b", 1).await;
    F.Host.PublishConfig(&Caller::LocalOwner,"Agents",0,json!({"Id":"helper","Revision":1,"ModelRoute":{"Id":"second"},"Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).await.unwrap();
    F.Recipe("withAgent",json!({"ModelRoute":{"Id":"b"},"Agents":{"Bindings":{"helper":{"Id":"helper"}},"MaxAgents":4,"MaxActiveExecutions":2,"MaxDepth":2,"MaxExecutions":8,"MaxInboxMessages":8,"MaxInboxBytes":16384,"MaxTranscriptBytes":65536}})).await;
    let mut Input = Request();
    Input["Routes"][0]["Id"] = json!("second");
    let Preview = Change(&F, &Input).await.unwrap();
    assert_eq!(Preview["Impact"][0]["Reference"]["Id"], "helper");
    assert_eq!(Preview["Impact"][1]["Reference"]["Id"], "withAgent");
    Input.as_object_mut().unwrap().remove("ProviderModel");
    Input["Target"] = json!("b");
    let Conflict = Change(&F, &Input).await.unwrap_err();
    assert_eq!(Conflict.Code, "Gateway.ModelRoute");
    assert_eq!(Conflict.Params["Recipe"], "withAgent");
}

fn Rate(Id: &str, Metric: &str) -> Value {
    json!({"Id":Id,"Revision":1,"Instance":{"Id":"a"},"Model":"next-model","Metric":Metric,"Unit":"Token","Currency":"USD","PricePerUnit":"0.000012","EffectiveFromUnixMs":0})
}

#[tokio::test]
async fn PricesAndModelShareOneConfirmationWithoutRewritingTheSource() {
    let F = Setup().await;
    let mut Old = Rate("old", "Input");
    Old["Model"] = json!("a");
    Publish(&F.Host, "Prices", Old).await;
    Publish(&F.Host, "Prices", Rate("next-in", "Input")).await;
    let mut R = Request();
    R["PriceChanges"] = json!([]);
    let Before = Change(&F, &R).await.unwrap();
    assert_eq!(Before["SourcePrices"][0]["Id"], "old");
    let mut Draft = R.clone();
    Draft["PriceChanges"] = json!([
        Rate("next-in", "Input"),
        Rate("next-out", "Output"),
        Rate("cache", "CacheRead")
    ]);
    Draft["PriceChanges"][0]["Revision"] = json!(2);
    Draft["PriceChanges"][0]["PricePerUnit"] = json!("0.000003");
    assert!(Change(&F, &Draft).await.is_err());
    Draft["PriceChanges"][0]["ExcludeMetrics"] = json!(["CacheRead"]);
    let Preview = Change(&F, &Draft).await.unwrap();
    assert_eq!(Preview["Prices"].as_array().unwrap().len(), 3);
    assert_eq!(Change(&F, &R).await.unwrap(), Before);
    Draft["Confirm"] = Preview["Digest"].clone();
    let Applied = Change(&F, &Draft).await.unwrap();
    assert_eq!(Applied["Applied"], true);
    for P in Applied["Prices"].as_array().unwrap() {
        assert!(P["EffectiveFromUnixMs"].as_u64().unwrap() > 0);
    }
    let Reverse = json!({"Source":{"Id":"next","Revision":1},"Target":"a","Routes":[{"Id":"pool","Revision":2}],"PriceChanges":[]});
    let After = Change(&F, &Reverse).await.unwrap();
    assert_eq!(After["Prices"], Before["SourcePrices"]);
    let Input = After["SourcePrices"]
        .as_array()
        .unwrap()
        .iter()
        .find(|P| P["Id"] == "next-in")
        .unwrap();
    assert_eq!(Input["Revision"], 2);
    assert_eq!(Input["PricePerUnit"], "0.000003");
}

#[tokio::test]
async fn DraftsCannotOverwriteDefaultsAndRejectConcurrentPricing() {
    let F = Setup().await;
    let mut Default = Rate("default", "Input");
    Default.as_object_mut().unwrap().remove("Model");
    Publish(&F.Host, "Prices", Default).await;
    let mut R = Request();
    R["PriceChanges"] = json!([Rate("default", "Input"), Rate("out", "Output")]);
    R["PriceChanges"][0]["Revision"] = json!(2);
    assert!(Change(&F, &R).await.is_err());
    R["PriceChanges"][0] = Rate("in", "Input");
    R["PriceChanges"][0]["Model"] = json!("a");
    assert!(Change(&F, &R).await.is_err());
    R["PriceChanges"][0] = Rate("in", "Input");
    R["Confirm"] = Change(&F, &R).await.unwrap()["Digest"].clone();
    Publish(&F.Host, "Prices", Rate("other", "Output")).await;
    assert_eq!(
        Change(&F, &R).await.unwrap_err().Code,
        "Gateway.RevisionConflict"
    );
    assert_eq!(Route(&F, "pool").await["Revision"], 1);
    assert!(F.Host.Store.LatestConfig("Bindings", "next").await.is_err());
    let After = Change(&F, &Request()).await.unwrap();
    assert_eq!(After["Prices"][0]["Id"], "default");
}

#[tokio::test]
async fn WholeReplacementWithdrawsThePreviousNameButKeepsFrozenRevisions() {
    let F = Setup().await;
    let Store = &F.Host.Store;
    let Original = Store.Config("Bindings", "a", 1).await.unwrap();
    let Snapshot = Store.SessionSnapshot(&F.Session).await.unwrap();
    let mut Input = Request();
    Input["Routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"second","Revision":1}));
    Input["Confirm"] = Change(&F, &Input).await.unwrap()["Digest"].clone();
    assert!(Store.LatestConfig("Bindings", "a").await.is_ok());
    Change(&F, &Input).await.unwrap();
    assert_eq!(
        Store.LatestConfig("Bindings", "a").await.unwrap_err().Code,
        "Config.Missing"
    );
    assert_eq!(Store.Config("Bindings", "a", 1).await.unwrap(), Original);
    assert_eq!(Store.SessionSnapshot(&F.Session).await.unwrap(), Snapshot);
    assert_eq!(
        Store
            .LatestConfig("Bindings", "next")
            .await
            .unwrap()
            .Revision,
        1
    );
}

#[tokio::test]
async fn RetainingTheNameRequiresEveryRouteAndAdvancesTheSameBinding() {
    let F = Setup().await;
    let mut Input = Request();
    Input["Target"] = json!("a");
    assert_eq!(
        Change(&F, &Input).await.unwrap_err().Code,
        "Gateway.RevisionConflict"
    );
    Input["Routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"second","Revision":1}));
    let Preview = Change(&F, &Input).await.unwrap();
    assert_eq!(Preview["Target"]["Revision"], 2);
    Input["Confirm"] = Preview["Digest"].clone();
    Change(&F, &Input).await.unwrap();
    let Binding = F.Host.Store.Config("Bindings", "a", 2).await.unwrap();
    assert_eq!(Binding["ProviderModel"], "next-model");
    assert_eq!(Binding["Parameters"]["top_k"], 17);
    assert_eq!(
        Route(&F, "second").await["Candidates"][0]["Target"]["Reference"]["Id"],
        "a"
    );
    assert!(F.Host.Store.LatestConfig("Bindings", "next").await.is_err());
}

#[tokio::test]
async fn ANewReferenceInvalidatesWithdrawalAndKeepsTheSharedNameLive() {
    let F = Setup().await;
    let mut Input = Request();
    Input["Routes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"Id":"second","Revision":1}));
    Input["Confirm"] = Change(&F, &Input).await.unwrap()["Digest"].clone();
    let mut Other = Route(&F, "second").await;
    Other["Id"] = json!("other");
    Other["Aliases"] = json!([]);
    Other["Enabled"] = json!(false);
    Publish(&F.Host, "Routes", Other).await;
    assert_eq!(
        Change(&F, &Input).await.unwrap_err().Code,
        "Gateway.RevisionConflict"
    );
    assert!(F.Host.Store.LatestConfig("Bindings", "next").await.is_err());
    Input.as_object_mut().unwrap().remove("Confirm");
    Input["Confirm"] = Change(&F, &Input).await.unwrap()["Digest"].clone();
    Change(&F, &Input).await.unwrap();
    assert!(F.Host.Store.LatestConfig("Bindings", "a").await.is_ok());
    assert_eq!(
        Route(&F, "other").await["Candidates"][0]["Target"]["Reference"]["Id"],
        "a"
    );
}
