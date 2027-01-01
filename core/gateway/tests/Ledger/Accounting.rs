use super::*;
use ArmillaryServerPorts::Gateway::{Accounting::*, Health::*};

fn Price(Id: &str, Revision: u64, Rate: &str, From: u64) -> Value {
    json!({"Id":Id,"Revision":Revision,"Instance":{"Id":"b"},"Metric":"Output","Unit":"Token","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":From,"Precision":6})
}
fn Reported() -> GatewayUsage {
    serde_json::from_value(json!({"Quantities":[{"Metric":"Output","Unit":"Token","Quantity":"3","Provenance":"Reported"}],"Raw":{"Native":{"completion_tokens":3,"vendor_extra":true}}})).unwrap()
}
#[tokio::test]
async fn PriceSnapshotsAreTimeModelAndRevisionSpecificAndNeverRepriced() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    for (Id, Rev, Rate, From) in [("generic", 1, "0.01", 0), ("generic", 2, "0.02", 2000)] {
        Store
            .PublishGatewayConfiguration(&Publish(
                &format!("{Id}-{Rev}"),
                "Prices",
                Price(Id, Rev, Rate, From),
            ))
            .await
            .unwrap();
    }
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "old"), None, None)
        .await
        .unwrap();
    assert_eq!(Attempt.PriceSnapshot.as_ref().unwrap()[0].Revision, 1);
    let mut Later = Spec(&Snapshot, "future-price");
    Later.Intent.CreatedAtUnixMs = 2000;
    let Later = Prepare(&Store, &Later, None, None).await.unwrap();
    assert_eq!(Later.PriceSnapshot.as_ref().unwrap()[0].Revision, 2);
    let mut Exact = Price("Exact", 1, "0.03", 0);
    Exact["Model"] = json!("same-model");
    Store
        .PublishGatewayConfiguration(&Publish("Exact", "Prices", Exact))
        .await
        .unwrap();
    let ExactAttempt = Prepare(&Store, &Spec(&Snapshot, "Exact"), None, None)
        .await
        .unwrap();
    assert_eq!(ExactAttempt.PriceSnapshot.as_ref().unwrap()[0].Id, "Exact");
    assert_eq!(
        Estimate(Attempt.PriceSnapshot.as_ref().unwrap(), &Reported())[0]
            .Amount
            .as_deref(),
        Some("0.03")
    );
    assert_eq!(
        Estimate(ExactAttempt.PriceSnapshot.as_ref().unwrap(), &Reported())[0]
            .Amount
            .as_deref(),
        Some("0.09")
    );
    assert_eq!(
        Prepare(&Store, &Spec(&Snapshot, "old"), None, None)
            .await
            .unwrap(),
        Attempt
    );
    let mut Changed = Price("generic", 3, "0.02", 2000);
    Changed["Unit"] = json!("Second");
    assert!(
        Store
            .PublishGatewayConfiguration(&Publish("changed-unit", "Prices", Changed))
            .await
            .is_err()
    );
    let mut Duplicate = Price("ambiguous", 1, "0.04", 0);
    Duplicate["Model"] = json!("same-model");
    Store
        .PublishGatewayConfiguration(&Publish("duplicate", "Prices", Duplicate))
        .await
        .unwrap();
    assert_eq!(
        Prepare(&Store, &Spec(&Snapshot, "ambiguous"), None, None)
            .await
            .unwrap_err()
            .Code,
        "Gateway.PriceAmbiguous"
    );
    assert!(
        Store
            .LatestGatewayAttempt("ambiguous")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn PartialNativeObservationsSurviveRestartBackupAndKeepQuotaUnknown() {
    let (Dir, Store, Snapshot) = Setup("Priority", true).await;
    Store
        .PublishGatewayConfiguration(&Publish("price", "Prices", Price("p", 1, "0.01", 0)))
        .await
        .unwrap();
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "Partial"), Some("20"), None)
        .await
        .unwrap();
    assert!(
        Store
            .ObserveGatewayUsage(&Attempt.AttemptId, &Reported())
            .await
            .is_err()
    );
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    Store
        .ObserveGatewayUsage(&Attempt.AttemptId, &Reported())
        .await
        .unwrap();
    Store
        .ObserveGatewayUsage(
            &Attempt.AttemptId,
            &GatewayUsage {
                ReportedTier: None,
                Quantities: vec![],
                Raw: None,
            },
        )
        .await
        .unwrap();
    Store.Close().await;
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    Reopened.RecoverGatewayAttempts(1200).await.unwrap();
    let Page = Reopened.GatewayUsage(&Query()).await.unwrap();
    let View = &Page.Items[0];
    assert_eq!(View.Attempt.State, GatewayAttemptState::Uncertain);
    assert_eq!(
        View.Attempt.Usage.as_ref().unwrap().Quantities[0].Provenance,
        GatewayUsageProvenance::Partial
    );
    assert_eq!(
        View.Attempt.Costs.as_ref().unwrap()[0].Provenance,
        "Partial"
    );
    assert_eq!(
        View.Accounting.as_ref().unwrap().UnresolvedReservations[0].Quantity,
        "20"
    );
    let Total = PageTotals(&Page)
        .unwrap()
        .into_iter()
        .find(|Total| Total.Metric == "Output")
        .unwrap();
    assert_eq!(Total.KnownQuantity, "3");
    assert_eq!(Total.UnknownAttempts, 1);
    assert_eq!(Reopened.RecoverGatewayAttempts(1201).await.unwrap(), 0);
    assert!(
        Reopened
            .ObserveGatewayUsage(&Attempt.AttemptId, &Reported())
            .await
            .is_err()
    );
    let Backup = Dir.path().join("backup");
    Reopened.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Copy = Store::Open(&Restored).await.unwrap();
    assert_eq!(Copy.GatewayUsage(&Query()).await.unwrap(), Page);
}

#[tokio::test]
async fn ObservedProviderUsagePreventsFalseNoExecutionRefunds() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "Failed"), Some("20"), None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    Store
        .ObserveGatewayUsage(&Attempt.AttemptId, &Reported())
        .await
        .unwrap();
    let Fact = FailureRecord {
        Evidence: DriverFailure {
            Kind: FailureKind::BeforeRequest,
            RetryAfterMs: None,
        },
        ErrorCode: "Model.Network".into(),
        AtUnixMs: 1100,
    };
    let Done = Store
        .FailGatewayAttempt(&Attempt.AttemptId, &Fact)
        .await
        .unwrap();
    assert_eq!(Done.State, GatewayAttemptState::Uncertain);
    assert_eq!(
        Done.DispatchEvidence,
        GatewayDispatchEvidence::MayHaveExecuted
    );
    assert_eq!(
        Done.Usage.unwrap().Quantities[0].Quantity.as_deref(),
        Some("3")
    );
    assert_eq!(
        Store.GatewayUsage(&Query()).await.unwrap().Items[0]
            .Accounting
            .as_ref()
            .unwrap()
            .UnresolvedReservations
            .len(),
        1
    );
}

async fn StorePrice(Store: &Store) {
    Store
        .PublishGatewayConfiguration(&Publish("price", "Prices", Price("p", 1, "0.01", 0)))
        .await
        .unwrap();
}

#[tokio::test]
async fn EstimatedPricesSettleCurrencyReservationsAndCount() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    Store.PublishGatewayConfiguration(&Publish("money","Quotas",json!({"Id":"shared","Revision":2,"Enabled":true,"Limits":[{"Id":"spend","Metric":"Cost","Unit":"Currency","Currency":"USD","Limit":"1","PeriodSeconds":60,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}))).await.unwrap();
    StorePrice(&Store).await;
    // This model also supports an unrelated question-based capability.
    let mut Other = Price("auxiliary", 1, "0", 0);
    Other["Metric"] = json!("Decisions");
    Other["Unit"] = json!("Question");
    Store
        .PublishGatewayConfiguration(&Publish("auxiliary", "Prices", Other))
        .await
        .unwrap();
    // A cost limit is reserved from the call's bound: 0.01 USD for each output token.
    let Admit = |Id: &'static str, OutputTokens: u64| RoutedAdmission {
        Bound: Some(ArmillaryServerPorts::Gateway::Ledger::CostBound {
            OutputTokens,
            ..Default::default()
        }),
        AttemptId: Id,
        Candidates: &[],
        Estimates: vec![],
        Execution: None,
        NowUnixMs: 1000,
        EffectiveRequestDigests: Default::default(),
    };
    let Candidates = Admissions();
    let Attempt = PrepareRoutedCall(
        &Store,
        &Spec(&Snapshot, "money"),
        RoutedAdmission {
            Candidates: &Candidates,
            ..Admit("money-a", 40)
        },
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    let mut Response = Response(&Attempt, json!({"Answer":"saved"}), Some("3"));
    Response.Settlement.Costs = ArmillaryServerPorts::Gateway::Accounting::Estimate(
        Attempt.PriceSnapshot.as_ref().unwrap(),
        &Response.Settlement.Usage,
    );
    assert_eq!(Response.Settlement.Costs[0].Prices.len(), 2);
    assert_eq!(Response.Settlement.Costs[0].Amount.as_deref(), Some("0.03"));
    assert_eq!(Response.Settlement.Costs[0].Provenance, "Estimated");
    Store.AcceptGatewayResponse(&Response).await.unwrap();
    Store
        .SettleGatewayAttempt(&Response.Settlement)
        .await
        .unwrap();
    let Page = Store.GatewayUsage(&Query()).await.unwrap();
    assert!(
        Page.Items[0]
            .Accounting
            .as_ref()
            .unwrap()
            .UnresolvedReservations
            .is_empty()
    );
    // The estimated 0.03 is settled; the next call's bound of 0.70 fits under 1 and stays held.
    PrepareRoutedCall(
        &Store,
        &Spec(&Snapshot, "Next"),
        RoutedAdmission {
            Candidates: &Candidates,
            ..Admit("next-a", 70)
        },
    )
    .await
    .unwrap();
    // 0.03 settled and 0.70 held leave less than the 0.30 a third call reserves.
    let Refused = PrepareRoutedCall(
        &Store,
        &Spec(&Snapshot, "over"),
        RoutedAdmission {
            Candidates: &Candidates,
            ..Admit("over-a", 30)
        },
    )
    .await
    .unwrap_err();
    assert_eq!(Refused.Code, "Gateway.QuotaExceeded");
}

#[tokio::test]
async fn MalformedObservationCannotRollbackDurableFailureEvidence() {
    let (Dir, Store, Snapshot) = Setup("Priority", true).await;
    let Attempt = Prepare(
        &Store,
        &Spec(&Snapshot, "observation-fault"),
        Some("20"),
        None,
    )
    .await
    .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1001)
        .await
        .unwrap();
    Store
        .ObserveGatewayUsage(&Attempt.AttemptId, &Reported())
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    let Body: String =
        sqlx::query_scalar("SELECT Body FROM GatewayUsageObservations WHERE AttemptId=?")
            .bind(&Attempt.AttemptId)
            .fetch_one(&Pool)
            .await
            .unwrap();
    sqlx::query("UPDATE GatewayUsageObservations SET Body='Invalid' WHERE AttemptId=?")
        .bind(&Attempt.AttemptId)
        .execute(&Pool)
        .await
        .unwrap();
    let Fact = FailureRecord {
        Evidence: DriverFailure {
            Kind: FailureKind::Unknown,
            RetryAfterMs: Some(1000),
        },
        ErrorCode: "Model.Failed".into(),
        AtUnixMs: 1100,
    };
    let Pending = Store
        .FailGatewayAttempt(&Attempt.AttemptId, &Fact)
        .await
        .unwrap();
    assert_eq!(
        Pending.ErrorCode.as_deref(),
        Some("Gateway.AccountingPending")
    );
    assert_eq!(
        Store
            .GatewayHealth(&Attempt.Decision.Target.Instance, 1200)
            .await
            .unwrap()
            .CooldownUntilMs,
        Some(2100)
    );
    sqlx::query("UPDATE GatewayUsageObservations SET Body=? WHERE AttemptId=?")
        .bind(Body)
        .bind(&Attempt.AttemptId)
        .execute(&Pool)
        .await
        .unwrap();
    Store.RecoverGatewayAttempts(2200).await.unwrap();
    let Done = Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap();
    assert_eq!(Done.State, GatewayAttemptState::Uncertain);
    assert_eq!(Done.ErrorCode.as_deref(), Some("Model.Failed"));
    assert_eq!(
        Done.Usage.unwrap().Quantities[0].Quantity.as_deref(),
        Some("3")
    );
}

#[tokio::test]
async fn AnAttemptWithoutItsPinnedPricesIsInvalidInsteadOfUnpriced() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    Store
        .PublishGatewayConfiguration(&Publish(
            "generic-1",
            "Prices",
            Price("generic", 1, "0.01", 0),
        ))
        .await
        .unwrap();
    let mut Attempt = Prepare(&Store, &Spec(&Snapshot, "pinned"), None, None)
        .await
        .unwrap();
    assert_eq!(
        AttemptEstimate(&Attempt, &Reported()).unwrap(),
        Estimate(Attempt.PriceSnapshot.as_ref().unwrap(), &Reported())
    );
    Attempt.PriceSnapshot = None;
    assert_eq!(
        AttemptEstimate(&Attempt, &Reported()).unwrap_err().Code,
        "Gateway.Invalid"
    );
}

fn Monthly(Revision: u64, Rate: &str) -> Value {
    json!({"Id":"shared","Revision":Revision,"Enabled":true,"Limits":[{
        "Id":"month","Metric":"Cost","Unit":"Currency","Currency":"GBP","Limit":"1",
        "Calendar":"Month","PeriodSeconds":1,"PeriodAnchorUnixMs":0,"TimeZone":"Europe/London",
        "ExchangeRates":[{"From":"USD","Rate":Rate}]
    }]})
}

#[test]
fn MonthFollowsLocalMidnightAndCostsRoundUp() {
    use ArmillaryServerPorts::Gateway::CostQuotas::{Convert, LimitBound, Period};
    let Limit: GatewayQuotaLimit =
        serde_json::from_value(Monthly(1, "0.8")["Limits"][0].clone()).unwrap();
    // 2026-04-01 00:00 BST, after the March daylight-saving transition.
    let April = 1_775_001_600_000 - 3_600_000;
    assert_eq!(Period(&Limit, April - 1).unwrap().1, April);
    assert_eq!(Period(&Limit, April).unwrap().0, April);
    assert_eq!(
        Period(&Limit, 1_767_227_400_000).unwrap().0,
        1_767_225_600_000
    );
    assert_eq!(
        Convert("0.0000001".parse().unwrap(), "USD", &Limit)
            .unwrap()
            .to_string(),
        "0.000001"
    );
    let Price = serde_json::from_value(Price("output", 1, "0.01", 0)).unwrap();
    let Bound = ArmillaryServerPorts::Gateway::Ledger::CostBound {
        OutputTokens: 40,
        ..Default::default()
    };
    assert_eq!(
        LimitBound(std::slice::from_ref(&Price), &Bound, &Limit)
            .unwrap()
            .to_string(),
        "0.32"
    );
    let mut Missing = Limit;
    Missing.ExchangeRates = None;
    assert_eq!(
        LimitBound(&[Price], &Bound, &Missing).unwrap_err().Code,
        "Gateway.ExchangeRateMissing"
    );
}

async fn Balance(Store: &Store) -> GatewayBudgetBalance {
    let Page = Store
        .GatewayConfigurations(&GatewayConfigListRequest {
            Kind: "Quotas".into(),
            Limit: 10,
            AfterId: None,
        })
        .await
        .unwrap();
    Page.Budgets.unwrap().remove(0)
}

#[tokio::test]
async fn MonthlySettlementPinsTheRateAndPartialUsageKeepsTheHold() {
    let (_Dir, Store, Snapshot) = Setup("Priority", true).await;
    Store
        .PublishGatewayConfiguration(&Publish("gbp", "Quotas", Monthly(2, "0.8")))
        .await
        .unwrap();
    StorePrice(&Store).await;
    for (Id, Partial) in [("full", false), ("partial", true)] {
        let mut Spec = Spec(&Snapshot, Id);
        let Now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        Spec.Intent.CreatedAtUnixMs = Now;
        let Attempt = PrepareRoutedCall(
            &Store,
            &Spec,
            RoutedAdmission {
                Bound: Some(ArmillaryServerPorts::Gateway::Ledger::CostBound {
                    OutputTokens: 40,
                    ..Default::default()
                }),
                AttemptId: Id,
                Candidates: &Admissions(),
                Estimates: vec![],
                Execution: None,
                NowUnixMs: Now,
                EffectiveRequestDigests: Default::default(),
            },
        )
        .await
        .unwrap();
        Store.DispatchGatewayAttempt(Id, Now).await.unwrap();
        if !Partial {
            let Before = Balance(&Store).await;
            assert_eq!(
                (
                    Before.Used.as_str(),
                    Before.Held.as_str(),
                    Before.Remaining.as_str()
                ),
                ("0", "0.32", "0.68")
            );
            Store
                .PublishGatewayConfiguration(&Publish("new-rate", "Quotas", Monthly(3, "0.5")))
                .await
                .unwrap();
        }
        let mut Reply = Response(&Attempt, json!({"Answer":"saved"}), Some("4"));
        Reply.Settlement.SettledAtUnixMs = Now;
        if Partial {
            Reply.Settlement.Usage =
                ArmillaryServerPorts::Gateway::Accounting::Partial(&Reply.Settlement.Usage);
        }
        Reply.Settlement.Costs = Estimate(
            Attempt.PriceSnapshot.as_ref().unwrap(),
            &Reply.Settlement.Usage,
        );
        Store.AcceptGatewayResponse(&Reply).await.unwrap();
        Store.SettleGatewayAttempt(&Reply.Settlement).await.unwrap();
        let After = Balance(&Store).await;
        assert_eq!(After.Used, "0.032");
        assert_eq!(After.Held, if Partial { "0.2" } else { "0" });
        assert_eq!(After.Remaining, if Partial { "0.768" } else { "0.968" });
    }
}
