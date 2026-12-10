use super::*;
use ArmillaryCore::Gateway::{Accounting::*, Health::*};

fn price(id: &str, revision: u64, rate: &str, from: u64) -> Value {
    json!({"id":id,"revision":revision,"instance":{"id":"b","revision":1},"metric":"output","unit":"token","currency":"USD","pricePerUnit":rate,"effectiveFromUnixMs":from,"precision":6})
}
fn reported() -> GatewayUsage {
    serde_json::from_value(json!({"quantities":[{"metric":"output","unit":"token","quantity":"3","provenance":"reported"}],"raw":{"native":{"completion_tokens":3,"vendor_extra":true}}})).unwrap()
}
#[tokio::test]
async fn priceSnapshotsAreTimeModelAndRevisionSpecificAndNeverRepriced() {
    let (_dir, store, snapshot) = setup("priority", false).await;
    for (id, rev, rate, from) in [("generic", 1, "0.01", 0), ("generic", 2, "0.02", 2000)] {
        store
            .publishGatewayConfiguration(&publish(
                &format!("{id}-{rev}"),
                "prices",
                price(id, rev, rate, from),
            ))
            .await
            .unwrap();
    }
    let attempt = prepare(&store, &spec(&snapshot, "old"), None, None)
        .await
        .unwrap();
    assert_eq!(attempt.priceSnapshot.as_ref().unwrap()[0].revision, 1);
    let mut later = spec(&snapshot, "future-price");
    later.intent.createdAtUnixMs = 2000;
    let later = prepare(&store, &later, None, None).await.unwrap();
    assert_eq!(later.priceSnapshot.as_ref().unwrap()[0].revision, 2);
    let mut exact = price("exact", 1, "0.03", 0);
    exact["model"] = json!("same-model");
    store
        .publishGatewayConfiguration(&publish("exact", "prices", exact))
        .await
        .unwrap();
    let exactAttempt = prepare(&store, &spec(&snapshot, "exact"), None, None)
        .await
        .unwrap();
    assert_eq!(exactAttempt.priceSnapshot.as_ref().unwrap()[0].id, "exact");
    assert_eq!(
        estimate(attempt.priceSnapshot.as_ref().unwrap(), &reported())[0]
            .amount
            .as_deref(),
        Some("0.03")
    );
    assert_eq!(
        estimate(exactAttempt.priceSnapshot.as_ref().unwrap(), &reported())[0]
            .amount
            .as_deref(),
        Some("0.09")
    );
    assert_eq!(
        prepare(&store, &spec(&snapshot, "old"), None, None)
            .await
            .unwrap(),
        attempt
    );
    let mut changed = price("generic", 3, "0.02", 2000);
    changed["unit"] = json!("second");
    assert!(
        store
            .publishGatewayConfiguration(&publish("changed-unit", "prices", changed))
            .await
            .is_err()
    );
    let mut duplicate = price("ambiguous", 1, "0.04", 0);
    duplicate["model"] = json!("same-model");
    store
        .publishGatewayConfiguration(&publish("duplicate", "prices", duplicate))
        .await
        .unwrap();
    assert_eq!(
        prepare(&store, &spec(&snapshot, "ambiguous"), None, None)
            .await
            .unwrap_err()
            .code,
        "gateway.priceAmbiguous"
    );
    assert!(
        store
            .latestGatewayAttempt("ambiguous")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn partialNativeObservationsSurviveRestartBackupAndKeepQuotaUnknown() {
    let (dir, store, snapshot) = setup("priority", true).await;
    store
        .publishGatewayConfiguration(&publish("price", "prices", price("p", 1, "0.01", 0)))
        .await
        .unwrap();
    let attempt = prepare(&store, &spec(&snapshot, "partial"), Some("20"), None)
        .await
        .unwrap();
    assert!(
        store
            .observeGatewayUsage(&attempt.attemptId, &reported())
            .await
            .is_err()
    );
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    store
        .observeGatewayUsage(&attempt.attemptId, &reported())
        .await
        .unwrap();
    store
        .observeGatewayUsage(
            &attempt.attemptId,
            &GatewayUsage {
                quantities: vec![],
                raw: None,
            },
        )
        .await
        .unwrap();
    store.close().await;
    let reopened = Store::open(dir.path()).await.unwrap();
    reopened.recoverGatewayAttempts(1200).await.unwrap();
    let page = reopened.gatewayUsage(&query()).await.unwrap();
    let view = &page.items[0];
    assert_eq!(view.attempt.state, GatewayAttemptState::Uncertain);
    assert_eq!(
        view.attempt.usage.as_ref().unwrap().quantities[0].provenance,
        GatewayUsageProvenance::Partial
    );
    assert_eq!(
        view.attempt.costs.as_ref().unwrap()[0].provenance,
        "partial"
    );
    assert_eq!(
        view.accounting.as_ref().unwrap().unresolvedReservations[0].quantity,
        "20"
    );
    let total = pageTotals(&page)
        .unwrap()
        .into_iter()
        .find(|total| total.metric == "output")
        .unwrap();
    assert_eq!(total.knownQuantity, "3");
    assert_eq!(total.unknownAttempts, 1);
    assert_eq!(reopened.recoverGatewayAttempts(1201).await.unwrap(), 0);
    assert!(
        reopened
            .observeGatewayUsage(&attempt.attemptId, &reported())
            .await
            .is_err()
    );
    let backup = dir.path().join("backup");
    reopened.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let copy = Store::open(&restored).await.unwrap();
    assert_eq!(copy.gatewayUsage(&query()).await.unwrap(), page);
}

#[tokio::test]
async fn observedProviderUsagePreventsFalseNoExecutionRefunds() {
    let (_dir, store, snapshot) = setup("priority", true).await;
    let attempt = prepare(&store, &spec(&snapshot, "failed"), Some("20"), None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    store
        .observeGatewayUsage(&attempt.attemptId, &reported())
        .await
        .unwrap();
    let fact = FailureRecord {
        evidence: DriverFailure {
            kind: FailureKind::BeforeRequest,
            retryAfterMs: None,
        },
        errorCode: "model.network".into(),
        atUnixMs: 1100,
    };
    let done = store
        .failGatewayAttempt(&attempt.attemptId, &fact)
        .await
        .unwrap();
    assert_eq!(done.state, GatewayAttemptState::Uncertain);
    assert_eq!(
        done.dispatchEvidence,
        GatewayDispatchEvidence::MayHaveExecuted
    );
    assert_eq!(
        done.usage.unwrap().quantities[0].quantity.as_deref(),
        Some("3")
    );
    assert_eq!(
        store.gatewayUsage(&query()).await.unwrap().items[0]
            .accounting
            .as_ref()
            .unwrap()
            .unresolvedReservations
            .len(),
        1
    );
}

async fn storePrice(store: &Store) {
    store
        .publishGatewayConfiguration(&publish("price", "prices", price("p", 1, "0.01", 0)))
        .await
        .unwrap();
}

#[tokio::test]
async fn estimatedPricesSettleCurrencyReservationsAndCount() {
    let (_dir, store, snapshot) = setup("priority", true).await;
    store.publishGatewayConfiguration(&publish("money","quotas",json!({"id":"shared","revision":2,"enabled":true,"limits":[{"id":"spend","metric":"cost","unit":"currency","currency":"USD","limit":"1","periodSeconds":60,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}))).await.unwrap();
    storePrice(&store).await;
    // A cost limit is reserved from the call's bound: 0.01 USD for each output token.
    let admit = |id: &'static str, outputTokens: u64| RoutedAdmission {
        bound: Some(ArmillaryCore::Gateway::Ledger::CostBound {
            outputTokens,
            ..Default::default()
        }),
        attemptId: id,
        candidates: &[],
        estimates: vec![],
        execution: None,
        nowUnixMs: 1000,
        effectiveRequestDigests: Default::default(),
    };
    let candidates = admissions();
    let attempt = prepareRoutedCall(
        &store,
        &spec(&snapshot, "money"),
        RoutedAdmission {
            candidates: &candidates,
            ..admit("money-a", 40)
        },
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    let mut response = response(&attempt, json!({"answer":"saved"}), Some("3"));
    response.settlement.costs = ArmillaryCore::Gateway::Accounting::estimate(
        attempt.priceSnapshot.as_ref().unwrap(),
        &response.settlement.usage,
    );
    assert_eq!(response.settlement.costs[0].provenance, "estimated");
    store.acceptGatewayResponse(&response).await.unwrap();
    store
        .settleGatewayAttempt(&response.settlement)
        .await
        .unwrap();
    let page = store.gatewayUsage(&query()).await.unwrap();
    assert!(
        page.items[0]
            .accounting
            .as_ref()
            .unwrap()
            .unresolvedReservations
            .is_empty()
    );
    // The estimated 0.03 is settled; the next call's bound of 0.70 fits under 1 and stays held.
    prepareRoutedCall(
        &store,
        &spec(&snapshot, "next"),
        RoutedAdmission {
            candidates: &candidates,
            ..admit("next-a", 70)
        },
    )
    .await
    .unwrap();
    // 0.03 settled and 0.70 held leave less than the 0.30 a third call reserves.
    let refused = prepareRoutedCall(
        &store,
        &spec(&snapshot, "over"),
        RoutedAdmission {
            candidates: &candidates,
            ..admit("over-a", 30)
        },
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "gateway.quotaExceeded");
}

#[tokio::test]
async fn malformedObservationCannotRollbackDurableFailureEvidence() {
    let (dir, store, snapshot) = setup("priority", true).await;
    let attempt = prepare(
        &store,
        &spec(&snapshot, "observation-fault"),
        Some("20"),
        None,
    )
    .await
    .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1001)
        .await
        .unwrap();
    store
        .observeGatewayUsage(&attempt.attemptId, &reported())
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    let body: String =
        sqlx::query_scalar("SELECT Body FROM GatewayUsageObservations WHERE AttemptId=?")
            .bind(&attempt.attemptId)
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("UPDATE GatewayUsageObservations SET Body='invalid' WHERE AttemptId=?")
        .bind(&attempt.attemptId)
        .execute(&pool)
        .await
        .unwrap();
    let fact = FailureRecord {
        evidence: DriverFailure {
            kind: FailureKind::Unknown,
            retryAfterMs: Some(1000),
        },
        errorCode: "model.failed".into(),
        atUnixMs: 1100,
    };
    let pending = store
        .failGatewayAttempt(&attempt.attemptId, &fact)
        .await
        .unwrap();
    assert_eq!(
        pending.errorCode.as_deref(),
        Some("gateway.accountingPending")
    );
    assert_eq!(
        store
            .gatewayHealth(&attempt.decision.target.instance, 1200)
            .await
            .unwrap()
            .cooldownUntilMs,
        Some(2100)
    );
    sqlx::query("UPDATE GatewayUsageObservations SET Body=? WHERE AttemptId=?")
        .bind(body)
        .bind(&attempt.attemptId)
        .execute(&pool)
        .await
        .unwrap();
    store.recoverGatewayAttempts(2200).await.unwrap();
    let done = store.gatewayAttempt(&attempt.attemptId).await.unwrap();
    assert_eq!(done.state, GatewayAttemptState::Uncertain);
    assert_eq!(done.errorCode.as_deref(), Some("model.failed"));
    assert_eq!(
        done.usage.unwrap().quantities[0].quantity.as_deref(),
        Some("3")
    );
}

#[tokio::test]
async fn anAttemptWithoutItsPinnedPricesIsInvalidInsteadOfUnpriced() {
    let (_dir, store, snapshot) = setup("priority", false).await;
    store
        .publishGatewayConfiguration(&publish(
            "generic-1",
            "prices",
            price("generic", 1, "0.01", 0),
        ))
        .await
        .unwrap();
    let mut attempt = prepare(&store, &spec(&snapshot, "pinned"), None, None)
        .await
        .unwrap();
    assert_eq!(
        attemptEstimate(&attempt, &reported()).unwrap(),
        estimate(attempt.priceSnapshot.as_ref().unwrap(), &reported())
    );
    attempt.priceSnapshot = None;
    assert_eq!(
        attemptEstimate(&attempt, &reported()).unwrap_err().code,
        "gateway.invalid"
    );
}
