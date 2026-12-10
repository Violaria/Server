use super::*;

pub(super) async fn prices(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<Vec<GatewayPrice>> {
    // The latest applicable revision of each price ID wins. Future revisions
    // do not erase an earlier still-effective interval. Bound candidate count.
    let rows: Vec<String> = sqlx::query_scalar("WITH eligible AS (SELECT Body,ROW_NUMBER() OVER (PARTITION BY Id ORDER BY Revision DESC) AS N FROM GatewayConfigVersions WHERE Kind=? AND json_extract(Body,'$.value.instance.id')=? AND json_extract(Body,'$.value.instance.revision')=? AND json_extract(Body,'$.value.effectiveFromUnixMs')<=? AND (json_extract(Body,'$.value.effectiveUntilUnixMs') IS NULL OR json_extract(Body,'$.value.effectiveUntilUnixMs')>?) AND (json_extract(Body,'$.value.model') IS NULL OR json_extract(Body,'$.value.model')=?)) SELECT Body FROM eligible WHERE n=1 ORDER BY json_extract(Body,'$.value.id') LIMIT 129")
        .bind(Kinds::PRICES).bind(&attempt.decision.target.instance.id).bind(attempt.decision.target.instance.revision as i64)
        .bind(attempt.createdAtUnixMs as i64).bind(attempt.createdAtUnixMs as i64).bind(&attempt.decision.target.model)
        .fetch_all(&mut **transaction).await.map_err(database)?;
    if rows.len() > 128 {
        return Err(invalid("Too many applicable price records"));
    }
    let mut candidates = rows
        .iter()
        .map(|row| {
            let GatewayConfiguration::Prices(config) = decode(row)? else {
                return Err(invalid("Expected price"));
            };
            Ok(config.value)
        })
        .collect::<Result<Vec<_>>>()?;
    // Specific rates must be considered first, regardless of their ID spelling.
    candidates.sort_by_key(|price| std::cmp::Reverse(price.model.is_some()));
    let mut selected = BTreeMap::<(String, String, String), GatewayPrice>::new();
    for mut price in candidates {
        price.precision = Some(ArmillaryCore::Gateway::pricePrecision(&price));
        let key = (
            price.metric.clone(),
            price.unit.clone(),
            price.currency.clone(),
        );
        if let Some(old) = selected.get(&key) {
            match (old.model.is_some(), price.model.is_some()) {
                (true, false) => continue,
                (false, true) => {}
                _ => {
                    return Err(Fault::new(
                        "gateway.priceAmbiguous",
                        "Overlapping price IDs require an explicit unambiguous configuration",
                    ));
                }
            }
        }
        selected.insert(key, price);
    }
    if selected.len() > 64 {
        return Err(invalid("Too many frozen prices"));
    }
    Ok(selected.into_values().collect())
}
pub(super) async fn observed(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<Option<GatewayUsage>> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayUsageObservations WHERE AttemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    body.as_deref().map(decode).transpose()
}
pub(super) async fn observe(store: &Store, id: &str, usage: &GatewayUsage) -> Result<()> {
    ArmillaryCore::Gateway::validateUsage(usage)?;
    let mut usage = ArmillaryCore::Gateway::Accounting::partial(usage);
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    let remote: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations WHERE AttemptId=?)",
    )
    .bind(id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if accepted
        || !(matches!(
            attempt.state,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
        ) || (attempt.state == GatewayAttemptState::Uncertain
            && (remote || attempt.remoteCapabilityId.is_some())))
    {
        return Err(Fault::new(
            "gateway.state",
            "Usage observation cannot change a terminal result",
        ));
    }
    // Missing fields in a later metadata frame cannot erase earlier evidence.
    if let Some(old) = observed(&mut transaction, id).await? {
        if usage.raw.is_none() {
            usage.raw = old.raw;
        }
        for prior in old.quantities {
            match usage
                .quantities
                .iter_mut()
                .find(|quantity| quantity.metric == prior.metric)
            {
                Some(quantity)
                    if quantity.quantity.is_none()
                        && quantity.unit == prior.unit
                        && quantity.includedIn == prior.includedIn =>
                {
                    *quantity = prior
                }
                None => usage.quantities.push(prior),
                _ => {}
            }
        }
        // An earlier part cannot exceed the total a later frame reports for its parent.
        let totals: Vec<_> = usage
            .quantities
            .iter()
            .map(|q| (q.metric.clone(), q.quantity.clone()))
            .collect();
        usage.quantities.retain(|quantity| {
            let (Some(parent), Some(child)) = (&quantity.includedIn, &quantity.quantity) else {
                return true;
            };
            let total = totals
                .iter()
                .find(|(metric, _)| metric == parent)
                .and_then(|(_, total)| total.as_ref());
            match (
                child.parse::<ArmillaryCore::Gateway::Amount::Amount>(),
                total.map(|total| total.parse::<ArmillaryCore::Gateway::Amount::Amount>()),
            ) {
                (Ok(child), Some(Ok(total))) => child <= total,
                _ => true,
            }
        });
        ArmillaryCore::Gateway::validateUsage(&usage)?;
    }
    sqlx::query("INSERT INTO GatewayUsageObservations(AttemptId,Body) VALUES(?,?) ON CONFLICT(AttemptId) DO UPDATE SET Body=excluded.Body")
        .bind(id).bind(bounded(&usage,crate::Limits::GATEWAY_USAGE_OBSERVATION_BYTES)?).execute(&mut **transaction).await.map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
pub(super) async fn status(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<GatewayAccountingStatus> {
    let issue: Option<String> =
        sqlx::query_scalar("SELECT AccountingError FROM GatewayAttempts WHERE Id=?")
            .bind(&attempt.attemptId)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    let rows: Vec<String> = sqlx::query_scalar("SELECT Body FROM GatewayReservations WHERE AttemptId=? AND Status IN ('held','unknown') ORDER BY GroupId,Metric,Unit,Currency LIMIT 64")
        .bind(&attempt.attemptId).fetch_all(&mut **transaction).await.map_err(database)?;
    Ok(GatewayAccountingStatus {
        pending: issue.is_some(),
        issue,
        unresolvedReservations: rows
            .iter()
            .map(|encoded| decode(encoded))
            .collect::<Result<Vec<_>>>()?,
        observedUsage: observed(transaction, &attempt.attemptId).await?,
    })
}
