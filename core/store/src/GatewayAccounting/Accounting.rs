use super::*;

pub(super) async fn Prices(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<Vec<GatewayPrice>> {
    // Prices follow their instance by ID. The latest applicable revision of each price ID wins. Future revisions
    // do not erase an earlier still-effective interval. Bound candidate count.
    let Rows: Vec<String> = sqlx::query_scalar("WITH eligible AS (SELECT Body,ROW_NUMBER() OVER (PARTITION BY Id ORDER BY Revision DESC) AS N FROM GatewayConfigVersions WHERE Kind=? AND json_extract(Body,'$.Value.Instance.Id')=? AND json_extract(Body,'$.Value.EffectiveFromUnixMs')<=? AND (json_extract(Body,'$.Value.EffectiveUntilUnixMs') IS NULL OR json_extract(Body,'$.Value.EffectiveUntilUnixMs')>?) AND (json_extract(Body,'$.Value.Model') IS NULL OR json_extract(Body,'$.Value.Model')=?)) SELECT Body FROM eligible WHERE n=1 ORDER BY json_extract(Body,'$.Value.Id') LIMIT 129")
        .bind(Kinds::Prices).bind(&Attempt.Decision.Target.Instance.Id)
        .bind(Attempt.CreatedAtUnixMs as i64).bind(Attempt.CreatedAtUnixMs as i64).bind(&Attempt.Decision.Target.Model)
        .fetch_all(&mut **Transaction).await.map_err(Database)?;
    if Rows.len() > 128 {
        return Err(Invalid("Too many applicable price records"));
    }
    let mut Candidates = Rows
        .iter()
        .map(|Row| {
            let GatewayConfiguration::Prices(Config) = Decode(Row)? else {
                return Err(Invalid("Expected price"));
            };
            Ok(Config.Value)
        })
        .collect::<Result<Vec<_>>>()?;
    // Specific rates must be considered first, regardless of their ID spelling.
    Candidates.sort_by_key(|Price| std::cmp::Reverse(Price.Model.is_some()));
    let mut Selected = BTreeMap::<(String, String, String), GatewayPrice>::new();
    for mut Price in Candidates {
        Price.Precision = Some(ArmillaryServerPorts::Gateway::PricePrecision(&Price));
        let Key = (
            Price.Metric.clone(),
            Price.Unit.clone(),
            Price.Currency.clone(),
        );
        if let Some(Old) = Selected.get(&Key) {
            match (Old.Model.is_some(), Price.Model.is_some()) {
                (true, false) => continue,
                (false, true) => {}
                _ => {
                    return Err(Fault::New(
                        "Gateway.PriceAmbiguous",
                        "Overlapping price IDs require an explicit unambiguous configuration",
                    ));
                }
            }
        }
        Selected.insert(Key, Price);
    }
    if Selected.len() > 64 {
        return Err(Invalid("Too many frozen prices"));
    }
    Ok(Selected.into_values().collect())
}
pub(super) async fn Observed(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<Option<GatewayUsage>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayUsageObservations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}
pub(super) async fn Observe(Store: &Store, Id: &str, Usage: &GatewayUsage) -> Result<()> {
    ArmillaryServerPorts::Gateway::ValidateUsage(Usage)?;
    let mut Usage = ArmillaryServerPorts::Gateway::Accounting::Partial(Usage);
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Remote: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations WHERE AttemptId=?)",
    )
    .bind(Id)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Accepted
        || !(matches!(
            Attempt.State,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
        ) || (Attempt.State == GatewayAttemptState::Uncertain
            && (Remote || Attempt.RemoteCapabilityId.is_some())))
    {
        return Err(Fault::New(
            "Gateway.State",
            "Usage observation cannot change a terminal result",
        ));
    }
    // Missing fields in a later metadata frame cannot erase earlier evidence.
    if let Some(Old) = Observed(&mut Transaction, Id).await? {
        if Usage.Raw.is_none() {
            Usage.Raw = Old.Raw;
        }
        for Prior in Old.Quantities {
            match Usage
                .Quantities
                .iter_mut()
                .find(|Quantity| Quantity.Metric == Prior.Metric)
            {
                Some(Quantity)
                    if Quantity.Quantity.is_none()
                        && Quantity.Unit == Prior.Unit
                        && Quantity.IncludedIn == Prior.IncludedIn =>
                {
                    *Quantity = Prior
                }
                None => Usage.Quantities.push(Prior),
                _ => {}
            }
        }
        // An earlier part cannot exceed the total a later frame reports for its parent.
        let Totals: Vec<_> = Usage
            .Quantities
            .iter()
            .map(|Q| (Q.Metric.clone(), Q.Quantity.clone()))
            .collect();
        Usage.Quantities.retain(|Quantity| {
            let (Some(Parent), Some(Child)) = (&Quantity.IncludedIn, &Quantity.Quantity) else {
                return true;
            };
            let Total = Totals
                .iter()
                .find(|(Metric, _)| Metric == Parent)
                .and_then(|(_, Total)| Total.as_ref());
            match (
                Child.parse::<ArmillaryServerPorts::Gateway::Amount::Amount>(),
                Total.map(|Total| Total.parse::<ArmillaryServerPorts::Gateway::Amount::Amount>()),
            ) {
                (Ok(Child), Some(Ok(Total))) => Child <= Total,
                _ => true,
            }
        });
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage)?;
    }
    sqlx::query("INSERT INTO GatewayUsageObservations(AttemptId,Body) VALUES(?,?) ON CONFLICT(AttemptId) DO UPDATE SET Body=excluded.Body")
        .bind(Id).bind(Bounded(&Usage,crate::Limits::GatewayUsageObservationBytes)?).execute(&mut **Transaction).await.map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
pub(super) async fn Status(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<GatewayAccountingStatus> {
    let Issue: Option<String> =
        sqlx::query_scalar("SELECT AccountingError FROM GatewayAttempts WHERE Id=?")
            .bind(&Attempt.AttemptId)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Rows: Vec<String> = sqlx::query_scalar("SELECT Body FROM GatewayReservations WHERE AttemptId=? AND Status IN ('Held','Unknown') ORDER BY GroupId,Metric,Unit,Currency LIMIT 64")
        .bind(&Attempt.AttemptId).fetch_all(&mut **Transaction).await.map_err(Database)?;
    Ok(GatewayAccountingStatus {
        Pending: Issue.is_some(),
        Issue,
        UnresolvedReservations: Rows
            .iter()
            .map(|Encoded| Decode(Encoded))
            .collect::<Result<Vec<_>>>()?,
        ObservedUsage: Observed(Transaction, &Attempt.AttemptId).await?,
    })
}
