use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn MetricKey(Limit: &GatewayQuotaLimit) -> (&str, &str, &str) {
    (
        &Limit.Metric,
        &Limit.Unit,
        CurrencyKey(Limit.Currency.as_deref()),
    )
}
/// Currency column of a reservation row: a quantity limit has no currency
/// and is stored under the empty string.
fn CurrencyKey(Currency: Option<&str>) -> &str {
    Currency.unwrap_or("")
}
fn Period(Limit: &GatewayQuotaLimit, Timestamp: u64) -> Result<(u64, u64)> {
    ArmillaryServerPorts::Gateway::CostQuotas::Period(Limit, Timestamp)
}
pub(crate) async fn Group(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<GatewayQuotaGroup> {
    let GatewayConfiguration::Quotas(Value) =
        Gateway::Latest(Transaction, Kinds::Quotas, Id).await?
    else {
        return Err(Invalid("Expected quota group"));
    };
    if !Value.Value.Enabled {
        return Err(Fault::New(
            "Gateway.QuotaDisabled",
            "Quota group does not admit new calls",
        ));
    }
    Ok(Value.Value)
}
/// Current policy revisions cannot erase previous facts or unresolved liabilities.
async fn Consumption(
    Transaction: &mut Transaction<'_, Sqlite>,
    Configured: &GatewayQuotaGroup,
    Limit: &GatewayQuotaLimit,
    Timestamp: u64,
    Exclude: Option<&str>,
) -> Result<(Amount, Amount)> {
    let (Start, End) = Period(Limit, Timestamp)?;
    Scopes::CheckHistory(Transaction, Configured, Start, End, Exclude).await?;
    let Group = &Configured.Id;
    let (Metric, Unit, Currency) = MetricKey(Limit);
    let mut Used = Amount::Zero;
    let mut Held = Amount::Zero;
    let mut Cursor = 0_i64;
    loop {
        let Rows=sqlx::query("SELECT a.Sequence,r.Reserved,r.Actual,r.Status FROM GatewayScopes s JOIN GatewayAttempts a ON a.Id=s.AttemptId LEFT JOIN GatewayReservations r ON r.AttemptId=a.Id AND r.GroupId=s.GroupId AND r.Metric=? AND r.Unit=? AND r.Currency=? WHERE s.GroupId=? AND a.Sequence>? AND (? IS NULL OR a.Id!=?) AND ((coalesce(json_extract(a.Body,'$.DispatchedAtUnixMs'),a.CreatedMs)>=? AND coalesce(json_extract(a.Body,'$.DispatchedAtUnixMs'),a.CreatedMs)<?) OR r.Status IN ('Held','Unknown') OR (r.Status IS NULL AND a.State IN ('Prepared','Dispatched','Streaming','Uncertain'))) ORDER BY a.Sequence LIMIT 200")
            .bind(Metric).bind(Unit).bind(Currency).bind(Group).bind(Cursor).bind(Exclude).bind(Exclude).bind(Start as i64).bind(End as i64).fetch_all(&mut **Transaction).await.map_err(Database)?;
        if Rows.is_empty() {
            break;
        }
        for Row in Rows {
            Cursor = Row.get("Sequence");
            let Status: Option<String> = Row.get("Status");
            let Value = match Status.as_deref() {
                Some("Known") => Row
                    .get::<Option<String>, _>("Actual")
                    .ok_or_else(|| Invalid("Known quota usage is absent"))?,
                Some("Held") => Row.get::<String, _>("Reserved"),
                // An unsettled cost keeps counting the bound reserved at admission.
                Some("Unknown") if Limit.Currency.is_some() => Row.get::<String, _>("Reserved"),
                _ => {
                    return Err(Fault::New(
                        "Gateway.QuotaUncertain",
                        "Historical consumption is unresolved or lacks this metric",
                    ));
                }
            };
            let Total = if Status.as_deref() == Some("Known") {
                &mut Used
            } else {
                &mut Held
            };
            *Total = Total.CheckedAdd(Value.parse()?)?;
        }
    }
    Ok((Used, Held))
}

/// Read under the same snapshot as the current quota revisions. Uncertain
/// history has no trustworthy balance and must never appear as zero usage.
pub(crate) async fn Balances(
    Transaction: &mut Transaction<'_, Sqlite>,
    Items: &[GatewayConfiguration],
    Timestamp: u64,
) -> Result<Vec<GatewayBudgetBalance>> {
    let mut Balances = Vec::new();
    for Item in Items {
        let GatewayConfiguration::Quotas(Group) = Item else {
            continue;
        };
        for Limit in &Group.Value.Limits {
            if Limit.Calendar.as_deref() != Some("Month")
                || !ArmillaryServerPorts::Gateway::CostQuotas::IsCostLimit(Limit)
            {
                continue;
            }
            let (Used, Held) =
                match Consumption(Transaction, &Group.Value, Limit, Timestamp, None).await {
                    Ok(Amounts) => Amounts,
                    Err(Error) if Error.Code == "Gateway.QuotaUncertain" => continue,
                    Err(Error) => return Err(Error),
                };
            let Cap: Amount = Limit.Limit.parse()?;
            let Taken = Used.CheckedAdd(Held)?;
            let Remaining = Cap.CheckedSub(Taken.min(Cap))?;
            let (Start, End) = Period(Limit, Timestamp)?;
            Balances.push(GatewayBudgetBalance {
                Group: Group.Value.Id.clone(),
                LimitId: Limit.Id.clone(),
                Used: Used.to_string(),
                Held: Held.to_string(),
                Remaining: Remaining.to_string(),
                PeriodStartUnixMs: Start,
                PeriodEndUnixMs: End,
            });
        }
    }
    Ok(Balances)
}
pub(super) async fn Reserve(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Attempt: &GatewayAttempt,
    Estimates: &[QuotaEstimate],
    Bound: Option<&ArmillaryServerPorts::Gateway::Ledger::CostBound>,
) -> Result<Vec<GatewayReservation>> {
    if Estimates.len() > 64 {
        return Err(Invalid("Too many quota estimates"));
    }
    let mut Groups: BTreeMap<&str, Vec<&QuotaEstimate>> = BTreeMap::new();
    for Estimate in Estimates {
        Estimate.Quantity.parse::<Amount>()?;
        Groups.entry(&Estimate.Group.Id).or_default().push(Estimate);
    }
    let RequiredGroups = Scopes::Required(Transaction, Call, &Attempt.Decision).await?;
    if Groups
        .keys()
        .any(|Id| !RequiredGroups.iter().any(|Group| Group.Id == *Id))
    {
        return Err(Fault::New(
            "Gateway.QuotaScope",
            "Estimate belongs to a quota outside this call's authority",
        ));
    }
    let mut Result = Vec::new();
    for Required in &RequiredGroups {
        let Id = Required.Id.as_str();
        let Estimates = Groups.get(Id).map_or_else(Default::default, Clone::clone);
        let Configured = Group(Transaction, Id).await?;
        let mut Limits = BTreeSet::new();
        // Cost limits are bounded here, from the prices this attempt pinned.
        let mut Estimates: Vec<QuotaEstimate> = Estimates.into_iter().cloned().collect();
        for Limit in &Configured.Limits {
            if !ArmillaryServerPorts::Gateway::CostQuotas::IsCostLimit(Limit) {
                continue;
            }
            let Bound = Bound.ok_or_else(|| {
                Fault::New(
                    "Gateway.QuotaEstimateUnavailable",
                    "This call has no cost bound for a cost quota",
                )
                .Param("Group", Id.to_owned())
            })?;
            let Prices = Attempt
                .PriceSnapshot
                .as_deref()
                .ok_or_else(|| Invalid("Attempt has no pinned price snapshot"))?;
            let Rates = ArmillaryServerPorts::Gateway::PriceBook::Ceiling(
                Prices,
                Attempt.PricePlan.as_ref(),
                &Attempt.Decision.Target.Driver,
                Bound,
            )?;
            Estimates.push(QuotaEstimate {
                Group: Version(&Configured.Id, Configured.Revision),
                LimitId: Limit.Id.clone(),
                Quantity: Billing::LimitBound(
                    Transaction,
                    &Rates,
                    Attempt.PricePlan.as_ref(),
                    Bound,
                    Limit,
                    Attempt.CreatedAtUnixMs,
                )
                .await?
                .to_string(),
            });
        }
        if Estimates.len() != Configured.Limits.len() {
            if Estimates.is_empty() {
                return Err(Fault::New(
                    "Gateway.QuotaRequired",
                    "An applicable quota group is missing from admission",
                )
                .Param("Group", Required.Id.clone()));
            }
            return Err(Invalid("Every current quota metric requires an estimate"));
        }
        sqlx::query("INSERT INTO GatewayScopes(AttemptId,GroupId) VALUES(?,?)")
            .bind(&Attempt.AttemptId)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        for Estimate in &Estimates {
            if Estimate.Group.Revision != Configured.Revision || !Limits.insert(&Estimate.LimitId) {
                return Err(Fault::New(
                    "Gateway.QuotaRevision",
                    "Quota changed or a metric was duplicated",
                ));
            }
            let Limit = Configured
                .Limits
                .iter()
                .find(|Limit| Limit.Id == Estimate.LimitId)
                .ok_or_else(|| Invalid("Quota metric does not exist"))?;
            let Quantity: Amount = Estimate.Quantity.parse()?;
            let (Used, Held) = Consumption(
                Transaction,
                &Configured,
                Limit,
                Attempt.CreatedAtUnixMs,
                Some(&Attempt.AttemptId),
            )
            .await?;
            if Used.CheckedAdd(Held)?.CheckedAdd(Quantity)? > Limit.Limit.parse()? {
                return Err(Fault::New(
                    "Gateway.QuotaExceeded",
                    "Quota lacks unreserved capacity",
                ));
            }
            let (Start, End) = Period(Limit, Attempt.CreatedAtUnixMs)?;
            let Reservation = GatewayReservation {
                Id: format!(
                    "quota:{}",
                    Digest(format!("{}:{}:{}", Attempt.AttemptId, Id, Limit.Id).as_bytes())
                ),
                QuotaGroup: Version(&Configured.Id, Configured.Revision),
                LimitId: Limit.Id.clone(),
                PeriodStartUnixMs: Start,
                PeriodEndUnixMs: End,
                Quantity: Quantity.to_string(),
                Metric: Limit.Metric.clone(),
                Unit: Limit.Unit.clone(),
                Currency: Limit.Currency.clone(),
            };
            sqlx::query("INSERT INTO GatewayReservations(AttemptId,GroupId,Metric,Unit,Currency,Body,Reserved,Status) VALUES(?,?,?,?,?,?,?,'Held')")
                .bind(&Attempt.AttemptId).bind(Id).bind(&Limit.Metric).bind(&Limit.Unit).bind(CurrencyKey(Limit.Currency.as_deref())).bind(Encode(&Reservation)?).bind(Quantity.to_string()).execute(&mut **Transaction).await.map_err(Database)?;
            Result.push(Reservation);
        }
    }
    Ok(Result)
}
pub(super) async fn Recheck(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Attempt: &GatewayAttempt,
    Timestamp: u64,
) -> Result<()> {
    let Ids: Vec<String> =
        sqlx::query_scalar("SELECT GroupId FROM GatewayScopes WHERE AttemptId=?")
            .bind(&Attempt.AttemptId)
            .fetch_all(&mut **Transaction)
            .await
            .map_err(Database)?;
    for Required in Scopes::Required(Transaction, Call, &Attempt.Decision).await? {
        if !Ids.contains(&Required.Id) {
            return Err(Fault::New(
                "Gateway.QuotaRequired",
                "Current scope policy requires another quota group",
            )
            .Param("Group", Required.Id));
        }
    }
    for Id in Ids {
        let Current = Group(Transaction, &Id).await?;
        for Limit in &Current.Limits {
            let (Used, Held) = Consumption(Transaction, &Current, Limit, Timestamp, None).await?;
            if Used.CheckedAdd(Held)? > Limit.Limit.parse()? {
                return Err(Fault::New(
                    "Gateway.QuotaExceeded",
                    "Current quota was tightened before dispatch",
                ));
            }
        }
    }
    Ok(())
}
fn Quantity(
    Value: &GatewaySettlement,
    Metric: &str,
    Unit: &str,
    Limit: Option<&GatewayQuotaLimit>,
) -> Result<Option<Amount>> {
    let Some(Limit) = Limit.filter(|Limit| Limit.Currency.is_some()) else {
        let Some(Quantity) = Value
            .Usage
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == Metric && Quantity.Unit == Unit)
        else {
            return Ok(None);
        };
        if Quantity.Provenance != GatewayUsageProvenance::Reported {
            return Ok(None);
        }
        return Quantity.Quantity.as_deref().map(str::parse).transpose();
    };
    if Metric != "Cost" || Unit != "Currency" {
        return Err(Invalid("Currency quota must use the cost/currency metric"));
    }
    // A cost the provider confirmed or the price book estimated completely
    // settles; a partial or unavailable one keeps its reservation.
    if Value.Costs.is_empty()
        || Value
            .Costs
            .iter()
            .any(|Cost| !["ProviderConfirmed", "Estimated"].contains(&Cost.Provenance.as_str()))
    {
        return Ok(None);
    }
    let mut Total = Amount::Zero;
    for Cost in &Value.Costs {
        if let Some(C) = &Cost.Conversion
            && Limit.Currency.as_ref() == Some(&C.ReportingCurrency)
        {
            let Some(Amount) = C.ReportingAmount.as_deref() else {
                return Ok(None);
            };
            Total = Total.CheckedAdd(Amount.parse()?)?;
            continue;
        }
        let Amount: Amount = Cost
            .Amount
            .as_deref()
            .ok_or_else(|| Invalid("Settled cost lacks amount"))?
            .parse()?;
        let Currency = Cost
            .Currency
            .as_deref()
            .ok_or_else(|| Invalid("Settled cost lacks currency"))?;
        Total = Total.CheckedAdd(ArmillaryServerPorts::Gateway::CostQuotas::Convert(
            Amount, Currency, Limit,
        )?)?;
    }
    Ok(Some(Total))
}
pub(super) async fn Settle(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Value: &GatewaySettlement,
) -> Result<()> {
    let NoExecution = Value.DispatchEvidence == GatewayDispatchEvidence::NotSent;
    for Reservation in &Attempt.Reservations {
        let Amount = if NoExecution {
            Some(Amount::Zero)
        } else if Reservation.Currency.is_some() {
            // The group revision pinned at admission holds the rates this attempt converts with.
            let GatewayConfiguration::Quotas(Pinned) =
                Gateway::Config(Transaction, Kinds::Quotas, &Reservation.QuotaGroup).await?
            else {
                return Err(Invalid("Expected quota group"));
            };
            let Limit = Pinned
                .Value
                .Limits
                .iter()
                .find(|Limit| Limit.Id == Reservation.LimitId)
                .ok_or_else(|| Invalid("Quota metric does not exist"))?;
            let Reserved: Amount = Reservation.Quantity.parse()?;
            // A call bounded at no cost (a measurement) settles at zero without a priced usage.
            Quantity(Value, &Reservation.Metric, &Reservation.Unit, Some(Limit))?
                .or((Reserved == Amount::Zero).then_some(Amount::Zero))
        } else {
            Quantity(Value, &Reservation.Metric, &Reservation.Unit, None)?
        };
        let Status = if Amount.is_some() { "Known" } else { "Unknown" };
        sqlx::query("UPDATE GatewayReservations SET Actual=?,Status=? WHERE AttemptId=? AND GroupId=? AND Metric=? AND Unit=? AND Currency=?")
            .bind(Amount.map(|Amount|Amount.to_string())).bind(Status).bind(&Attempt.AttemptId).bind(&Reservation.QuotaGroup.Id).bind(&Reservation.Metric).bind(&Reservation.Unit).bind(CurrencyKey(Reservation.Currency.as_deref())).execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(())
}
