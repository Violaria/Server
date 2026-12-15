//! Append-only Host accounting settings. Instance currency is frozen at
//! admission, while direct exchange rates are resolved at settlement.
use super::*;
use ArmillaryServerPorts::Gateway::{CostQuotas, Ledger::CostBound};
type Tx<'a> = Transaction<'a, Sqlite>;

fn Now() -> u64 {
    chrono::Utc::now().timestamp_millis() as u64
}

async fn Current(
    T: &mut Tx<'_>,
    Kind: &str,
    Id: &str,
    At: u64,
) -> Result<Option<GatewayBillingRule>> {
    let Body:Option<String>=sqlx::query_scalar("SELECT Body FROM GatewayBilling WHERE Kind=? AND Id=? AND ActiveMs<=? ORDER BY ActiveMs DESC,Revision DESC LIMIT 1")
 .bind(Kind).bind(Id).bind(At as i64).fetch_optional(&mut **T).await.map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}
async fn Report(T: &mut Tx<'_>, At: u64) -> Result<(String, u64)> {
    match Current(T, "Reporting", "Host", At).await? {
        Some(R) => Ok((
            R.ReportingCurrency
                .ok_or_else(|| Invalid("Missing reporting currency"))?,
            R.Revision,
        )),
        None => Ok(("USD".into(), 0)),
    }
}
async fn List(T: &mut Tx<'_>, Kind: &str, At: u64) -> Result<Vec<GatewayBillingRule>> {
    let Rows:Vec<String>=sqlx::query_scalar("SELECT Body FROM (SELECT Body,Id,ROW_NUMBER() OVER(PARTITION BY Id ORDER BY ActiveMs DESC,Revision DESC) AS N FROM GatewayBilling WHERE Kind=? AND ActiveMs<=?) WHERE N=1 ORDER BY Id LIMIT 4097")
 .bind(Kind).bind(At as i64).fetch_all(&mut **T).await.map_err(Database)?;
    if Rows.len() > 4096 {
        return Err(Invalid("Too many billing rules"));
    }
    Rows.iter().map(|S| Decode(S)).collect()
}
impl Store {
    pub async fn BillingSettings(&self) -> Result<GatewayBillingSettings> {
        let mut T = self.Pool.begin().await.map_err(Database)?;
        let At = Now();
        let (ReportingCurrency, ReportingRevision) = Report(&mut T, At).await?;
        Ok(GatewayBillingSettings {
            ReportingCurrency,
            ReportingRevision,
            Instances: List(&mut T, "Instance", At).await?,
            Rates: List(&mut T, "ExchangeRates", i64::MAX as u64).await?,
            CurrentRates: List(&mut T, "ExchangeRates", At).await?,
        })
    }
    pub async fn PublishBilling(&self, Rule: GatewayBillingRule) -> Result<GatewayBillingRule> {
        ValidateDocument("GatewayBillingRule", &json!(Rule)).map_err(Invalid)?;
        let mut T = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Id = match Rule.Kind.as_str() {
            "Reporting" => "Host".into(),
            "Instance" => {
                let Id = Rule
                    .InstanceId
                    .as_deref()
                    .ok_or_else(|| Invalid("Missing instance"))?;
                Gateway::Live(&mut T, "Instances", &ConfigRef { Id: Id.into() }).await?;
                Id.to_string()
            }
            "ExchangeRates" => {
                if Rule.From == Rule.To
                    || Rule.Source.as_ref().is_none_or(|S| S.trim().is_empty())
                    || Rule
                        .Rate
                        .as_deref()
                        .ok_or_else(|| Invalid("Missing exchange rate"))?
                        .parse::<Amount>()?
                        == Amount::Zero
                {
                    return Err(Invalid(
                        "Expected distinct currencies, source and positive exchange rate",
                    ));
                }
                format!(
                    "{}/{}",
                    Rule.From
                        .as_deref()
                        .ok_or_else(|| Invalid("Missing source currency"))?,
                    Rule.To
                        .as_deref()
                        .ok_or_else(|| Invalid("Missing target currency"))?
                )
            }
            _ => return Err(Invalid("Unknown billing configuration")),
        };
        let Active = Rule
            .EffectiveFromUnixMs
            .map_or_else(Now, std::convert::identity);
        let Prior = Current(&mut T, &Rule.Kind, &Id, i64::MAX as u64).await?;
        if Prior.as_ref() == Some(&Rule) {
            return Ok(Rule);
        }
        if Rule.Revision != Prior.as_ref().map_or(1, |R| R.Revision + 1)
            || Prior
                .and_then(|R| R.EffectiveFromUnixMs)
                .is_some_and(|At| At > Active)
        {
            return Err(Fault::New(
                "Gateway.RevisionConflict",
                "Refresh the billing revision and effective date",
            ));
        }
        sqlx::query(
            "INSERT INTO GatewayBilling(Kind,Id,Revision,ActiveMs,Body) VALUES (?,?,?,?,?)",
        )
        .bind(&Rule.Kind)
        .bind(Id)
        .bind(Rule.Revision as i64)
        .bind(Active as i64)
        .bind(Encode(&Rule)?)
        .execute(&mut **T)
        .await
        .map_err(Database)?;
        T.Commit().await.map_err(Database)?;
        Ok(Rule)
    }
}

pub(crate) async fn Pin(
    T: &mut Tx<'_>,
    Instance: &VersionRef,
    Plan: &mut Option<GatewayPricePlan>,
) -> Result<()> {
    let Id = &Instance.Id;
    if let Some(P) = Plan
        && P.Book.as_ref().is_some_and(|Book| Book.Provider == "Grok")
    {
        let Body = Gateway::Existing(T, "Instances", Instance).await?;
        let Region = Body["Parameters"]["Region"]
            .as_str()
            .map_or("global", std::convert::identity);
        if Body["Driver"] != "Armillary" {
            P.Region = Some(Region.into());
        }
    }
    if let Some(Rule) = Current(T, "Instance", Id, Now()).await? {
        let P = Plan.get_or_insert_with(|| GatewayPricePlan {
            Region: None,
            BillingCurrency: None,
            BillingRevision: None,
            RequestedTier: None,
            Batch: false,
            Book: None,
        });
        P.BillingCurrency = Rule.BillingCurrency;
        P.BillingRevision = Some(Rule.Revision);
    }
    Ok(())
}
async fn Exchange(
    T: &mut Tx<'_>,
    At: u64,
    From: &str,
    To: &str,
    Value: Amount,
    Rates: &mut Vec<GatewayBillingRule>,
) -> Result<Option<Amount>> {
    if From == To {
        return Ok(Some(Value));
    }
    let Some(Rule) = Current(T, "ExchangeRates", &format!("{From}/{To}"), At).await? else {
        return Ok(None);
    };
    if Rule.Source.as_deref() == Some("https://exchangerate.fun/")
        && Rule
            .EffectiveFromUnixMs
            .is_none_or(|Time| At.saturating_sub(Time) > 3 * 3600_000)
    {
        return Ok(None);
    }
    let Factor = Rule
        .Rate
        .as_deref()
        .ok_or_else(|| Invalid("Missing rate"))?
        .parse()?;
    Rates.push(Rule);
    // An unrepresentable report must not discard a provider response.
    Ok(Value.MulCeil(Factor, 18).ok())
}
fn Currency<'a>(Plan: Option<&'a GatewayPricePlan>, Code: &'a str) -> &'a str {
    Plan.and_then(|P| P.BillingCurrency.as_deref())
        .map_or(Code, std::convert::identity)
}
pub(super) async fn Convert(
    T: &mut Tx<'_>,
    A: &GatewayAttempt,
    Costs: &mut [GatewayCost],
    At: u64,
) -> Result<()> {
    let (ReportingCurrency, ReportingRevision) = Report(T, At).await?;
    for Cost in Costs {
        let (Some(Code), Some(Raw)) = (&Cost.Currency, &Cost.Amount) else {
            continue;
        };
        let BillingCurrency = Currency(A.PricePlan.as_ref(), Code);
        let InstanceRevision = A.PricePlan.as_ref().and_then(|P| P.BillingRevision);
        if InstanceRevision.is_none() && ReportingRevision == 0 && Code == &ReportingCurrency {
            continue;
        }
        let mut Rates = vec![];
        let Billed = Exchange(T, At, Code, BillingCurrency, Raw.parse()?, &mut Rates).await?;
        let Reported = if let Some(B) = Billed {
            Exchange(T, At, BillingCurrency, &ReportingCurrency, B, &mut Rates).await?
        } else {
            None
        };
        Cost.Conversion = Some(GatewayConversion {
            BillingCurrency: BillingCurrency.into(),
            BillingAmount: Billed.map(|N| N.to_string()),
            ReportingCurrency: ReportingCurrency.clone(),
            ReportingAmount: Reported.map(|N| N.to_string()),
            ReportingRevision,
            InstanceRevision,
            Rates,
        });
    }
    Ok(())
}

pub(crate) async fn LimitBound(
    T: &mut Tx<'_>,
    Prices: &[GatewayPrice],
    Plan: Option<&GatewayPricePlan>,
    Bound: &CostBound,
    Limit: &GatewayQuotaLimit,
    At: u64,
) -> Result<Amount> {
    let (Report, _) = Report(T, At).await?;
    if Limit.Currency.as_ref() != Some(&Report) {
        return CostQuotas::LimitBound(Prices, Bound, Limit);
    }
    let mut Sum = Amount::Zero;
    for (Code, Value) in CostQuotas::CostBound(Prices, Bound)? {
        let Billing = Currency(Plan, &Code);
        let mut Amount = Value;
        for (From, To) in [(Code.as_str(), Billing), (Billing, Report.as_str())] {
            Amount = Exchange(T, At, From, To, Amount, &mut vec![])
                .await?
                .ok_or_else(|| {
                    Fault::New(
                        "Gateway.ExchangeRateMissing",
                        "A monetary quota requires an effective exchange rate",
                    )
                    .Param("From", From.to_owned())
                    .Param("To", To.to_owned())
                })?;
        }
        Sum = Sum.CheckedAdd(Amount)?;
    }
    Ok(Sum)
}
