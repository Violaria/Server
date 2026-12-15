//! Store the matching model and its calendars at admission. No current Host
//! configuration or installed tariff is consulted by the settlement path.
use super::*;
use crate::{
    Fault,
    Gateway::{AbsoluteRate, Accounting, Ledger::CostBound},
};
use std::collections::{BTreeMap, BTreeSet};

mod Selection;
use Selection::*;

pub fn MatchesModel(Price: &GatewayPrice, Model: Option<&str>) -> bool {
    if let Some(Name) = &Price.Model {
        return Some(Name.as_str()) == Model;
    }
    Price.ModelPattern.as_deref().is_none_or(|Pattern| {
        Pattern
            .strip_suffix('*')
            .is_some_and(|Prefix| Model.is_some_and(|Name| Name.starts_with(Prefix)))
    })
}

pub fn ValidateOverride(Provider: &str, Price: &GatewayPrice) -> Result<()> {
    if let Some(Key) = Price.When.as_ref().and_then(|When| When.Schedule.as_ref())
        && !Read(Provider)?.Schedules.contains_key(Key)
    {
        return Err(Invalid("Unknown provider price schedule"));
    }
    if Price.Multiplier.is_some() && !Read(Provider)?.Currencies.contains(&Price.Currency) {
        return Err(Invalid("Multiplier requires a published currency"));
    }
    if Price
        .When
        .as_ref()
        .and_then(|When| When.CacheTtl.as_ref())
        .is_some()
        && Price.Metric != "CacheWrite"
    {
        return Err(Invalid("Cache lifetime only applies to cache writes"));
    }
    Ok(())
}

fn Rank(Price: &GatewayPrice) -> (bool, bool, usize, bool) {
    (
        Price.Instance.is_some(),
        Price.Model.is_some(),
        Price.ModelPattern.as_ref().map_or(0, String::len),
        Price.When.is_some(),
    )
}

pub fn Freeze(
    Driver: &str,
    Model: Option<&str>,
    At: u64,
    mut Prices: Vec<GatewayPrice>,
    Bound: Option<&CostBound>,
) -> Result<(Vec<GatewayPrice>, Option<GatewayPricePlan>)> {
    Prices.retain(|P| MatchesModel(P, Model));
    Prices.sort_by_key(|P| std::cmp::Reverse(Rank(P)));
    let mut Selected: Vec<GatewayPrice> = Vec::new();
    for mut P in Prices {
        let Key = Key::Override(&P, Driver);
        let Same = |Old: &&GatewayPrice| Key.Matches(Old, Driver);
        if Selected
            .iter()
            .filter(Same)
            .any(|Old| Rank(Old) == Rank(&P) && Old.When == P.When)
        {
            return Err(Fault::New(
                "Gateway.PriceAmbiguous",
                "Equally specific price overrides overlap",
            ));
        }
        if Selected.iter().filter(Same).any(|Old| Old.When.is_none()) {
            continue;
        }
        P.Precision = Some(crate::Gateway::PricePrecision(&P));
        Selected.push(P);
    }
    if Selected.len() > 64 {
        return Err(Invalid("Too many frozen prices"));
    }
    let Family = match Driver {
        "Seed-Images" | "Seed-Video" => "Seed",
        Other => Other,
    };
    let mut Frozen = None;
    if let Some(Name) = Model
        && Books.iter().any(|(Provider, _)| *Provider == Family)
    {
        let Book = Read(Family)?;
        if let Some(Entry) = Resolve(Book, Name, At) {
            Frozen = Some(GatewayPriceBook {
                Provider: Book.Provider.clone(),
                Revision: Book.Revision,
                Currencies: Book.Currencies.clone(),
                Calendars: Book.Calendars.clone(),
                Schedules: Book.Schedules.clone(),
                Models: vec![Entry.clone()],
            });
        }
    }
    let RequestedTier = Bound.and_then(|Value| Value.RequestedTier.clone());
    let Batch = Bound.is_some_and(|Value| Value.Batch);
    let Needed = Frozen.is_some()
        || Batch
        || RequestedTier.is_some()
        || Selected.iter().any(|P| {
            P.When.is_some()
                || P.Multiplier.is_some()
                || P.Provider.is_some()
                || P.ModelPattern.is_some()
        });
    Ok((
        Selected,
        Needed.then_some(GatewayPricePlan {
            Region: None,
            BillingCurrency: None,
            BillingRevision: None,
            Book: Frozen,
            RequestedTier,
            Batch,
        }),
    ))
}

fn Tier<'a>(Plan: &'a GatewayPricePlan, Usage: &'a GatewayUsage) -> &'a str {
    let Value = Usage
        .ReportedTier
        .as_deref()
        .or(Plan.RequestedTier.as_deref());
    match Value {
        None | Some("auto" | "standard_only" | "default") => "standard",
        Some("priority") if Plan.Book.as_ref().is_some_and(|B| B.Provider == "OpenAI") => "fast",
        Some(Tier) => Tier,
    }
}

fn SplitKnown(Usage: &GatewayUsage) -> bool {
    let Writes = |Metric: &str| Usage.Quantities.iter().find(|Q| Q.Metric == Metric);
    let Some(Total) = Writes("CacheWrite") else {
        return Writes("CacheWrite5m").is_none() && Writes("CacheWrite1h").is_none();
    };
    let Value = |Q: &GatewayUsageQuantity| Q.Quantity.as_deref()?.parse::<u64>().ok();
    let Some(Total) = Value(Total) else {
        return false;
    };
    match (Writes("CacheWrite5m"), Writes("CacheWrite1h")) {
        (Some(A), Some(B)) => Value(A)
            .zip(Value(B))
            .is_some_and(|(A, B)| A.checked_add(B) == Some(Total)),
        (None, None) => Total == 0,
        _ => false,
    }
}

pub fn Settle(
    Attempt: &GatewayAttempt,
    Plan: &GatewayPricePlan,
    Overrides: &[GatewayPrice],
    Usage: &GatewayUsage,
) -> Result<Vec<GatewayCost>> {
    let Target = &Attempt.Decision.Target;
    let Book = Plan.Book.as_ref();
    let At = Attempt
        .DispatchedAtUnixMs
        .map_or(Attempt.CreatedAtUnixMs, std::convert::identity);
    let Facts = Facts {
        At,
        Input: Usage
            .Quantities
            .iter()
            .find(|Q| Q.Metric == "Input" && Q.Unit == "Token")
            .and_then(|Q| Q.Quantity.as_deref()?.parse().ok()),
        Region: Plan
            .Region
            .as_deref()
            .map_or("global", std::convert::identity),
        Tier: Tier(Plan, Usage),
        Batch: Plan.Batch,
    };
    let mut Resolved = Vec::new();
    let mut Sources = BTreeMap::new();
    for Key in Keys(
        Overrides,
        Book,
        Some(Usage),
        &Target.Driver,
        Plan.BillingCurrency.as_deref(),
    ) {
        if let Some((Price, Source)) = Select(&Key, Overrides, Book, &Facts, &Target.Driver)? {
            Sources.insert(
                (
                    Price.Id.clone(),
                    Price.Metric.clone(),
                    Price.Currency.clone(),
                ),
                Source,
            );
            Resolved.push(Price);
        }
    }
    if Resolved.len() > 64 {
        return Err(Invalid("Too many resolved prices"));
    }
    Exclusions(&mut Resolved, Usage, &Target.Driver);
    let mut Costs = Accounting::Estimate(&Resolved, Usage);
    for Cost in &mut Costs {
        if let Some(Code) = &Cost.Currency {
            for Line in Cost.Lines.iter_mut().flatten() {
                Line.Source =
                    Sources.remove(&(Line.Price.Id.clone(), Line.Metric.clone(), Code.clone()));
            }
        }
    }
    Ok(Costs)
}

/// A reservation covers the maximum applicable charge even if a later tier
/// report or a dispatch across a schedule boundary raises the actual rate.
pub fn Ceiling(
    Prices: &[GatewayPrice],
    Plan: Option<&GatewayPricePlan>,
    Driver: &str,
    Bound: &CostBound,
) -> Result<Vec<GatewayPrice>> {
    let Some(Plan) = Plan else {
        return Ok(Prices.to_vec());
    };
    let Book = Plan.Book.as_ref();
    let mut Result = Vec::new();
    for Key in Keys(Prices, Book, None, Driver, Plan.BillingCurrency.as_deref()) {
        let Published = BaseRates(
            Book,
            &Key,
            Plan.Batch,
            Bound.InputTokens,
            Plan.Region
                .as_deref()
                .map_or("global", std::convert::identity),
        )?;
        let mut Maximum = None;
        let mut Covered = false;
        for Price in Prices.iter().filter(|Price| Key.Matches(Price, Driver)) {
            if Price.When.as_ref().is_some_and(|When| {
                When.Region.as_deref().is_some_and(|R| {
                    R != Plan
                        .Region
                        .as_deref()
                        .map_or("global", std::convert::identity)
                }) || When.Batch.is_some_and(|Batch| Batch != Plan.Batch)
                    || When.InputAtLeast.is_some_and(|Min| Min > Bound.InputTokens)
            }) {
                continue;
            }
            let Value = Effective(Price, Published)?;
            Maximum = Some(Value.max(Maximum.map_or(Amount::Zero, std::convert::identity)));
            if Price.When.is_none() {
                Covered = true;
                break;
            }
        }
        if !Covered {
            Maximum = Maximum.max(Published);
        }
        if let Some(Value) = Maximum {
            Result.push(Key.Price(Value, Book));
        }
    }
    Ok(Result)
}
