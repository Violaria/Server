use super::*;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    Metric: String,
    Unit: String,
    Currency: String,
}

fn Metric(Name: &str, Lifetime: Option<&str>, Driver: &str) -> String {
    match (Name, Lifetime, Driver) {
        ("CacheWrite", Some("30m"), _) => "CacheWrite30m".into(),
        ("CacheWrite", Some("12h"), _) => "CacheWrite12h".into(),
        _ => Name.to_string(),
    }
}

impl Key {
    pub(super) fn Override(Price: &GatewayPrice, Driver: &str) -> Self {
        let Ttl = Price
            .When
            .as_ref()
            .and_then(|When| When.CacheTtl.as_deref());
        Self {
            Metric: Metric(&Price.Metric, Ttl, Driver),
            Unit: Price.Unit.clone(),
            Currency: Price.Currency.clone(),
        }
    }
    pub(super) fn Matches(&self, Price: &GatewayPrice, Driver: &str) -> bool {
        self == &Self::Override(Price, Driver)
    }
    fn Item(&self) -> Usage<'_> {
        let Lifetime = match self.Metric.as_str() {
            "CacheWrite5m" => Some("5m"),
            "CacheWrite1h" => Some("1h"),
            "CacheWrite30m" => Some("30m"),
            "CacheWrite12h" => Some("12h"),
            _ => None,
        };
        Usage {
            Metric: if Lifetime.is_some() {
                "CacheWrite"
            } else {
                &self.Metric
            },
            Unit: &self.Unit,
            Lifetime,
            Count: 0,
        }
    }
    pub(super) fn Price(&self, UnitPrice: Amount, Book: Option<&GatewayPriceBook>) -> GatewayPrice {
        GatewayPrice {
            Id: format!("Book.{}", self.Metric),
            Revision: Book.map_or(1, |B| B.Revision),
            Model: Book.map(|B| B.Models[0].Model.clone()),
            Instance: None,
            Provider: Book.map(|B| B.Provider.clone()),
            Scope: Some("Provider".into()),
            ModelPattern: None,
            Multiplier: None,
            When: None,
            Metric: self.Metric.clone(),
            Unit: self.Unit.clone(),
            Currency: self.Currency.clone(),
            PricePerUnit: Some(UnitPrice.to_string()),
            EffectiveFromUnixMs: 0,
            EffectiveUntilUnixMs: None,
            ExcludeMetrics: None,
            Precision: None,
        }
    }
}

pub(super) fn Keys(
    Prices: &[GatewayPrice],
    Book: Option<&GatewayPriceBook>,
    Usage: Option<&GatewayUsage>,
    Driver: &str,
    Billing: Option<&str>,
) -> BTreeSet<Key> {
    // An explicit billing list is independent of other published currencies.
    // A currency with no list converts from USD at settlement.
    let Chosen = Billing.map(|Code| {
        if Book.is_some_and(|B| !B.Currencies.iter().any(|C| C == Code)) {
            "USD"
        } else {
            Code
        }
    });
    let mut Keys: BTreeSet<_> = Prices
        .iter()
        .filter(|P| Chosen.is_none_or(|Code| P.Currency == Code))
        .map(|P| Key::Override(P, Driver))
        .collect();
    let Some(Book) = Book else {
        return Keys;
    };
    // Existing instance tariffs keep their original billing currency. A bare
    // provider uses one list only, never the sum of independent USD and CNY lists.
    let Currency = if let Some(Code) = Chosen {
        Code
    } else {
        let mut Legacy = Prices
            .iter()
            .filter(|P| P.Instance.is_some() && P.Unit == "Token")
            .map(|P| P.Currency.as_str());
        match Legacy.next() {
            Some(Code) if Legacy.all(|Other| Other == Code) => Code,
            _ => "USD",
        }
    };
    Keys.retain(|Key| Key.Currency == Currency);
    if !Book.Currencies.iter().any(|Code| Code == Currency) {
        return Keys;
    }
    for Row in &Book.Models[0].Rates {
        let Ttl = Row.When.as_ref().and_then(|When| When.CacheTtl.as_deref());
        let Metric = Metric(&Row.Metric, Ttl, Driver);
        if Usage.is_none_or(|U| {
            U.Quantities
                .iter()
                .any(|Q| Q.Metric == Metric && Q.Unit == Row.Unit)
        }) {
            Keys.insert(Key {
                Metric,
                Unit: Row.Unit.clone(),
                Currency: Currency.into(),
            });
        }
    }
    Keys
}

pub(super) fn Effective(Price: &GatewayPrice, Base: Option<Amount>) -> Result<Amount> {
    if let Some(Multiplier) = &Price.Multiplier {
        return Base
            .ok_or_else(|| Invalid("Missing multiplier base"))?
            .MulCeil(Multiplier.parse()?, 18);
    }
    AbsoluteRate(Price)
}

pub(super) fn BaseRates(
    Book: Option<&GatewayPriceBook>,
    Key: &Key,
    Batch: bool,
    Input: u64,
    Region: &str,
) -> Result<Option<Amount>> {
    let Some(Book) = Book else {
        return Ok(None);
    };
    let Item = Key.Item();
    let mut Maximum = None;
    for Row in &Book.Models[0].Rates {
        if Row.Metric != Item.Metric || Row.Unit != Item.Unit {
            continue;
        }
        if let Some(When) = &Row.When
            && (When.Region.as_deref().is_some_and(|R| R != Region)
                || When.Batch.is_some_and(|Value| Value != Batch)
                || When.InputAtLeast.is_some_and(|Limit| Limit > Input)
                || When
                    .CacheTtl
                    .as_deref()
                    .is_some_and(|Ttl| Some(Ttl) != Item.Lifetime))
        {
            continue;
        }
        if let Some(Value) = Row.Amounts.get(&Key.Currency) {
            Maximum = Maximum.max(Some(UnitPrice(Value, Row.Per)?));
        }
    }
    Ok(Maximum)
}

fn Winner<'a>(
    Key: &Key,
    Prices: &'a [GatewayPrice],
    Book: Option<&GatewayPriceBook>,
    Facts: &Facts<'_>,
    Driver: &str,
) -> Result<Option<&'a GatewayPrice>> {
    let mut Winner = None;
    for Price in Prices.iter().filter(|P| Key.Matches(P, Driver)) {
        if let Some(Prior) = Winner
            && Rank(Prior) > Rank(Price)
        {
            break;
        }
        if let Some(When) = &Price.When
            && !Facts
                .Matches(Book, When, Key.Item().Lifetime)
                .map_err(Invalid)?
        {
            continue;
        }
        if Winner.is_some() {
            return Err(Invalid("Overlapping price conditions"));
        }
        Winner = Some(Price);
    }
    Ok(Winner)
}

pub(super) fn Select(
    Key: &Key,
    Prices: &[GatewayPrice],
    Book: Option<&GatewayPriceBook>,
    Facts: &Facts<'_>,
    Driver: &str,
) -> Result<Option<(GatewayPrice, GatewayPriceSource)>> {
    let Host = Winner(Key, Prices, Book, Facts, Driver)?;
    let NeedsBook = Host.is_none_or(|P| P.Multiplier.is_some());
    let mut Source = GatewayPriceSource {
        Kind: "Book".into(),
        PricePerUnit: String::new(),
        Provider: Some(Driver.into()),
        MatchedModel: None,
        BookRevision: None,
        When: None,
        Multiplier: None,
    };
    let Base = if NeedsBook {
        let Some(Book) = Book else {
            if Host.is_some() {
                return Err(Invalid("Missing model for price multiplier"));
            }
            return Ok(None);
        };
        let Entry = &Book.Models[0];
        if Entry
            .EffectiveUntilUnixMs
            .is_some_and(|End| Facts.At >= End)
        {
            return Err(Invalid("Expired frozen tariff"));
        }
        let Item = Key.Item();
        if !Entry
            .Rates
            .iter()
            .any(|R| R.Metric == Item.Metric && R.Unit == Item.Unit)
            && Host.is_none()
        {
            return Ok(None);
        }
        let Row = Rate(Book, Entry, Facts, &Item).map_err(Invalid)?;
        Source.When = Row.When.clone();
        Source.MatchedModel = Some(Entry.Model.clone());
        Source.BookRevision = Some(Book.Revision);
        Some(UnitPrice(
            Row.Amounts
                .get(&Key.Currency)
                .ok_or_else(|| Invalid("Missing price currency"))?,
            Row.Per,
        )?)
    } else {
        None
    };
    let Price = if let Some(Override) = Host {
        let mut Price = Override.clone();
        Price.Metric = Key.Metric.clone();
        Price.PricePerUnit = Some(Effective(Override, Base)?.to_string());
        Source.Kind = if Price.Instance.is_some() {
            "Instance"
        } else {
            "Provider"
        }
        .into();
        Source.Multiplier = Price.Multiplier.take();
        if !NeedsBook {
            Source.When = Price.When.clone();
        }
        Price
    } else {
        Key.Price(Base.ok_or_else(|| Invalid("Missing book rate"))?, Book)
    };
    Source.PricePerUnit = Price
        .PricePerUnit
        .clone()
        .ok_or_else(|| Invalid("Missing unit price"))?;
    Ok(Some((Price, Source)))
}

pub(super) fn Exclusions(Prices: &mut [GatewayPrice], Usage: &GatewayUsage, Driver: &str) {
    let Cache: Vec<_> = Prices
        .iter()
        .filter(|Price| {
            Price.Unit == "Token"
                && matches!(
                    Price.Metric.as_str(),
                    "CacheRead"
                        | "CacheWrite5m"
                        | "CacheWrite1h"
                        | "CacheWrite30m"
                        | "CacheWrite12h"
                )
                && Usage.Quantities.iter().any(|Q| Q.Metric == Price.Metric)
        })
        .map(|P| (P.Currency.clone(), P.Metric.clone()))
        .collect();
    for Price in Prices
        .iter_mut()
        .filter(|P| P.Metric == "Input" && P.Unit == "Token")
    {
        let Excluded = Price.ExcludeMetrics.get_or_insert_with(Vec::new);
        for Name in Excluded.iter_mut() {
            *Name = Metric(Name, None, Driver);
        }
        for (Currency, Metric) in &Cache {
            if *Currency == Price.Currency && !Excluded.contains(Metric) {
                Excluded.push(Metric.clone());
            }
        }
    }
}
