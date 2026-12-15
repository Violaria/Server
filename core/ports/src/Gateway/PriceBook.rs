//! Bundled list prices. Reading or quoting a book never consults the Host ledger.
use super::{Amount::Amount, Invalid};
use crate::Result;
use ArmillaryProtocol::*;
use chrono::{DateTime, Datelike, NaiveDate};
use std::sync::LazyLock;

mod Settlement;
#[cfg(test)]
mod Tests;
mod Validation;
pub use Settlement::{Ceiling, Freeze, MatchesModel, Settle, ValidateOverride};

const Books: [(&str, &str); 6] = [
    ("Seed", include_str!("../../priceBooks/Seed.json")),
    ("Grok", include_str!("../../priceBooks/Grok.json")),
    ("Meta", include_str!("../../priceBooks/Meta.json")),
    ("DeepSeek", include_str!("../../priceBooks/DeepSeek.json")),
    ("OpenAI", include_str!("../../priceBooks/OpenAI.json")),
    ("Gemini", include_str!("../../priceBooks/Gemini.json")),
];

static Library: LazyLock<Result<Vec<GatewayPriceBook>>> = LazyLock::new(|| {
    Books
        .iter()
        .map(|(Provider, Text)| Validation::Load(Provider, Text))
        .collect()
});

pub fn Read(Provider: &str) -> Result<&'static GatewayPriceBook> {
    Library
        .as_ref()
        .map_err(Invalid)?
        .iter()
        .find(|Book| Book.Provider == Provider)
        .ok_or_else(|| Invalid("Provider has no bundled price book"))
}

fn Snapshot(Pattern: &str, Name: &str) -> bool {
    let Some(Date) = Pattern
        .strip_suffix('*')
        .and_then(|Prefix| Name.strip_prefix(Prefix))
    else {
        return false;
    };
    let Format = match Date.len() {
        8 => "%Y%m%d",
        10 => "%Y-%m-%d",
        _ => return false,
    };
    NaiveDate::parse_from_str(Date, Format).is_ok_and(|Day| Day.format(Format).to_string() == Date)
}

fn Resolve<'a>(Book: &'a GatewayPriceBook, Name: &str, At: u64) -> Option<&'a GatewayBookModel> {
    Book.Models
        .iter()
        .filter(|Entry| {
            At >= Entry.EffectiveFromUnixMs && Entry.EffectiveUntilUnixMs.is_none_or(|End| At < End)
        })
        .filter_map(|Entry| {
            let Rank = if Entry.Model == Name {
                (2, 0)
            } else if Entry.Aliases.iter().any(|Alias| Alias == Name) {
                (1, 0)
            } else {
                (
                    0,
                    Entry
                        .Patterns
                        .iter()
                        .filter(|Pattern| Snapshot(Pattern, Name))
                        .map(String::len)
                        .max()?,
                )
            };
            Some((Rank, Entry))
        })
        .max_by_key(|(Rank, _)| *Rank)
        .map(|(_, Entry)| Entry)
}

// None means the calendar does not cover the local year. Never continue to a
// cheaper fallback when the dispatch time cannot be classified.
fn Scheduled(Book: &GatewayPriceBook, Key: &str, At: u64) -> Option<bool> {
    let Schedule = Book.Schedules.get(Key)?;
    let Zone: chrono_tz::Tz = Schedule.TimeZone.parse().ok()?;
    let Local = DateTime::from_timestamp_millis(At.try_into().ok()?)?.with_timezone(&Zone);
    if let Some(Name) = &Schedule.Except {
        let Dates = &Book.Calendars.get(Name)?.Dates;
        let Year = Local.format("%Y-").to_string();
        if !Dates.iter().any(|Date| Date.starts_with(&Year)) {
            return None;
        }
        if Dates.contains(&Local.date_naive().to_string()) {
            return Some(false);
        }
    }
    let Time = Local.format("%H:%M").to_string();
    Some(
        Schedule
            .Weekdays
            .contains(&u64::from(Local.weekday().number_from_monday()))
            && Schedule
                .Windows
                .iter()
                .any(|Window| Window.Start <= Time && Time < Window.End),
    )
}

struct Usage<'a> {
    Metric: &'a str,
    Unit: &'a str,
    Count: u64,
    Lifetime: Option<&'a str>,
}

// Omitted optional quantities represent no use of that service.
fn Count(Value: Option<u64>) -> u64 {
    Value.map_or(0, std::convert::identity)
}

fn Quantities(Request: &GatewayPriceQuoteRequest) -> Result<Vec<Usage<'_>>> {
    let Reads = Count(Request.CacheReadTokens);
    let mut Input = Request
        .InputTokens
        .checked_sub(Reads)
        .ok_or_else(|| Invalid("Cache reads exceed input"))?;
    let mut Lines = Vec::new();
    for Write in Request.CacheWrites.iter().flatten() {
        Input = Input
            .checked_sub(Write.Tokens)
            .ok_or_else(|| Invalid("Cached tokens exceed input"))?;
        Lines.push(Usage {
            Metric: "CacheWrite",
            Unit: "Token",
            Count: Write.Tokens,
            Lifetime: Some(&Write.CacheTtl),
        });
    }
    for (Metric, Unit, Count) in [
        ("Input", "Token", Input),
        ("CacheRead", "Token", Reads),
        ("Output", "Token", Request.OutputTokens),
        ("WebSearch", "Request", Count(Request.WebSearchRequests)),
        ("WebFetch", "Request", Count(Request.WebFetchRequests)),
    ] {
        if Count > 0 {
            Lines.push(Usage {
                Metric,
                Unit,
                Count,
                Lifetime: None,
            });
        }
    }

    Ok(Lines)
}

struct Facts<'a> {
    At: u64,
    Input: Option<u64>,
    Region: &'a str,
    Tier: &'a str,
    Batch: bool,
}

impl Facts<'_> {
    fn Matches(
        &self,
        Book: Option<&GatewayPriceBook>,
        When: &GatewayPriceCondition,
        Lifetime: Option<&str>,
    ) -> std::result::Result<bool, &'static str> {
        if When
            .ServiceTier
            .as_deref()
            .is_some_and(|Value| Value != self.Tier)
            || When.Region.as_deref().is_some_and(|R| R != self.Region)
            || When.Batch.is_some_and(|Value| Value != self.Batch)
            || When
                .CacheTtl
                .as_deref()
                .is_some_and(|Value| Some(Value) != Lifetime)
        {
            return Ok(false);
        }
        if let Some(Limit) = When.InputAtLeast
            && self.Input.ok_or("Rate")? < Limit
        {
            return Ok(false);
        }
        if let Some(Name) = &When.Schedule {
            return Scheduled(Book.ok_or("Calendar")?, Name, self.At).ok_or("Calendar");
        }
        Ok(true)
    }
}

fn Rate<'a>(
    Book: &'a GatewayPriceBook,
    Entry: &'a GatewayBookModel,
    Facts: &Facts<'_>,
    Line: &Usage<'_>,
) -> std::result::Result<&'a GatewayBookRate, &'static str> {
    for Rate in &Entry.Rates {
        if Rate.Metric != Line.Metric || Rate.Unit != Line.Unit {
            continue;
        }
        if let Some(When) = &Rate.When
            && !Facts.Matches(Some(Book), When, Line.Lifetime)?
        {
            continue;
        }
        return Ok(Rate);
    }
    Err("Rate")
}

// Twelve decimal places in the book plus six for a million-token unit fit Amount exactly.
fn UnitPrice(Price: &str, Per: u64) -> Result<Amount> {
    let Factor = match Per {
        1 => "1",
        1000 => "0.001",
        1000000 => "0.000001",
        _ => return Err(Invalid("Invalid list price denominator")),
    };
    Price.parse::<Amount>()?.MulCeil(Factor.parse()?, 18)
}

pub fn Quote(Request: GatewayPriceQuoteRequest) -> Result<GatewayPriceQuote> {
    let Book = Read(&Request.Provider)?;
    let Currency = match &Request.Currency {
        Some(Code) => Code.clone(),
        None => {
            if Book.Currencies.iter().any(|Code| Code == "USD") {
                "USD".to_owned()
            } else {
                Book.Currencies[0].clone()
            }
        }
    };
    let mut Reply = GatewayPriceQuote {
        Request,
        Revision: Book.Revision,
        Currency,
        MatchedModel: None,
        Lines: Vec::new(),
        Total: None,
        Unavailable: None,
    };
    let mut Items = Quantities(&Reply.Request)?;
    if !Book.Currencies.contains(&Reply.Currency) {
        Reply.Unavailable = Some("Currency".into());
        return Ok(Reply);
    }
    let Some(Entry) = Resolve(Book, &Reply.Request.Model, Reply.Request.AtUnixMs) else {
        Reply.Unavailable = Some("Model".into());
        return Ok(Reply);
    };
    if Reply.Request.Region.as_deref() == Some("us")
        && !Entry
            .Rates
            .iter()
            .any(|Row| Row.When.as_ref().and_then(|W| W.Region.as_deref()) == Some("us"))
    {
        return Err(Invalid("No US tariff for this model"));
    }
    for (Metric, Count) in Reply.Request.AdditionalQuantities.iter().flatten() {
        if matches!(
            Metric.as_str(),
            "Input" | "Output" | "CacheRead" | "CacheWrite" | "WebSearch" | "WebFetch"
        ) {
            return Err(Invalid("Use the dedicated quote field"));
        }
        let Row = Entry
            .Rates
            .iter()
            .find(|R| R.Metric == *Metric)
            .ok_or_else(|| Invalid("Unknown model metric"))?;
        Items.push(Usage {
            Metric: &Row.Metric,
            Unit: &Row.Unit,
            Count: *Count,
            Lifetime: None,
        });
    }
    Reply.MatchedModel = Some(Entry.Model.clone());
    // A zero-quantity row still shows its applicable unit rate in the console.
    // An unsupported item blocks the total only if the caller actually used it.
    for Row in &Entry.Rates {
        let Lifetime = Row.When.as_ref().and_then(|When| When.CacheTtl.as_deref());
        if !Items.iter().any(|Item| {
            Item.Metric == Row.Metric && Item.Unit == Row.Unit && Item.Lifetime == Lifetime
        }) {
            Items.push(Usage {
                Metric: &Row.Metric,
                Unit: &Row.Unit,
                Lifetime,
                Count: 0,
            });
        }
    }
    let mut Total = Amount::Zero;
    let mut Lines = Vec::new();
    let Facts = Facts {
        At: Reply.Request.AtUnixMs,
        Input: Some(Reply.Request.InputTokens),
        Region: Reply
            .Request
            .Region
            .as_deref()
            .map_or("global", std::convert::identity),
        Tier: Reply
            .Request
            .ReportedTier
            .as_ref()
            .or(Reply.Request.RequestedTier.as_ref())
            .map_or("standard", String::as_str),
        Batch: Reply.Request.Batch,
    };
    for Item in Items {
        let Rate = match Rate(Book, Entry, &Facts, &Item) {
            Ok(Rate) => Rate,
            Err("Rate") if Item.Count == 0 => continue,
            Err(Reason) => {
                Reply.Unavailable = Some(Reason.into());
                return Ok(Reply);
            }
        };
        let Price = &Rate.Amounts[&Reply.Currency];
        let UnitPrice = UnitPrice(Price, Rate.Per)?;
        let Cost = UnitPrice.MulCeil(Amount::from(Item.Count), 18)?;
        Total = Total.CheckedAdd(Cost)?;
        Lines.push(GatewayPriceQuoteLine {
            Metric: Item.Metric.into(),
            Unit: Item.Unit.into(),
            CacheTtl: Item.Lifetime.map(str::to_owned),
            Quantity: Item.Count,
            Per: Rate.Per,
            Price: Price.clone(),
            Amount: Cost.to_string(),
        });
    }
    if Lines.is_empty() {
        Reply.Unavailable = Some("Rate".into());
        return Ok(Reply);
    }
    Reply.Total = Some(Total.to_string());
    Reply.Lines = Lines;
    Ok(Reply)
}
