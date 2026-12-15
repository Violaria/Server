use super::*;
use chrono::NaiveTime;
use std::collections::BTreeSet;

pub(super) fn Load(Provider: &str, Text: &str) -> Result<GatewayPriceBook> {
    let Value = serde_json::from_str(Text).map_err(Invalid)?;
    ValidateDocument("GatewayPriceBook", &Value).map_err(Invalid)?;
    let Book: GatewayPriceBook = serde_json::from_value(Value).map_err(Invalid)?;
    if Book.Provider != Provider || !Unique(&Book.Currencies) {
        return Err(Invalid("Invalid price book identity or duplicate currency"));
    }
    for Calendar in Book.Calendars.values() {
        if !Unique(&Calendar.Dates) {
            return Err(Invalid("Repeated date"));
        }
        for Date in &Calendar.Dates {
            Date.parse::<NaiveDate>().map_err(Invalid)?;
        }
    }
    for Schedule in Book.Schedules.values() {
        Schedule
            .TimeZone
            .parse::<chrono_tz::Tz>()
            .map_err(Invalid)?;
        if Schedule
            .Except
            .as_ref()
            .is_some_and(|Key| !Book.Calendars.contains_key(Key))
        {
            return Err(Invalid("Unknown holiday calendar"));
        }
        for Window in &Schedule.Windows {
            for Time in [&Window.Start, &Window.End] {
                NaiveTime::parse_from_str(Time, "%H:%M").map_err(Invalid)?;
            }
            if Window.Start >= Window.End {
                return Err(Invalid("Empty time window"));
            }
        }
    }
    for (Index, Entry) in Book.Models.iter().enumerate() {
        Entry.CheckedOn.parse::<NaiveDate>().map_err(Invalid)?;
        if Entry
            .EffectiveUntilUnixMs
            .is_some_and(|End| End <= Entry.EffectiveFromUnixMs)
            || !Unique(&Entry.Aliases)
            || !Unique(&Entry.Patterns)
            || Entry.Aliases.contains(&Entry.Model)
            || Book.Models[..Index]
                .iter()
                .any(|Prior| Ambiguous(Prior, Entry))
        {
            return Err(Invalid(format!(
                "Invalid or ambiguous price book entry {}",
                Entry.Model
            )));
        }
        for (Index, Rate) in Entry.Rates.iter().enumerate() {
            if !matches!(Rate.Per, 1 | 1000 | 1000000)
                || Rate.Amounts.len() != Book.Currencies.len()
                || Book
                    .Currencies
                    .iter()
                    .any(|Code| !Rate.Amounts.contains_key(Code))
                || Rate
                    .When
                    .as_ref()
                    .and_then(|When| When.Schedule.as_ref())
                    .is_some_and(|Key| !Book.Schedules.contains_key(Key))
                || Entry.Rates[..Index].iter().any(|Prior| {
                    Prior.Metric == Rate.Metric
                        && Prior.Unit == Rate.Unit
                        && (Prior.When.is_none() || Prior.When == Rate.When)
                })
            {
                return Err(Invalid(format!(
                    "Invalid or shadowed price for {}",
                    Entry.Model
                )));
            }
        }
    }
    Ok(Book)
}

fn Unique(Values: &[String]) -> bool {
    Values.iter().collect::<BTreeSet<_>>().len() == Values.len()
}

fn Ambiguous(A: &GatewayBookModel, B: &GatewayBookModel) -> bool {
    A.EffectiveUntilUnixMs
        .is_none_or(|End| B.EffectiveFromUnixMs < End)
        && B.EffectiveUntilUnixMs
            .is_none_or(|End| A.EffectiveFromUnixMs < End)
        && (A.Model == B.Model
            || A.Aliases.iter().any(|Name| B.Aliases.contains(Name))
            || A.Patterns.iter().any(|Name| B.Patterns.contains(Name)))
}
