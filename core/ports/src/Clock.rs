//! The current time a Session reads, in the zone its Recipe pins, else the zone
//! its person last reported, else the Host's.
use crate::{Fault, Result};
use chrono::{DateTime, Datelike, SecondsFormat, Utc, Weekday};
use serde_json::{Value, json};
use std::path::Path;

pub use chrono_tz::Tz;

pub const ToolName: &str = "GetCurrentTime";

pub fn Now() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}

/// Where a resolved zone came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Recipe,
    Person,
    Host,
}
impl Source {
    pub fn Name(self) -> &'static str {
        match self {
            Self::Recipe => "Recipe",
            Self::Person => "Person",
            Self::Host => "Host",
        }
    }
}

pub fn Zone(Name: &str) -> Option<Tz> {
    Name.parse().ok()
}

/// The Host's default zone: the configured name, else the zone the system is
/// set to, else UTC. A configured name that does not resolve is an error.
pub fn HostZone(Configured: Option<&str>) -> Result<Tz> {
    if let Some(Name) = Configured {
        return Zone(Name).ok_or_else(|| Fault::New("Host.TimeZone", "Unknown IANA time zone"));
    }
    // Declared default: a system without a zoneinfo link keeps UTC.
    Ok(match SystemZone(Path::new("/etc/localtime")) {
        Some(Zone) => Zone,
        None => Tz::UTC,
    })
}

/// The IANA name a `localtime` link points into the zoneinfo tree at.
pub fn SystemZone(Link: &Path) -> Option<Tz> {
    let Target = std::fs::read_link(Link).ok()?;
    let Text = Target.to_str()?;
    let (_, Name) = Text.rsplit_once("zoneinfo/")?;
    Zone(Name)
}

fn Day(Day: Weekday) -> &'static str {
    match Day {
        Weekday::Mon => "Monday",
        Weekday::Tue => "Tuesday",
        Weekday::Wed => "Wednesday",
        Weekday::Thu => "Thursday",
        Weekday::Fri => "Friday",
        Weekday::Sat => "Saturday",
        Weekday::Sun => "Sunday",
    }
}

/// The local time and weekday at `Now` in `Zone`.
pub fn Local(Now: DateTime<Utc>, Zone: Tz) -> Value {
    let Here = Now.with_timezone(&Zone);
    json!({
        "Local": Here.to_rfc3339_opts(SecondsFormat::Secs, false),
        "Weekday": Day(Here.weekday()),
        "TimeZone": Zone.name(),
    })
}

/// The tool's answer. `Person` is added when it differs from a Recipe's zone;
/// `Requested` when the caller named a zone.
pub fn Reading(
    Now: DateTime<Utc>,
    (Zone, From): (Tz, Source),
    Person: Option<Tz>,
    Requested: Option<Tz>,
) -> Value {
    let mut Out = Local(Now, Zone);
    Out["Utc"] = json!(Now.to_rfc3339_opts(SecondsFormat::Secs, true));
    Out["Source"] = json!(From.Name());
    if From == Source::Recipe
        && let Some(Person) = Person
        && Person != Zone
    {
        Out["Person"] = Local(Now, Person);
    }
    if let Some(Requested) = Requested {
        Out["Requested"] = Local(Now, Requested);
    }
    Out
}

/// The zone to read in, in order of the Recipe's, the person's and the Host's.
pub fn Resolve(Recipe: Option<&str>, Person: Option<Tz>, Host: Tz) -> (Tz, Source) {
    if let Some(Zone) = Recipe.and_then(Zone) {
        return (Zone, Source::Recipe);
    }
    match Person {
        Some(Zone) => (Zone, Source::Person),
        None => (Host, Source::Host),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn RecipeZoneAddsPersonWhenDifferent() {
        let Now = Utc.with_ymd_and_hms(2026, 12, 30, 13, 5, 0).unwrap();
        let London = Zone("Europe/London");
        let Resolved = Resolve(Some("America/New_York"), London, Tz::UTC);
        let Out = Reading(Now, Resolved, London, None);
        assert_eq!(Out["TimeZone"], "America/New_York");
        assert_eq!(Out["Source"], "Recipe");
        assert_eq!(Out["Local"], "2026-12-30T08:05:00-05:00");
        assert_eq!(Out["Weekday"], "Wednesday");
        assert_eq!(Out["Person"]["TimeZone"], "Europe/London");
        assert_eq!(Out["Utc"], "2026-12-30T13:05:00Z");
    }

    #[test]
    fn FallsBackFromUnknownRecipeZone() {
        let Resolved = Resolve(Some("Mars/Olympus"), None, Tz::Europe__London);
        assert_eq!(Resolved, (Tz::Europe__London, Source::Host));
    }
}
