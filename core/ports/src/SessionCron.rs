//! Same-Session scheduling policy; calendar calculation is shared with service triggers.
use crate::{Calendar, Fault, Result};
use ArmillaryProtocol::{SessionCronRequest, ValidateDocument};

/// A recurring task that states no expiry ends this long after it is created.
pub const DefaultMaxAgeMs: u64 = 7 * 24 * 60 * 60 * 1000;
/// A task repeats on every match of its expression unless the request says otherwise.
pub const DefaultRecurring: bool = true;
/// A task ends with the process that scheduled it unless the request asks for durability.
pub const DefaultDurable: bool = false;
/// An ambiguous local time resolves to its first occurrence unless the request says otherwise.
pub const DefaultFold: &str = "First";
/// Expiry of a task that never expires: a one-shot task without a stated expiry.
pub const NoExpiry: u64 = 0;
/// Expiry of a request: the stated one, else the default age of a recurring
/// task, else none.
fn Expiry(Request: &SessionCronRequest, Recurring: bool, Now: u64) -> Result<u64> {
    match Request.ExpiresAtUnixMs {
        Some(Expires) => Ok(Expires),
        None if Recurring => Now
            .checked_add(DefaultMaxAgeMs)
            .ok_or_else(|| Fault::New("Cron.Time", "Expiry overflows")),
        None => Ok(NoExpiry),
    }
}
pub struct Timing {
    pub Recurring: bool,
    pub Durable: bool,
    pub Fold: String,
    pub Expires: u64,
    pub Next: u64,
}
pub fn Resolve(Request: &SessionCronRequest, Now: u64) -> Result<Timing> {
    ValidateDocument(
        "SessionCronRequest",
        &serde_json::to_value(Request).expect("DTO"),
    )
    .map_err(|Error| Fault::New("Cron.Request", Error))?;
    if Request.Prompt.trim().is_empty() || Request.Prompt.len() > crate::Limits::CronPromptBytes {
        return Err(Fault::New(
            "Cron.Prompt",
            format!(
                "Prompt must be nonblank and at most {} UTF-8 bytes",
                crate::Limits::CronPromptBytes
            ),
        ));
    }
    let Recurring = match Request.Recurring {
        Some(Explicit) => Explicit,
        // Omitted options follow the session schedule policy.
        None => DefaultRecurring,
    };
    let Fold = Request
        .Fold
        .as_ref()
        .map_or_else(|| DefaultFold.into(), Clone::clone);
    let Next = Calendar::Next(&Request.Cron, &Request.Timezone, &Fold, Now)?.ok_or_else(|| {
        Fault::New(
            "Cron.NoMatch",
            format!("No match within {} elapsed days", Calendar::HorizonDays),
        )
    })?;
    let Expires = Expiry(Request, Recurring, Now)?;
    if Expires != NoExpiry && (Expires <= Now || Expires <= Next) {
        return Err(Fault::New(
            "Cron.Expiry",
            "Expiry must allow at least the next nominal occurrence",
        ));
    }
    Ok(Timing {
        Recurring,
        Durable: match Request.Durable {
            Some(Explicit) => Explicit,
            // Omitted options follow the session schedule policy.
            None => DefaultDurable,
        },
        Fold,
        Expires,
        Next,
    })
}
