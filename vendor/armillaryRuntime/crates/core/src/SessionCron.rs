//! Same-Session scheduling policy; calendar calculation is shared with service triggers.
use crate::{Fault, Result, Calendar};
use ArmillaryProtocol::{SessionCronRequest, ValidateDocument};

/// A recurring task that states no expiry ends this long after it is created.
pub const DEFAULT_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// A task repeats on every match of its expression unless the request says otherwise.
pub const DEFAULT_RECURRING: bool = true;
/// A task ends with the process that scheduled it unless the request asks for durability.
pub const DEFAULT_DURABLE: bool = false;
/// An ambiguous local time resolves to its first occurrence unless the request says otherwise.
pub const DEFAULT_FOLD: &str = "first";
/// Expiry of a task that never expires: a one-shot task without a stated expiry.
pub const NO_EXPIRY: u64 = 0;
/// Expiry of a request: the stated one, else the default age of a recurring
/// task, else none.
fn expiry(request: &SessionCronRequest, recurring: bool, now: u64) -> Result<u64> {
    match request.expiresAtUnixMs {
        Some(expires) => Ok(expires),
        None if recurring => now
            .checked_add(DEFAULT_MAX_AGE_MS)
            .ok_or_else(|| Fault::new("cron.time", "Expiry overflows")),
        None => Ok(NO_EXPIRY),
    }
}
pub struct Timing {
    pub recurring: bool,
    pub durable: bool,
    pub fold: String,
    pub expires: u64,
    pub next: u64,
}
pub fn resolve(request: &SessionCronRequest, now: u64) -> Result<Timing> {
    ValidateDocument(
        "SessionCronRequest",
        &serde_json::to_value(request).expect("DTO"),
    )
    .map_err(|error| Fault::new("cron.request", error))?;
    if request.prompt.trim().is_empty() || request.prompt.len() > crate::Limits::CRON_PROMPT_BYTES {
        return Err(Fault::new(
            "cron.prompt",
            format!(
                "Prompt must be nonblank and at most {} UTF-8 bytes",
                crate::Limits::CRON_PROMPT_BYTES
            ),
        ));
    }
    let recurring = request.recurring.unwrap_or(DEFAULT_RECURRING);
    let fold = request.fold.clone().unwrap_or_else(|| DEFAULT_FOLD.into());
    let next = Calendar::next(&request.cron, &request.timezone, &fold, now)?.ok_or_else(|| {
        Fault::new(
            "cron.noMatch",
            format!("No match within {} elapsed days", Calendar::HORIZON_DAYS),
        )
    })?;
    let expires = expiry(request, recurring, now)?;
    if expires != NO_EXPIRY && (expires <= now || expires <= next) {
        return Err(Fault::new(
            "cron.expiry",
            "Expiry must allow at least the next nominal occurrence",
        ));
    }
    Ok(Timing {
        recurring,
        durable: request.durable.unwrap_or(DEFAULT_DURABLE),
        fold,
        expires,
        next,
    })
}
