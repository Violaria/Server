//! HTTP transport over the shared Host. `routes` binds each Protocol operation
//! to its handler; the other modules hold the handlers of one area each.
use super::*;
mod Agents;
mod Artifacts;
mod Attention;
mod Auth;
mod Candidates;
mod Compaction;
mod Compat;
mod Configuration;
mod Crons;
mod Dashboard;
mod Devices;
mod Discovery;
mod Events;
mod FaultResponses;
mod Gateway;
mod Guard;
mod Hooks;
mod Inputs;
mod Jobs;
mod Mcp;
mod Memory;
mod Models;
mod PermissionRules;
mod Principals;
mod Recipes;
mod Research;
mod Routes;
mod Runs;
#[cfg(test)]
mod SandboxUse;
mod Sandboxes;
pub(crate) use Sandboxes::*;
mod ScreenTimes;
mod Sessions;
mod Stage;
mod Transfers;
mod Triggers;
mod Voice;
pub(crate) use Agents::*;
pub(crate) use Artifacts::*;
pub(crate) use Attention::*;
pub(crate) use Auth::*;
pub(crate) use Candidates::*;
pub(crate) use Compaction::*;
pub(crate) use Compat::CompatRouter;
pub(crate) use Configuration::*;
pub(crate) use Crons::*;
pub(crate) use Dashboard::*;
pub(crate) use Devices::*;
pub(crate) use Discovery::*;
pub(crate) use Events::*;
pub(crate) use FaultResponses::*;
pub(crate) use Gateway::*;
pub(crate) use Guard::*;
pub(crate) use Hooks::*;
pub(crate) use Inputs::*;
pub(crate) use Jobs::*;
pub(crate) use Mcp::*;
pub(crate) use Memory::*;
pub(crate) use Models::*;
pub(crate) use PermissionRules::*;
pub(crate) use Principals::*;
pub(crate) use Recipes::*;
pub(crate) use Research::*;
pub(crate) use Routes::*;
pub(crate) use Runs::*;
pub(crate) use ScreenTimes::*;
pub(crate) use Sessions::*;
pub(crate) use Stage::*;
pub(crate) use Transfers::*;
pub(crate) use Triggers::*;
pub(crate) use Voice::*;

type Api<T> = std::result::Result<Json<T>, ApiError>;
type Body = std::result::Result<Json<Value>, JsonRejection>;

/// The JSON document of a request body. A body the framework refused with the
/// status of the limit class exceeded the route's size limit.
fn Document(Body: Body) -> Result<Value> {
    let Json(Value) = Body.map_err(|Rejection| {
        if Rejection.status().as_u16() == FaultHttpStatus(&FaultClass::Limit) {
            Fault::New("Request.TooLarge", "Request body exceeds the size limit")
        } else {
            Fault::New("Request.InvalidJson", "Request body must be valid JSON")
        }
    })?;
    Ok(Value)
}
/// The request body as the wire type `schema` names.
fn Parse<T: DeserializeOwned>(Body: Body, Schema: &str) -> Result<T> {
    let Value = Document(Body)?;
    ValidateDocument(Schema, &Value).map_err(|Error| Fault::New("Request.Invalid", Error))?;
    serde_json::from_value(Value).map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))
}
fn IdempotencyKey(Headers: &HeaderMap) -> Result<&str> {
    Headers
        .get(HeaderIdempotencyKey)
        .and_then(|Value| Value.to_str().ok())
        .ok_or_else(|| {
            Fault::New(
                "Idempotency.Required",
                format!("{HeaderIdempotencyKey} is required"),
            )
        })
}
/// The position before the first item of a paged collection.
const StartCursor: u64 = 0;
/// A decimal cursor in canonical form.
fn DecimalCursor(Text: &str) -> Result<u64> {
    if Text.is_empty()
        || (Text.len() > 1 && Text.starts_with('0'))
        || !Text.bytes().all(|Byte| Byte.is_ascii_digit())
    {
        return Err(Fault::New(
            "Request.Cursor",
            "Cursor must be a decimal string",
        ));
    }
    Text.parse()
        .map_err(|_| Fault::New("Request.Cursor", "Cursor is outside the supported range"))
}
/// The position a page request resumes after: the `after` parameter is
/// optional in the Protocol and a request without it reads from the start.
fn PageCursor(After: Option<&str>) -> Result<u64> {
    After.map_or(Ok(StartCursor), DecimalCursor)
}
/// Query of a list read newest first (`before`) or oldest first (`after`).
#[derive(Deserialize)]
pub(crate) struct PageCursor {
    Before: Option<String>,
    After: Option<String>,
}
