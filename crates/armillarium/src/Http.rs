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
mod Computers;
mod Configuration;
mod Crons;
mod Dashboard;
mod Discovery;
mod Events;
mod Executions;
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
mod Sessions;
mod Stage;
mod Triggers;
pub(crate) use Agents::*;
pub(crate) use Artifacts::*;
pub(crate) use Attention::*;
pub(crate) use Auth::*;
pub(crate) use Candidates::*;
pub(crate) use Compaction::*;
pub(crate) use Compat::compatRouter;
pub(crate) use Computers::*;
pub(crate) use Configuration::*;
pub(crate) use Crons::*;
pub(crate) use Dashboard::*;
pub(crate) use Discovery::*;
pub(crate) use Events::*;
pub(crate) use Executions::*;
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
pub(crate) use Sessions::*;
pub(crate) use Stage::*;
pub(crate) use Triggers::*;

type Api<T> = std::result::Result<Json<T>, ApiError>;
type Body = std::result::Result<Json<Value>, JsonRejection>;

/// The JSON document of a request body. A body the framework refused with the
/// status of the limit class exceeded the route's size limit.
fn document(body: Body) -> Result<Value> {
    let Json(value) = body.map_err(|rejection| {
        if rejection.status().as_u16() == FaultHttpStatus(&FaultClass::Limit) {
            Fault::new("request.tooLarge", "Request body exceeds the size limit")
        } else {
            Fault::new("request.invalidJson", "Request body must be valid JSON")
        }
    })?;
    Ok(value)
}
/// The request body as the wire type `schema` names.
fn parse<T: DeserializeOwned>(body: Body, schema: &str) -> Result<T> {
    let value = document(body)?;
    ValidateDocument(schema, &value).map_err(|error| Fault::new("request.invalid", error))?;
    serde_json::from_value(value).map_err(|error| Fault::new("request.invalid", error.to_string()))
}
fn idempotencyKey(headers: &HeaderMap) -> Result<&str> {
    headers
        .get(HeaderIdempotencyKey)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            Fault::new(
                "idempotency.required",
                format!("{HeaderIdempotencyKey} is required"),
            )
        })
}
/// The position before the first item of a paged collection.
const START_CURSOR: u64 = 0;
/// A decimal cursor in canonical form.
fn decimalCursor(text: &str) -> Result<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(Fault::new(
            "request.cursor",
            "Cursor must be a decimal string",
        ));
    }
    text.parse()
        .map_err(|_| Fault::new("request.cursor", "Cursor is outside the supported range"))
}
/// The position a page request resumes after: the `after` parameter is
/// optional in the Protocol and a request without it reads from the start.
fn pageCursor(after: Option<&str>) -> Result<u64> {
    after.map_or(Ok(START_CURSOR), decimalCursor)
}
/// Query of a list read newest first (`before`) or oldest first (`after`).
#[derive(Deserialize)]
pub(crate) struct PageCursor {
    before: Option<String>,
    after: Option<String>,
}
