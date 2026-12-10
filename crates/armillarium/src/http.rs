//! HTTP transport over the shared Host. `routes` binds each Protocol operation
//! to its handler; the other modules hold the handlers of one area each.
use super::*;
mod agents;
mod artifacts;
mod attention;
mod auth;
mod candidates;
mod compaction;
mod compat;
mod computers;
mod configuration;
mod crons;
mod dashboard;
mod discovery;
mod events;
mod executions;
mod fault;
mod gateway;
mod guard;
mod hooks;
mod inputs;
mod jobs;
mod mcp;
mod memory;
mod models;
mod permissionRules;
mod principals;
mod recipes;
mod research;
mod routes;
mod runs;
mod sessions;
mod stage;
mod triggers;
pub(crate) use agents::*;
pub(crate) use artifacts::*;
pub(crate) use attention::*;
pub(crate) use auth::*;
pub(crate) use candidates::*;
pub(crate) use compaction::*;
pub(crate) use compat::compatRouter;
pub(crate) use computers::*;
pub(crate) use configuration::*;
pub(crate) use crons::*;
pub(crate) use dashboard::*;
pub(crate) use discovery::*;
pub(crate) use events::*;
pub(crate) use executions::*;
pub(crate) use fault::*;
pub(crate) use gateway::*;
pub(crate) use guard::*;
pub(crate) use hooks::*;
pub(crate) use inputs::*;
pub(crate) use jobs::*;
pub(crate) use mcp::*;
pub(crate) use memory::*;
pub(crate) use models::*;
pub(crate) use permissionRules::*;
pub(crate) use principals::*;
pub(crate) use recipes::*;
pub(crate) use research::*;
pub(crate) use routes::*;
pub(crate) use runs::*;
pub(crate) use sessions::*;
pub(crate) use stage::*;
pub(crate) use triggers::*;

type Api<T> = std::result::Result<Json<T>, ApiError>;
type Body = std::result::Result<Json<Value>, JsonRejection>;

/// The JSON document of a request body. A body the framework refused with the
/// status of the limit class exceeded the route's size limit.
fn document(body: Body) -> Result<Value> {
    let Json(value) = body.map_err(|rejection| {
        if rejection.status().as_u16() == faultStatus(&FaultClass::Limit) {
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
    validate(schema, &value).map_err(|error| Fault::new("request.invalid", error))?;
    serde_json::from_value(value).map_err(|error| Fault::new("request.invalid", error.to_string()))
}
fn idempotencyKey(headers: &HeaderMap) -> Result<&str> {
    headers
        .get(HEADER_IDEMPOTENCY_KEY)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            Fault::new(
                "idempotency.required",
                format!("{HEADER_IDEMPOTENCY_KEY} is required"),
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
