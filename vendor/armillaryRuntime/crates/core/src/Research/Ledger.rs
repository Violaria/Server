//! Internal dispatch reservations. Models never choose execution or budget identity.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Operation {
    Search { binding: String },
    Fetch,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub callId: String,
    pub inputDigest: String,
    pub operation: Operation,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reservation {
    pub id: String,
    pub sessionId: String,
    pub accountId: String,
    pub request: Request,
    /// Each limit is clamped to the unspent common root allowance.
    pub maxWireBytes: u64,
    pub maxDecodedBytes: u64,
}

#[derive(Clone, Debug)]
pub enum Admission {
    Reserved(Reservation),
    /// A durable result is reused without provider dispatch or a second charge.
    Saved(Value),
}
