//! Internal dispatch reservations. Models never choose execution or budget identity.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "Kind",
    deny_unknown_fields
)]
pub enum Operation {
    Search { Binding: String },
    Fetch,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub CallId: String,
    pub InputDigest: String,
    pub Operation: Operation,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reservation {
    pub Id: String,
    pub SessionId: String,
    pub AccountId: String,
    pub Request: Request,
    /// Each limit is clamped to the unspent common root allowance.
    pub MaxWireBytes: u64,
    pub MaxDecodedBytes: u64,
}

#[derive(Clone, Debug)]
pub enum Admission {
    Reserved(Reservation),
    /// A durable result is reused without provider dispatch or a second charge.
    Saved(Value),
}
