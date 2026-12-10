//! Durable remote inference receipts. A pending operation is neither a model
//! message nor a settled gateway response, and never authorizes a second POST.
use crate::{Fault, Result};
use ArmillaryProtocol::ModelOperationResult;
use serde::{Deserialize, Serialize};

/// Native retrieval does not imply a new generation or an accepted assistant turn.
#[derive(Debug)]
pub enum RemoteOperationResult {
    Pending {
        operation: ModelOperationResult,
        response: String,
    },
    Completed(Box<RemoteCompletion>),
    Terminated {
        origin: ArmillaryProtocol::NativeResponseOrigin,
        remoteId: String,
        state: String,
        response: String,
        usage: ArmillaryProtocol::GatewayUsage,
    },
}

/// Successful retrieval retains native evidence for a concurrent cancellation.
#[derive(Debug)]
pub struct RemoteCompletion {
    pub output: crate::ModelOutput,
    pub receipt: RemoteTermination,
}

pub struct RemoteOperationRequest<'a> {
    pub context: &'a crate::SessionContext,
    pub operation: &'a ModelOperationResult,
    pub tools: &'a [crate::ToolSpec],
    pub remainingTokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteOperation {
    pub attemptId: String,
    pub operation: ModelOperationResult,
    /// Sticky cleanup intent. Host shutdown alone must not set this field.
    pub cancelReason: Option<String>,
    pub updatedAtUnixMs: u64,
}

/// Why cleanup of a remote operation was requested, as `cancelReason` holds it.
pub const OWNER_CANCELLED: &str = "ownerCancelled";
pub const DEADLINE_ELAPSED: &str = "deadlineElapsed";

/// The terminal code that counts against the health of the serving instance.
pub const REMOTE_FAILED: &str = "model.remoteFailed";

/// Terminal states of a remote operation that leave no executable result, each with its error code.
pub const REMOTE_TERMINAL_CODES: [(&str, &str); 4] = [
    ("cancelled", "model.remoteCancelled"),
    ("failed", REMOTE_FAILED),
    ("incomplete", "model.remoteIncomplete"),
    ("completed", "model.remoteCompleted"),
];

/// The error code of a remote operation that ended in `state` without an executable result.
pub fn remoteTerminalCode(state: &str) -> Result<&'static str> {
    remoteTerminal(state).ok_or_else(|| invalid("Remote operation state is not terminal"))
}

/// The error code of `state` when it is a terminal state without an executable result.
pub fn remoteTerminal(state: &str) -> Option<&'static str> {
    REMOTE_TERMINAL_CODES
        .iter()
        .find(|(terminal, _)| *terminal == state)
        .map(|(_, code)| *code)
}

pub fn validateProgress(operation: &ModelOperationResult) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("ModelOperationResult", &serde_json::json!(operation))
        .map_err(|_| invalid("Invalid native operation receipt"))?;
    if !matches!(operation.state.as_str(), "queued" | "running") {
        return Err(invalid(
            "An adapter cannot supply a local cancellation state",
        ));
    }
    Ok(())
}

pub fn validateSuccessor(prior: &RemoteOperation, next: &ModelOperationResult) -> Result<()> {
    validateProgress(next)?;
    if prior.operation.origin != next.origin || prior.operation.remoteId != next.remoteId {
        return Err(invalid(
            "A remote operation cannot change its origin or identity",
        ));
    }
    if prior.operation.state == "running" && next.state == "queued" {
        return Err(invalid(
            "A running operation cannot return to its initial queue",
        ));
    }
    Ok(())
}

pub fn invalid(message: &str) -> Fault {
    Fault::new("gateway.operationConflict", message)
}

/// Terminal provider evidence, deliberately not an executable model message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteTermination {
    pub origin: ArmillaryProtocol::NativeResponseOrigin,
    pub remoteId: String,
    pub state: String,
    pub response: String,
    pub usage: ArmillaryProtocol::GatewayUsage,
}

/// Current owner authorization retains the original operation deadline.
#[derive(Clone, Debug)]
pub struct RemoteOperationAccess {
    pub operation: RemoteOperation,
    pub deadlineUnixMs: u64,
}

mod Request;
pub use Request::RemoteModelRequest;

/// Native frame plus its expected predecessor; persisted atomically with identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteStreamFrame {
    pub operation: ModelOperationResult,
    pub previousCursor: Option<String>,
    pub event: ArmillaryProtocol::NativeStreamEvent,
}

/// The first non-streaming create reply, including an immediate terminal result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteInitialResponse {
    pub operation: ModelOperationResult,
    pub response: String,
}
