//! Durable remote inference receipts. A pending operation is neither a model
//! message nor a settled gateway response, and never authorizes a second POST.
use crate::{Fault, Result};
use ArmillaryProtocol::ModelOperationResult;
use serde::{Deserialize, Serialize};

/// Native retrieval does not imply a new generation or an accepted assistant turn.
#[derive(Debug)]
pub enum RemoteOperationResult {
    Pending {
        Operation: ModelOperationResult,
        Response: String,
    },
    Completed(Box<RemoteCompletion>),
    Terminated {
        Origin: ArmillaryProtocol::NativeResponseOrigin,
        RemoteId: String,
        State: String,
        Response: String,
        Usage: ArmillaryProtocol::GatewayUsage,
    },
}

/// Successful retrieval retains native evidence for a concurrent cancellation.
#[derive(Debug)]
pub struct RemoteCompletion {
    pub Output: crate::ModelOutput,
    pub Receipt: RemoteTermination,
}

pub struct RemoteOperationRequest<'a> {
    pub Context: &'a crate::SessionContext,
    pub Operation: &'a ModelOperationResult,
    pub Tools: &'a [crate::ToolSpec],
    pub RemainingTokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteOperation {
    pub AttemptId: String,
    pub Operation: ModelOperationResult,
    /// Sticky cleanup intent. Host shutdown alone must not set this field.
    pub CancelReason: Option<String>,
    pub UpdatedAtUnixMs: u64,
}

/// Why cleanup of a remote operation was requested, as `cancelReason` holds it.
pub const OwnerCancelledReason: &str = "OwnerCancelled";
pub const DeadlineElapsed: &str = "DeadlineElapsed";

/// The terminal code that counts against the health of the serving instance.
pub const RemoteFailed: &str = "Model.RemoteFailed";

/// Terminal states of a remote operation that leave no executable result, each with its error code.
pub const RemoteTerminalCodes: [(&str, &str); 4] = [
    ("Cancelled", "Model.RemoteCancelled"),
    ("Failed", RemoteFailed),
    ("Incomplete", "Model.RemoteIncomplete"),
    ("Completed", "Model.RemoteCompleted"),
];

/// The error code of a remote operation that ended in `state` without an executable result.
pub fn RemoteTerminalCode(State: &str) -> Result<&'static str> {
    RemoteTerminal(State).ok_or_else(|| Invalid("Remote operation state is not terminal"))
}

/// The error code of `state` when it is a terminal state without an executable result.
pub fn RemoteTerminal(State: &str) -> Option<&'static str> {
    RemoteTerminalCodes
        .iter()
        .find(|(Terminal, _)| *Terminal == State)
        .map(|(_, Code)| *Code)
}

pub fn ValidateProgress(Operation: &ModelOperationResult) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("ModelOperationResult", &serde_json::json!(Operation))
        .map_err(|_| Invalid("Invalid native operation receipt"))?;
    if !matches!(Operation.State.as_str(), "Queued" | "Running") {
        return Err(Invalid(
            "An adapter cannot supply a local cancellation state",
        ));
    }
    Ok(())
}

pub fn ValidateSuccessor(Prior: &RemoteOperation, Next: &ModelOperationResult) -> Result<()> {
    ValidateProgress(Next)?;
    if Prior.Operation.Origin != Next.Origin || Prior.Operation.RemoteId != Next.RemoteId {
        return Err(Invalid(
            "A remote operation cannot change its origin or identity",
        ));
    }
    if Prior.Operation.State == "Running" && Next.State == "Queued" {
        return Err(Invalid(
            "A running operation cannot return to its initial queue",
        ));
    }
    Ok(())
}

pub fn Invalid(Message: &str) -> Fault {
    Fault::New("Gateway.OperationConflict", Message)
}

/// Terminal provider evidence, deliberately not an executable model message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteTermination {
    pub Origin: ArmillaryProtocol::NativeResponseOrigin,
    pub RemoteId: String,
    pub State: String,
    pub Response: String,
    pub Usage: ArmillaryProtocol::GatewayUsage,
}

/// Current owner authorization retains the original operation deadline.
#[derive(Clone, Debug)]
pub struct RemoteOperationAccess {
    pub Operation: RemoteOperation,
    pub DeadlineUnixMs: u64,
}

mod Request;
pub use Request::RemoteModelRequest;

/// Native frame plus its expected predecessor; persisted atomically with identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteStreamFrame {
    pub Operation: ModelOperationResult,
    pub PreviousCursor: Option<String>,
    pub Event: ArmillaryProtocol::NativeStreamEvent,
}

/// The first non-streaming create reply, including an immediate terminal result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteInitialResponse {
    pub Operation: ModelOperationResult,
    pub Response: String,
}
