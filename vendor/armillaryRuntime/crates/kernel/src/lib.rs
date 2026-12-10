//! Portable execution authority, accounting, admission and preview verification.
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub mod Authority;
pub mod JobAdmissionPolicy;
pub mod JobRegistration;
mod JobResources;
pub mod Limits;
mod Resources;
pub mod SamplingBudget;
pub mod StableJson;
pub mod ToolDispatch;
pub use JobResources::{JobResource, JobResourceHold};
pub use Resources::{ResourceGroupObservation, ResourcePermit, ResourceScheduler};
pub type Result<T> = std::result::Result<T, Fault>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FailureKind {
    /// The adapter proves the HTTP request was never transmitted.
    BeforeRequest,
    /// The native API explicitly proves rejection before inference execution.
    RejectedBeforeExecution,
    Unknown,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DriverFailure {
    pub kind: FailureKind,
    pub retryAfterMs: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fault {
    pub code: String,
    pub message: String,
    pub params: Box<Value>,
    /// Trusted, in-process adapter evidence. Wire errors cannot grant retry authority.
    #[serde(skip)]
    pub inference: Option<Box<DriverFailure>>,
}
impl Fault {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            params: Box::new(json!({})),
            inference: None,
        }
    }
    pub fn param(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.params[key] = value.into();
        self
    }
    pub fn cancelled() -> Self {
        Self::new("run.cancelled", "Run was cancelled")
    }
    /// The wire form of this fault for the request or record `requestId`
    /// names. The protocol's fault registry alone answers for the class and
    /// for whether repeating the request can succeed.
    pub fn errorInfo(&self, requestId: impl Into<String>) -> ArmillaryProtocol::ErrorInfo {
        ArmillaryProtocol::ErrorInfo {
            code: self.code.clone(),
            class: ArmillaryProtocol::ClassifyFault(&self.code),
            message: self.message.clone(),
            params: self.params.as_ref().clone(),
            requestId: requestId.into(),
            retryable: ArmillaryProtocol::IsFaultRetryable(&self.code),
        }
    }
}
impl std::fmt::Display for Fault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Fault {}
pub fn HashBytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub fn ValidatePreview(preview: &ToolPreview) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("ToolPreview", &json!(preview))
        .map_err(|error| Fault::new("tool.invalidPreview", error))?;
    let body = match preview {
        ToolPreview::FileChange(preview) => json!(preview.fileChange),
        ToolPreview::Command(preview) => json!(preview.command),
        ToolPreview::Job(preview) => json!(preview.job),
        ToolPreview::Mcp(preview) => json!(preview.mcp),
        ToolPreview::Research(preview) => json!(preview.research),
        ToolPreview::JobInteraction(preview) => json!(preview.jobInteraction),
    };
    if preview.Digest() != HashBytes(&crate::StableJson::toVec(&body).expect("JSON value")) {
        return Err(Fault::new(
            "tool.invalidPreview",
            "Preview digest does not match its contents",
        ));
    }
    Ok(())
}
pub fn BuildFilePreview(change: FileChangePreview) -> ToolPreview {
    ToolPreview::FileChange(FileToolPreview {
        kind: "fileChange".into(),
        digest: HashBytes(&crate::StableJson::toVec(&json!(change)).expect("JSON value")),
        fileChange: change,
    })
}
pub fn BuildCommandPreview(command: CommandPreview) -> ToolPreview {
    ToolPreview::Command(CommandToolPreview {
        kind: "command".into(),
        digest: HashBytes(&crate::StableJson::toVec(&json!(command)).expect("JSON value")),
        command,
    })
}
