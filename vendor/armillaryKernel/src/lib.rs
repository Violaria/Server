//! Portable execution authority, admission and preview verification.
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub mod Attempts;
pub mod Authority;
mod JobResources;
pub mod Limits;
pub mod Patch;
pub mod ProjectFiles;
mod Resources;
pub mod Screen;
pub use Resources::Rates::{GatewayAdmission, RateCharge};
pub mod SkillFiles;
pub mod StableJson;
pub mod ToolDispatch;
pub mod Workspace;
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
    pub Kind: FailureKind,
    pub RetryAfterMs: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fault {
    pub Code: String,
    pub Message: String,
    pub Params: Box<Value>,
    /// Trusted, in-process adapter evidence. Wire errors cannot grant retry authority.
    #[serde(skip)]
    pub Inference: Option<Box<DriverFailure>>,
}
impl Fault {
    pub fn New(Code: &str, Message: impl Into<String>) -> Self {
        Self {
            Code: Code.into(),
            Message: Message.into(),
            Params: Box::new(json!({})),
            Inference: None,
        }
    }
    pub fn Param(mut self, Key: &str, Value: impl Into<Value>) -> Self {
        self.Params[Key] = Value.into();
        self
    }
    pub fn Cancelled() -> Self {
        Self::New("Run.Cancelled", "Run was cancelled")
    }
    /// The wire form of this fault for the request or record `requestId`
    /// names. The protocol's fault registry alone answers for the class and
    /// for whether repeating the request can succeed.
    pub fn ErrorInfo(&self, RequestId: impl Into<String>) -> ArmillaryProtocol::ErrorInfo {
        ArmillaryProtocol::ErrorInfo {
            Code: self.Code.clone(),
            Class: ArmillaryProtocol::ClassifyFault(&self.Code),
            Message: self.Message.clone(),
            Params: self.Params.as_ref().clone(),
            RequestId: RequestId.into(),
            Retryable: ArmillaryProtocol::IsFaultRetryable(&self.Code),
        }
    }
}
impl std::fmt::Display for Fault {
    fn fmt(&self, Formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(Formatter, "{}: {}", self.Code, self.Message)
    }
}
impl std::error::Error for Fault {}
pub fn HashBytes(Bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(Bytes))
}
pub fn ValidatePreview(Preview: &ToolPreview) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("ToolPreview", &json!(Preview))
        .map_err(|Error| Fault::New("Tool.InvalidPreview", Error))?;
    let Body = match Preview {
        ToolPreview::FileChange(Preview) => json!(Preview.FileChange),
        ToolPreview::Command(Preview) => json!(Preview.Command),
        ToolPreview::Job(Preview) => json!(Preview.Job),
        ToolPreview::Mcp(Preview) => json!(Preview.Mcp),
        ToolPreview::Research(Preview) => json!(Preview.Research),
        ToolPreview::JobInteraction(Preview) => json!(Preview.JobInteraction),
        ToolPreview::Mail(Preview) => json!(Preview.Mail),
        ToolPreview::Phone(Preview) => json!(Preview.Phone),
        ToolPreview::Patch(Preview) => json!(Preview.Patch),
    };
    if Preview.Digest() != HashBytes(&crate::StableJson::ToVec(&Body).expect("JSON value")) {
        return Err(Fault::New(
            "Tool.InvalidPreview",
            "Preview digest does not match its contents",
        ));
    }
    Ok(())
}
pub fn BuildFilePreview(Change: FileChangePreview) -> ToolPreview {
    ToolPreview::FileChange(FileToolPreview {
        Kind: "FileChange".into(),
        Digest: HashBytes(&crate::StableJson::ToVec(&json!(Change)).expect("JSON value")),
        FileChange: Change,
    })
}
pub fn BuildMailPreview(Mail: ArmillaryProtocol::MailSendPreview) -> ToolPreview {
    ToolPreview::Mail(ArmillaryProtocol::MailToolPreview {
        Kind: "Mail".into(),
        Digest: HashBytes(&crate::StableJson::ToVec(&json!(Mail)).expect("JSON value")),
        Mail,
    })
}
pub fn BuildCommandPreview(Command: CommandPreview) -> ToolPreview {
    ToolPreview::Command(CommandToolPreview {
        Kind: "Command".into(),
        Digest: HashBytes(&crate::StableJson::ToVec(&json!(Command)).expect("JSON value")),
        Command,
    })
}
