//! In-process ownership passed from Deferent, Epicycle and workflow journals.
//! These references cannot be supplied by a model's tool arguments or wire JSON.
use crate::{Message, SessionContext, ToolSpec};

#[derive(Clone, Copy)]
pub struct ModelRequest<'a> {
    pub context: &'a SessionContext,
    pub messages: &'a [Message],
    pub tools: &'a [ToolSpec],
    pub remainingTokens: u64,
}

impl ModelRequest<'_> {
    /// Keep the existing gateway input identity stable across storage and recovery.
    pub fn digest(&self) -> String {
        crate::StableJson::digest(
            &serde_json::json!({"snapshot":self.context.snapshot,"sessionId":self.context.sessionId,"runId":self.context.runId,"workspaceId":self.context.workspaceId,"overrides":self.context.modelControls,"messages":self.messages,"tools":self.tools,"remaining":self.remainingTokens}),
        )
    }
}
