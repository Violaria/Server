//! In-process ownership passed from Deferent, Epicycle and workflow journals.
//! These references cannot be supplied by a model's tool arguments or wire JSON.
use crate::{Message, SessionContext, ToolSpec};

#[derive(Clone, Copy)]
pub struct ModelRequest<'a> {
    pub Context: &'a SessionContext,
    pub Messages: &'a [Message],
    pub Tools: &'a [ToolSpec],
    pub RemainingTokens: u64,
}

impl ModelRequest<'_> {
    /// Keep the existing gateway input identity stable across storage and recovery.
    pub fn Digest(&self) -> String {
        crate::StableJson::Digest(
            &serde_json::json!({"Snapshot":self.Context.Snapshot,"SessionId":self.Context.SessionId,"RunId":self.Context.RunId,"WorkspaceId":self.Context.WorkspaceId,"Overrides":self.Context.ModelControls,"Messages":self.Messages,"Tools":self.Tools,"Remaining":self.RemainingTokens}),
        )
    }
}
