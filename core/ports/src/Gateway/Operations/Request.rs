//! Private, frozen model input for retrieval and cleanup after Host restart.
use crate::{Control, Inference::ModelRequest, NativeTools::ModelToolMode, SessionContext};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteModelRequest {
    pub SessionId: String,
    pub RunId: String,
    pub WorkspaceId: String,
    pub Snapshot: SessionSnapshot,
    pub ModelControls: Option<crate::ModelControls::ControlValues>,
    pub ToolsDisabled: bool,
    pub GatewaySelection: Option<crate::Gateway::Selection::ModelSelection>,
    pub Messages: Vec<Message>,
    pub Tools: Vec<ToolDefinition>,
    pub RemainingTokens: u64,
}
impl RemoteModelRequest {
    pub fn Capture(Request: ModelRequest<'_>) -> Self {
        let Context = Request.Context;
        Self {
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            WorkspaceId: Context.WorkspaceId.clone(),
            Snapshot: Context.Snapshot.clone(),
            ModelControls: Context.ModelControls.clone(),
            ToolsDisabled: Context.ModelTools == ModelToolMode::Disabled,
            GatewaySelection: Context.GatewaySelection.as_deref().cloned(),
            Messages: Request.Messages.to_vec(),
            Tools: Request.Tools.to_vec(),
            RemainingTokens: Request.RemainingTokens,
        }
    }
    /// Restore original input, before routing replaces its model snapshot.
    /// The gateway must reapply the saved target and verify its effective digest.
    /// Recovery supplies its current control; JSON cannot revive an old worker.
    pub fn Context(&self, Control: Arc<Control>) -> SessionContext {
        SessionContext {
            WorktreeId: None,
            SessionId: self.SessionId.clone(),
            RunId: self.RunId.clone(),
            WorkspaceId: self.WorkspaceId.clone(),
            Snapshot: self.Snapshot.clone(),
            ModelControls: self.ModelControls.clone(),
            ModelTools: if self.ToolsDisabled {
                ModelToolMode::Disabled
            } else {
                ModelToolMode::Authorized
            },
            GatewaySelection: self.GatewaySelection.clone().map(Arc::new),
            Control,
        }
    }
    pub fn InputDigest(&self) -> String {
        let Context = self.Context(Arc::new(Control::default()));
        ModelRequest {
            Context: &Context,
            Messages: &self.Messages,
            Tools: &self.Tools,
            RemainingTokens: self.RemainingTokens,
        }
        .Digest()
    }
}
