//! Private, frozen model input for retrieval and cleanup after Host restart.
use crate::{Control, SessionContext, Inference::ModelRequest, NativeTools::ModelToolMode};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteModelRequest {
    pub sessionId: String,
    pub runId: String,
    pub workspaceId: String,
    pub snapshot: SessionSnapshot,
    pub modelControls: Option<crate::ModelControls::ControlValues>,
    pub toolsDisabled: bool,
    pub gatewaySelection: Option<crate::Gateway::Selection::ModelSelection>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDefinition>,
    pub remainingTokens: u64,
}
impl RemoteModelRequest {
    pub fn capture(request: ModelRequest<'_>) -> Self {
        let context = request.context;
        Self {
            sessionId: context.sessionId.clone(),
            runId: context.runId.clone(),
            workspaceId: context.workspaceId.clone(),
            snapshot: context.snapshot.clone(),
            modelControls: context.modelControls.clone(),
            toolsDisabled: context.modelTools == ModelToolMode::Disabled,
            gatewaySelection: context.gatewaySelection.as_deref().cloned(),
            messages: request.messages.to_vec(),
            tools: request.tools.to_vec(),
            remainingTokens: request.remainingTokens,
        }
    }
    /// Restore original input, before routing replaces its model snapshot.
    /// The gateway must reapply the saved target and verify its effective digest.
    /// Recovery supplies its current control; JSON cannot revive an old worker.
    pub fn context(&self, control: Arc<Control>) -> SessionContext {
        SessionContext {
            worktreeId: None,
            sessionId: self.sessionId.clone(),
            runId: self.runId.clone(),
            workspaceId: self.workspaceId.clone(),
            snapshot: self.snapshot.clone(),
            modelControls: self.modelControls.clone(),
            modelTools: if self.toolsDisabled {
                ModelToolMode::Disabled
            } else {
                ModelToolMode::Authorized
            },
            gatewaySelection: self.gatewaySelection.clone().map(Arc::new),
            control,
        }
    }
    pub fn inputDigest(&self) -> String {
        let context = self.context(Arc::new(Control::default()));
        ModelRequest {
            context: &context,
            messages: &self.messages,
            tools: &self.tools,
            remainingTokens: self.remainingTokens,
        }
        .digest()
    }
}
