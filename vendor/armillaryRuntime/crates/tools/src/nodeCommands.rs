//! Commands on an execution node use the existing workspace and sandbox.
use super::*;
use armillaryProtocol::{CommandToolPreview, ExecutionDraft, JobOutcome};
use tokio_util::sync::CancellationToken;

pub struct NodeCommands(Arc<Tools>);

impl NodeCommands {
    pub fn new(tools: Arc<Tools>) -> Result<Self> {
        if tools.execution.is_none() {
            return Err(Fault::new(
                "execution.config",
                "An execution node requires a configured sandbox",
            ));
        }
        Ok(Self(tools))
    }

    fn workspace(&self, draft: &ExecutionDraft) -> Result<&Workspace> {
        self.0.workspaces.get(&draft.workspaceId).ok_or_else(|| {
            Fault::new(
                "workspace.notAuthorized",
                "Workspace is not configured on this node",
            )
        })
    }

    fn call(draft: &ExecutionDraft, id: &str) -> ToolCall {
        let command = &draft.command;
        let mut arguments = json!({"program":command.program,"arguments":command.arguments});
        if let Some(cwd) = &command.cwd {
            arguments["cwd"] = json!(cwd);
        }
        if let Some(timeout) = command.timeoutSeconds {
            arguments["timeoutSeconds"] = json!(timeout);
        }
        ToolCall {
            id: id.into(),
            name: "Exec".into(),
            arguments,
        }
    }

    pub fn prepare(&self, draft: &ExecutionDraft) -> Result<CommandToolPreview> {
        let execution = self.0.execution.as_ref().expect("Node sandbox configured");
        let prepared = execution.prepare(
            self.workspace(draft)?,
            &draft.workspaceId,
            &Self::call(draft, "nodePreview"),
        )?;
        match prepared {
            ToolPreview::Command(preview) => Ok(preview),
            _ => Err(Fault::new(
                "execution.preview",
                "Sandbox returned an unexpected preview",
            )),
        }
    }

    pub async fn invoke(
        &self,
        draft: &ExecutionDraft,
        id: &str,
        token: &CancellationToken,
        preview: CommandToolPreview,
    ) -> Result<JobOutcome> {
        let execution = self.0.execution.as_ref().expect("Node sandbox configured");
        let workspace = self.workspace(draft)?;
        let _permit = workspace.access.write().await;
        let result = execution
            .invokeInWorkspace(
                workspace,
                &draft.workspaceId,
                token,
                &Self::call(draft, id),
                &ToolPreview::Command(preview),
                None,
            )
            .await?;
        // The controller retains the approved preview and the node its digest. Avoid duplicating
        // the node's retained stdout and stderr in a second receipt field.
        Ok(JobOutcome {
            content: result.content,
            isError: result.isError,
            artifacts: vec![],
            receipt: None,
        })
    }
}
