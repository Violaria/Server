//! Commands on an execution node use the existing workspace and sandbox.
use super::*;
use ArmillaryProtocol::{CommandToolPreview, ExecutionDraft, JobOutcome};
use tokio_util::sync::CancellationToken;

pub struct NodeCommands(Arc<Tools>);

impl NodeCommands {
    pub fn New(Tools: Arc<Tools>) -> Result<Self> {
        if Tools.Execution.is_none() {
            return Err(Fault::New(
                "Execution.Config",
                "An execution node requires a configured sandbox",
            ));
        }
        Ok(Self(Tools))
    }

    fn Workspace(&self, Draft: &ExecutionDraft) -> Result<&Workspace> {
        self.0.Workspaces.get(&Draft.WorkspaceId).ok_or_else(|| {
            Fault::New(
                "Workspace.NotAuthorized",
                "Workspace is not configured on this node",
            )
        })
    }

    fn Call(Draft: &ExecutionDraft, Id: &str) -> ToolCall {
        let Command = &Draft.Command;
        let mut Arguments = json!({"Program":Command.Program,"Arguments":Command.Arguments});
        if let Some(Cwd) = &Command.Cwd {
            Arguments["Cwd"] = json!(Cwd);
        }
        if let Some(Timeout) = Command.TimeoutSeconds {
            Arguments["TimeoutSeconds"] = json!(Timeout);
        }
        ToolCall {
            Id: Id.into(),
            Name: "Exec".into(),
            Arguments,
        }
    }

    pub fn Prepare(&self, Draft: &ExecutionDraft) -> Result<CommandToolPreview> {
        let Execution = self.0.Execution.as_ref().expect("Node sandbox configured");
        let Prepared = Execution.Prepare(
            self.Workspace(Draft)?,
            &Draft.WorkspaceId,
            &Self::Call(Draft, "nodePreview"),
        )?;
        match Prepared {
            ToolPreview::Command(Preview) => Ok(Preview),
            _ => Err(Fault::New(
                "Execution.Preview",
                "Sandbox returned an unexpected preview",
            )),
        }
    }

    pub async fn Invoke(
        &self,
        Draft: &ExecutionDraft,
        Id: &str,
        Token: &CancellationToken,
        Preview: CommandToolPreview,
    ) -> Result<JobOutcome> {
        let Execution = self.0.Execution.as_ref().expect("Node sandbox configured");
        let Workspace = self.Workspace(Draft)?;
        let _Permit = Workspace.Access.write().await;
        let Result = Execution
            .InvokeInWorkspace(
                Workspace,
                &Draft.WorkspaceId,
                Token,
                &Self::Call(Draft, Id),
                &ToolPreview::Command(Preview),
                None,
            )
            .await?;
        // The controller retains the approved preview and the node its digest. Avoid duplicating
        // the node's retained stdout and stderr in a second receipt field.
        Ok(JobOutcome {
            Content: Result.Content,
            IsError: Result.IsError,
            Artifacts: vec![],
            Receipt: None,
        })
    }
}
