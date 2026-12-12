use super::*;
use ArmillaryServerPorts::{EventSink, SessionContext, ToolHost};

const ObservationCapability: &str = "Workspace.Language.Observe";

struct Observation;
#[async_trait::async_trait]
impl EventSink for Observation {
    async fn Emit(&self, _Kind: &str, _Payload: Value) -> Result<()> {
        // This bounded read returns its result directly without recording Run events.
        Ok(())
    }
}

impl ToolService {
    pub async fn ObserveWorkspaceLanguage(
        &self,
        Caller: &Caller,
        Session: &str,
        Query: WorkspaceLanguageQuery,
    ) -> Result<WorkspaceLanguageObservation> {
        self.Identity.Reach(Caller, Session).await?;
        let View = self.Store.Session(Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        let Unavailable = || {
            Fault::New(
                "Tool.Unknown",
                "This Session has no workspace language observer",
            )
        };
        if !self
            .Tools
            .Workers
            .IsReadOnlyWorkspaceObserver(ObservationCapability)
        {
            return Err(Unavailable());
        }
        let Pinned = Snapshot
            .ToolDefinitions
            .iter()
            .find(|Tool| Tool.Name == ObservationCapability)
            .cloned()
            .ok_or_else(Unavailable)?;
        let Context = SessionContext {
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Session.into(),
            RunId: String::new(),
            WorkspaceId: View.WorkspaceId,
            WorktreeId: View.Worktree.map(|Worktree| Worktree.Id),
            Snapshot,
            Control: Arc::new(Control::default()),
        };
        let Call = ToolCall {
            Id: Id(),
            Name: ObservationCapability.into(),
            Arguments: json!(&Query),
        };
        if self.Tools.ValidateFor(&Context, &Call)? != Pinned {
            return Err(Fault::New(
                "Tool.DefinitionChanged",
                "Language observer differs from the Session snapshot",
            ));
        }
        let Result = self.Tools.Invoke(&Context, &Call, &Observation).await?;
        if Result.IsError {
            return Err(Fault::New(
                "Request.Invalid",
                "Workspace language observation failed",
            ));
        }
        ValidateDocument("WorkspaceLanguageObservation", &Result.Content)
            .map_err(|_| Fault::New("Request.Invalid", "Invalid language observation result"))?;
        let ObservationValue: WorkspaceLanguageObservation = serde_json::from_value(Result.Content)
            .map_err(|_| Fault::New("Request.Invalid", "Invalid language observation result"))?;
        if ObservationValue.Path != Query.Path || ObservationValue.Kind != Query.Kind {
            return Err(Fault::New(
                "Request.Invalid",
                "Language observation belongs to another request",
            ));
        }
        Ok(ObservationValue)
    }
}
