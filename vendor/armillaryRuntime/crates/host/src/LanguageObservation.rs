use crate::*;
use ArmillaryCore::{EventSink, SessionContext, ToolHost};

const OBSERVATION: &str = "workspace.language.observe";

struct Observation;
#[async_trait::async_trait]
impl EventSink for Observation {
    async fn emit(&self, _kind: &str, _payload: Value) -> Result<()> {
        // This bounded read returns its result directly without recording Run events.
        Ok(())
    }
}

impl Host {
    pub async fn observeWorkspaceLanguage(
        &self,
        caller: &Caller,
        session: &str,
        query: WorkspaceLanguageQuery,
    ) -> Result<WorkspaceLanguageObservation> {
        self.reach(caller, session).await?;
        let view = self.store.session(session).await?;
        let snapshot = self.store.sessionSnapshot(session).await?;
        let unavailable = || {
            Fault::new(
                "tool.unknown",
                "This Session has no workspace language observer",
            )
        };
        if !self.tools.workers.isReadOnlyWorkspaceObserver(OBSERVATION) {
            return Err(unavailable());
        }
        let pinned = snapshot
            .toolDefinitions
            .iter()
            .find(|tool| tool.name == OBSERVATION)
            .cloned()
            .ok_or_else(unavailable)?;
        let context = SessionContext {
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: session.into(),
            runId: String::new(),
            workspaceId: view.workspaceId,
            worktreeId: view.worktree.map(|worktree| worktree.id),
            snapshot,
            control: Arc::new(Control::default()),
        };
        let call = ToolCall {
            id: id(),
            name: OBSERVATION.into(),
            arguments: json!(&query),
        };
        if self.tools.validateFor(&context, &call)? != pinned {
            return Err(Fault::new(
                "tool.definitionChanged",
                "Language observer differs from the Session snapshot",
            ));
        }
        let result = self.tools.invoke(&context, &call, &Observation).await?;
        if result.isError {
            return Err(Fault::new(
                "request.invalid",
                "Workspace language observation failed",
            ));
        }
        ValidateDocument("WorkspaceLanguageObservation", &result.content)
            .map_err(|_| Fault::new("request.invalid", "Invalid language observation result"))?;
        let observation: WorkspaceLanguageObservation = serde_json::from_value(result.content)
            .map_err(|_| Fault::new("request.invalid", "Invalid language observation result"))?;
        if observation.path != query.path || observation.kind != query.kind {
            return Err(Fault::new(
                "request.invalid",
                "Language observation belongs to another request",
            ));
        }
        Ok(observation)
    }
}
