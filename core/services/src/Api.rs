use crate::*;

pub(crate) fn ValidateInput<T: serde::Serialize>(Schema: &str, Value: &T) -> Result<()> {
    let Value = serde_json::to_value(Value)
        .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?;
    ValidateDocument(Schema, &Value).map_err(|Error| Fault::New("Request.Invalid", Error))
}

impl ServerCore {
    pub fn Meta(&self) -> ProtocolMeta {
        ProtocolMeta {
            DisplayName: Some(self.Config.DisplayName.clone()),
            ServerInstanceId: self.HostId.clone(),
            SupportedProtocols: vec![CurrentProtocolVersion.into()],
            Features: Features
                .iter()
                .filter(|(_, When)| self.Announces(When))
                .map(|(Feature, _)| (*Feature).into())
                .collect(),
            Limits: AnnouncedLimits(),
        }
    }
    /// Whether this Host meets the condition the Protocol registers a feature under.
    fn Announces(&self, When: &str) -> bool {
        match When {
            "Always" => true,
            "SessionCron" => self.Config.SessionCron.is_some(),
            "Triggers" => self.Triggers.get().is_some(),
            "TerminalJobs" => self
                .Config
                .Jobs
                .as_ref()
                .is_some_and(|Jobs| Jobs.Terminal.is_some()),
            Other => panic!(
                "the Protocol registers a feature condition this Host cannot decide: {Other}"
            ),
        }
    }
    pub async fn Ready(&self) -> bool {
        self.Store.Ready().await
    }
}

/// The Protocol limits under the names its registry gives them. The request
/// and page bounds are the constants their enforcement sites read.
fn AnnouncedLimits() -> Value {
    json!({
        "RequestBytes": crate::Limits::RequestBytes,
        "MemoryRequestBytes": crate::Limits::MemoryRequestBytes,
        "EventPage": crate::Limits::EventPage,
        "OneMainRunPerSession": LimitOneMainRunPerSession,
        "WorkflowValueBytes": LimitWorkflowValueBytes,
        "WorkflowSchemaDepth": LimitWorkflowSchemaDepth,
        "WorkflowMappingDepth": LimitWorkflowMappingDepth,
        "WorkflowExpandedNodes": LimitWorkflowExpandedNodes,
        "WorkflowNesting": LimitWorkflowNesting,
        "WorkflowCollectionItems": LimitWorkflowCollectionItems,
        "WorkflowIterations": LimitWorkflowIterations,
        "WorkflowConcurrency": LimitWorkflowConcurrency,
        "WorkflowAttempts": LimitWorkflowAttempts,
        "WorkflowLeafSeconds": LimitWorkflowLeafSeconds,
        "WorkflowSeconds": LimitWorkflowSeconds,
        "WorkflowExpressionDepth": LimitWorkflowExpressionDepth,
        "WorkflowExpressionNodes": LimitWorkflowExpressionNodes,
        "WorkflowRetryDelayMilliseconds": LimitWorkflowRetryDelayMilliseconds,
    })
}

pub(crate) fn ValidateSession(Request: &SessionCreate) -> Result<()> {
    ValidateInput("SessionCreate", Request)
}
pub(crate) fn ValidateRecipeRun(Request: &RecipeRunRequest) -> Result<()> {
    ValidateInput("RecipeRunRequest", Request)
}
pub(crate) fn ValidateRun(Request: &RunRequest) -> Result<()> {
    ValidateInput("RunRequest", Request)
}

/// Gives a new instance published without an ID a UUID, the ID it keeps for life;
/// its name is `displayName`. A supplied ID is kept.
pub(crate) fn AssignInstanceId(Kind: &str, Expected: u64, Body: &mut Value) {
    let Missing = Body
        .get("Id")
        .is_none_or(|Id| Id.is_null() || Id.as_str() == Some(""));
    if Kind == "Instances" && Expected == 0 && Missing && Body.is_object() {
        Body["Id"] = Value::String(uuid::Uuid::new_v4().to_string());
    }
}
