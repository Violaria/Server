use super::*;
/// Agent commands bound the key they are recorded under.
fn Key(Headers: &HeaderMap) -> Result<&str> {
    IdempotencyKey(Headers)
        .ok()
        .filter(|Key| !Key.is_empty() && Key.len() <= 128)
        .ok_or_else(|| {
            Fault::New(
                "Idempotency.Required",
                format!("{HeaderIdempotencyKey} must contain 1..128 bytes"),
            )
        })
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentCursor {
    After: Option<String>,
}
impl AgentCursor {
    fn Value(&self) -> Result<u64> {
        // `after` is optional in the Protocol; a request without it reads from the start.
        let Some(Text) = self.After.as_deref() else {
            return Ok(StartCursor);
        };
        if Text.is_empty() || !Text.bytes().all(|Byte| Byte.is_ascii_digit()) {
            return Err(Fault::New(
                "Agent.Cursor",
                "Cursor must be a decimal string",
            ));
        }
        Text.parse()
            .map_err(|_| Fault::New("Agent.Cursor", "Cursor is out of range"))
    }
}
pub(crate) async fn ListAgents(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<AgentList> {
    Ok(Json(Service.Agents(&Caller, &Session).await?))
}
pub(crate) async fn GetAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
) -> Api<AgentView> {
    Ok(Json(Service.Agent(&Caller, &Session, &Agent).await?))
}
pub(crate) async fn AcceptedAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Key)): RoutePath<(String, String)>,
) -> Api<AgentAcceptance> {
    Ok(Json(
        Service
            .AcceptedAgent(&Caller, &Session, &Key)
            .await?
            .ok_or_else(|| Fault::New("Agent.NotFound", "Agent acceptance is not recorded"))?,
    ))
}
pub(crate) async fn StartAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<AgentAcceptance> {
    Ok(Json(
        Service
            .Host
            .StartAgent(
                &Caller,
                &Session,
                Key(&Headers)?,
                &Parse(Body, "AgentStartRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn ContinueAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<AgentAcceptance> {
    Ok(Json(
        Service
            .Host
            .ContinueAgent(
                &Caller,
                &Session,
                &Agent,
                Key(&Headers)?,
                &Parse(Body, "AgentContinueRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn AgentExecutions(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
    Query(Cursor): Query<AgentCursor>,
) -> Api<AgentExecutionPage> {
    Ok(Json(
        Service
            .AgentExecutions(&Caller, &Session, &Agent, Cursor.Value()?)
            .await?,
    ))
}
pub(crate) async fn AgentInbox(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
    Query(Cursor): Query<AgentCursor>,
) -> Api<AgentInboxPage> {
    Ok(Json(
        Service
            .AgentInbox(&Caller, &Session, &Agent, Cursor.Value()?)
            .await?,
    ))
}
pub(crate) async fn AcceptedAgentMessage(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Key)): RoutePath<(String, String, String)>,
) -> Api<AgentInboxMessage> {
    Ok(Json(
        Service
            .AcceptedAgentMessage(&Caller, &Session, &Agent, &Key)
            .await?
            .ok_or_else(|| Fault::New("Agent.NotFound", "Message acceptance is not recorded"))?,
    ))
}
pub(crate) async fn SendAgentMessage(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<AgentInboxMessage> {
    Ok(Json(
        Service
            .SendAgentMessage(
                &Caller,
                &Session,
                &Agent,
                Key(&Headers)?,
                &Parse(Body, "AgentMessageRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn StopAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent)): RoutePath<(String, String)>,
    Headers: HeaderMap,
) -> Api<AgentView> {
    Ok(Json(
        Service
            .StopAgent(&Caller, &Session, &Agent, Key(&Headers)?)
            .await?,
    ))
}
pub(crate) async fn GetAgentExecution(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution)): RoutePath<(String, String, String)>,
) -> Api<AgentExecution> {
    Ok(Json(
        Service
            .AgentExecution(&Caller, &Session, &Agent, &Execution)
            .await?,
    ))
}
pub(crate) async fn RecoverAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution)): RoutePath<(String, String, String)>,
    Headers: HeaderMap,
) -> Api<AgentExecution> {
    Ok(Json(
        Service
            .Host
            .RecoverAgent(&Caller, &Session, &Agent, &Execution, Key(&Headers)?)
            .await?,
    ))
}
pub(crate) async fn AgentActivities(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution)): RoutePath<(String, String, String)>,
    Query(Cursor): Query<AgentCursor>,
) -> Api<AgentActivityPage> {
    Ok(Json(
        Service
            .AgentActivities(&Caller, &Session, &Agent, &Execution, Cursor.Value()?)
            .await?,
    ))
}
pub(crate) async fn AgentTranscript(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution)): RoutePath<(String, String, String)>,
    Query(Cursor): Query<AgentCursor>,
) -> Api<AgentTranscriptPage> {
    Ok(Json(
        Service
            .AgentTranscript(&Caller, &Session, &Agent, &Execution, Cursor.Value()?)
            .await?,
    ))
}
pub(crate) async fn ReconcileAgent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution)): RoutePath<(String, String, String)>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<AgentExecution> {
    Ok(Json(
        Service
            .Approvals
            .ReconcileAgent(
                &Caller,
                &Session,
                &Agent,
                &Execution,
                Key(&Headers)?,
                &Parse(Body, "AgentReconcileRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn GetAgentApproval(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution, Approval)): RoutePath<(String, String, String, String)>,
) -> Api<AgentApprovalView> {
    Ok(Json(
        Service
            .Approvals
            .AgentApproval(&Caller, &Session, &Agent, &Execution, &Approval)
            .await?,
    ))
}
pub(crate) async fn DecideAgentApproval(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Agent, Execution, Approval)): RoutePath<(String, String, String, String)>,
    Body: Body,
) -> Api<AgentApprovalView> {
    Ok(Json(
        Service
            .Approvals
            .DecideAgentApproval(
                &Caller,
                &Session,
                &Agent,
                &Execution,
                &Approval,
                &Parse(Body, "ApprovalDecision")?,
            )
            .await?,
    ))
}
