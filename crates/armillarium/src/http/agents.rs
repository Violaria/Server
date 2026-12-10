use super::*;
/// Agent commands bound the key they are recorded under.
fn key(headers: &HeaderMap) -> Result<&str> {
    idempotencyKey(headers)
        .ok()
        .filter(|key| !key.is_empty() && key.len() <= 128)
        .ok_or_else(|| {
            Fault::new(
                "idempotency.required",
                format!("{HEADER_IDEMPOTENCY_KEY} must contain 1..128 bytes"),
            )
        })
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentCursor {
    after: Option<String>,
}
impl AgentCursor {
    fn value(&self) -> Result<u64> {
        // `after` is optional in the Protocol; a request without it reads from the start.
        let Some(text) = self.after.as_deref() else {
            return Ok(START_CURSOR);
        };
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Fault::new(
                "agent.cursor",
                "Cursor must be a decimal string",
            ));
        }
        text.parse()
            .map_err(|_| Fault::new("agent.cursor", "Cursor is out of range"))
    }
}
pub(crate) async fn listAgents(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<AgentList> {
    Ok(Json(service.agents(&caller, &session).await?))
}
pub(crate) async fn getAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
) -> Api<AgentView> {
    Ok(Json(service.agent(&caller, &session, &agent).await?))
}
pub(crate) async fn acceptedAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, key)): RoutePath<(String, String)>,
) -> Api<AgentAcceptance> {
    Ok(Json(
        service
            .acceptedAgent(&caller, &session, &key)
            .await?
            .ok_or_else(|| Fault::new("agent.notFound", "Agent acceptance is not recorded"))?,
    ))
}
pub(crate) async fn startAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<AgentAcceptance> {
    Ok(Json(
        service
            .host
            .startAgent(
                &caller,
                &session,
                key(&headers)?,
                &parse(body, "AgentStartRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn continueAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Api<AgentAcceptance> {
    Ok(Json(
        service
            .host
            .continueAgent(
                &caller,
                &session,
                &agent,
                key(&headers)?,
                &parse(body, "AgentContinueRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn agentExecutions(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
    Query(cursor): Query<AgentCursor>,
) -> Api<AgentExecutionPage> {
    Ok(Json(
        service
            .agentExecutions(&caller, &session, &agent, cursor.value()?)
            .await?,
    ))
}
pub(crate) async fn agentInbox(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
    Query(cursor): Query<AgentCursor>,
) -> Api<AgentInboxPage> {
    Ok(Json(
        service
            .agentInbox(&caller, &session, &agent, cursor.value()?)
            .await?,
    ))
}
pub(crate) async fn acceptedAgentMessage(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, key)): RoutePath<(String, String, String)>,
) -> Api<AgentInboxMessage> {
    Ok(Json(
        service
            .acceptedAgentMessage(&caller, &session, &agent, &key)
            .await?
            .ok_or_else(|| Fault::new("agent.notFound", "Message acceptance is not recorded"))?,
    ))
}
pub(crate) async fn sendAgentMessage(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Api<AgentInboxMessage> {
    Ok(Json(
        service
            .sendAgentMessage(
                &caller,
                &session,
                &agent,
                key(&headers)?,
                &parse(body, "AgentMessageRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn stopAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent)): RoutePath<(String, String)>,
    headers: HeaderMap,
) -> Api<AgentView> {
    Ok(Json(
        service
            .stopAgent(&caller, &session, &agent, key(&headers)?)
            .await?,
    ))
}
pub(crate) async fn getAgentExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution)): RoutePath<(String, String, String)>,
) -> Api<AgentExecution> {
    Ok(Json(
        service
            .agentExecution(&caller, &session, &agent, &execution)
            .await?,
    ))
}
pub(crate) async fn recoverAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution)): RoutePath<(String, String, String)>,
    headers: HeaderMap,
) -> Api<AgentExecution> {
    Ok(Json(
        service
            .host
            .recoverAgent(&caller, &session, &agent, &execution, key(&headers)?)
            .await?,
    ))
}
pub(crate) async fn agentActivities(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution)): RoutePath<(String, String, String)>,
    Query(cursor): Query<AgentCursor>,
) -> Api<AgentActivityPage> {
    Ok(Json(
        service
            .agentActivities(&caller, &session, &agent, &execution, cursor.value()?)
            .await?,
    ))
}
pub(crate) async fn agentTranscript(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution)): RoutePath<(String, String, String)>,
    Query(cursor): Query<AgentCursor>,
) -> Api<AgentTranscriptPage> {
    Ok(Json(
        service
            .agentTranscript(&caller, &session, &agent, &execution, cursor.value()?)
            .await?,
    ))
}
pub(crate) async fn reconcileAgent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution)): RoutePath<(String, String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Api<AgentExecution> {
    Ok(Json(
        service
            .reconcileAgent(
                &caller,
                &session,
                &agent,
                &execution,
                key(&headers)?,
                &parse(body, "AgentReconcileRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn getAgentApproval(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution, approval)): RoutePath<(String, String, String, String)>,
) -> Api<AgentApprovalView> {
    Ok(Json(
        service
            .agentApproval(&caller, &session, &agent, &execution, &approval)
            .await?,
    ))
}
pub(crate) async fn decideAgentApproval(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, agent, execution, approval)): RoutePath<(String, String, String, String)>,
    body: Body,
) -> Api<AgentApprovalView> {
    Ok(Json(
        service
            .decideAgentApproval(
                &caller,
                &session,
                &agent,
                &execution,
                &approval,
                &parse(body, "ApprovalDecision")?,
            )
            .await?,
    ))
}
