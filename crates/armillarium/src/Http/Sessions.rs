use super::*;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub(crate) struct SessionListQuery {
    archived: bool,
}
pub(crate) async fn listSessions(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    Query(query): Query<SessionListQuery>,
) -> Api<Vec<SessionView>> {
    Ok(Json(
        service.host.filedSessions(&caller, query.archived).await?,
    ))
}
pub(crate) async fn createSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<SessionView> {
    Ok(Json(
        service
            .createSession(&caller, parse(body, "SessionCreate")?)
            .await?,
    ))
}
pub(crate) async fn sessionSnapshot(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<Value> {
    Ok(Json(service.host.snapshot(&caller, &session).await?))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HistoryQuery {
    before: Option<String>,
    text: Option<String>,
}
pub(crate) async fn sessionHistory(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(query): Query<HistoryQuery>,
) -> Api<SessionHistoryPage> {
    Ok(Json(
        service
            .host
            .sessionHistory(
                &caller,
                &session,
                query.before.as_deref(),
                query.text.as_deref(),
            )
            .await?,
    ))
}
pub(crate) async fn createSessionBranch(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<SessionBranchReceipt> {
    Ok(Json(
        service
            .host
            .createSessionBranch(
                &caller,
                &session,
                idempotencyKey(&headers)?,
                parse(body, "SessionBranchRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn observeWorkspaceLanguage(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(query): Query<WorkspaceLanguageQuery>,
) -> Api<WorkspaceLanguageObservation> {
    Ok(Json(
        service
            .host
            .observeWorkspaceLanguage(&caller, &session, query)
            .await?,
    ))
}
pub(crate) async fn sessionCapabilities(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionCapabilities> {
    Ok(Json(
        service.host.sessionCapabilities(&caller, &session).await?,
    ))
}
pub(crate) async fn sessionSettings(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionSettingsView> {
    Ok(Json(service.host.sessionSettings(&caller, &session).await?))
}
pub(crate) async fn publishSessionSettings(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<SessionSettingsView> {
    Ok(Json(
        service
            .host
            .publishSessionSettings(&caller, &session, parse(body, "SessionSettingsUpdate")?)
            .await?,
    ))
}
pub(crate) async fn setApprovalMode(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<SessionApprovalMode> {
    Ok(Json(
        service
            .host
            .setApprovalMode(&caller, &session, parse(body, "ApprovalModeUpdate")?)
            .await?,
    ))
}
pub(crate) async fn pauseSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(service.lifecycle(&caller, &session, "pause").await?))
}
pub(crate) async fn resumeSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(service.lifecycle(&caller, &session, "resume").await?))
}
pub(crate) async fn closeSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(service.lifecycle(&caller, &session, "close").await?))
}
pub(crate) async fn listWorktrees(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(workspace): RoutePath<String>,
) -> Api<WorktreeList> {
    Ok(Json(service.host.worktrees(&caller, &workspace).await?))
}
pub(crate) async fn removeWorktree(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(worktree): RoutePath<String>,
    body: Body,
) -> Api<WorktreeRemoval> {
    Ok(Json(
        service
            .host
            .removeWorktree(&caller, &worktree, parse(body, "WorktreeRemoveRequest")?)
            .await?,
    ))
}

pub(crate) async fn archiveSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(
        service.host.fileSession(&caller, &session, true).await?,
    ))
}

pub(crate) async fn restoreSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(
        service.host.fileSession(&caller, &session, false).await?,
    ))
}

pub(crate) async fn labelSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<SessionView> {
    Ok(Json(
        service
            .host
            .labelSession(&caller, &session, parse(body, "SessionLabels")?)
            .await?,
    ))
}

pub(crate) async fn moveSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<SessionView> {
    Ok(Json(
        service
            .host
            .moveSession(&caller, &session, parse(body, "SessionMove")?)
            .await?,
    ))
}

pub(crate) async fn deleteSession(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<()> {
    service.host.deleteSession(&caller, &session).await?;
    Ok(Json(()))
}
