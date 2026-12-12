use super::*;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub(crate) struct SessionListQuery {
    Archived: bool,
}
pub(crate) async fn ListSessions(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<SessionListQuery>,
) -> Api<Vec<SessionView>> {
    Ok(Json(
        Service.Host.FiledSessions(&Caller, Filter.Archived).await?,
    ))
}
pub(crate) async fn CreateSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<SessionView> {
    Ok(Json(
        Service
            .CreateSession(&Caller, Parse(Body, "SessionCreate")?)
            .await?,
    ))
}
pub(crate) async fn SessionSnapshot(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<Value> {
    Ok(Json(Service.Host.Snapshot(&Caller, &Session).await?))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HistoryQuery {
    Before: Option<String>,
    Text: Option<String>,
}
pub(crate) async fn SessionHistory(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Filter): Query<HistoryQuery>,
) -> Api<SessionHistoryPage> {
    Ok(Json(
        Service
            .Host
            .SessionHistory(
                &Caller,
                &Session,
                Filter.Before.as_deref(),
                Filter.Text.as_deref(),
            )
            .await?,
    ))
}
pub(crate) async fn CreateSessionBranch(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<SessionBranchReceipt> {
    Ok(Json(
        Service
            .Host
            .CreateSessionBranch(
                &Caller,
                &Session,
                IdempotencyKey(&Headers)?,
                Parse(Body, "SessionBranchRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn ObserveWorkspaceLanguage(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Filter): Query<WorkspaceLanguageQuery>,
) -> Api<WorkspaceLanguageObservation> {
    Ok(Json(
        Service
            .Host
            .ObserveWorkspaceLanguage(&Caller, &Session, Filter)
            .await?,
    ))
}
pub(crate) async fn SessionCapabilities(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionCapabilities> {
    Ok(Json(
        Service.Host.SessionCapabilities(&Caller, &Session).await?,
    ))
}
pub(crate) async fn SessionSettings(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionSettingsView> {
    Ok(Json(Service.Host.SessionSettings(&Caller, &Session).await?))
}
pub(crate) async fn PublishSessionSettings(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionSettingsView> {
    Ok(Json(
        Service
            .Host
            .PublishSessionSettings(&Caller, &Session, Parse(Body, "SessionSettingsUpdate")?)
            .await?,
    ))
}
pub(crate) async fn SetApprovalMode(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionApprovalMode> {
    Ok(Json(
        Service
            .Host
            .SetApprovalMode(&Caller, &Session, Parse(Body, "ApprovalModeUpdate")?)
            .await?,
    ))
}
pub(crate) async fn SetSessionMessages(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionView> {
    Ok(Json(
        Service
            .Host
            .SetSessionMessages(&Caller, &Session, Parse(Body, "SessionMessagesUpdate")?)
            .await?,
    ))
}
pub(crate) async fn PauseSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(Service.Lifecycle(&Caller, &Session, "pause").await?))
}
pub(crate) async fn ResumeSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(Service.Lifecycle(&Caller, &Session, "resume").await?))
}
pub(crate) async fn CloseSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(Service.Lifecycle(&Caller, &Session, "close").await?))
}
pub(crate) async fn ListWorktrees(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Workspace): RoutePath<String>,
) -> Api<WorktreeList> {
    Ok(Json(Service.Host.Worktrees(&Caller, &Workspace).await?))
}
pub(crate) async fn RemoveWorktree(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Worktree): RoutePath<String>,
    Body: Body,
) -> Api<WorktreeRemoval> {
    Ok(Json(
        Service
            .Host
            .RemoveWorktree(&Caller, &Worktree, Parse(Body, "WorktreeRemoveRequest")?)
            .await?,
    ))
}

pub(crate) async fn ArchiveSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(
        Service.Host.FileSession(&Caller, &Session, true).await?,
    ))
}

pub(crate) async fn RestoreSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionView> {
    Ok(Json(
        Service.Host.FileSession(&Caller, &Session, false).await?,
    ))
}

pub(crate) async fn LabelSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionView> {
    Ok(Json(
        Service
            .Host
            .LabelSession(&Caller, &Session, Parse(Body, "SessionLabels")?)
            .await?,
    ))
}

pub(crate) async fn MoveSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionView> {
    Ok(Json(
        Service
            .Host
            .MoveSession(&Caller, &Session, Parse(Body, "SessionMove")?)
            .await?,
    ))
}

pub(crate) async fn DeleteSession(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<()> {
    Service.Host.DeleteSession(&Caller, &Session).await?;
    Ok(Json(()))
}
