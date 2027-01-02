use super::*;

pub(crate) async fn CreateRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<RunView> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .StartRun(&Caller, &Session, Key, Parse(Body, "RunRequest")?)
            .await?,
    ))
}
pub(crate) async fn GetRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
) -> Api<RunView> {
    Ok(Json(Service.Sessions.Run(&Caller, &Run).await?))
}
pub(crate) async fn CancelRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
) -> Api<RunView> {
    Ok(Json(Service.Cancel(&Caller, &Run).await?))
}
pub(crate) async fn StepRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
    Body: Body,
) -> Api<RunStepView> {
    let Call = Parse(Body, "ToolCall")?;
    Ok(Json(Service.StepRun(&Caller, &Run, &Call).await?))
}
pub(crate) async fn FinishRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
) -> Api<RunView> {
    Ok(Json(Service.FinishRun(&Caller, &Run).await?))
}
pub(crate) async fn RunSnapshot(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
) -> Api<SessionSnapshot> {
    Ok(Json(Service.Sessions.RunSnapshot(&Caller, &Run).await?))
}
pub(crate) async fn ReconcileRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
    Body: Body,
) -> Api<RunView> {
    let Value = Document(Body)?;
    ValidateDocument("ToolResult", &Value["Result"])
        .map_err(|Error| Fault::New("Request.Invalid", Error))?;
    let Result: ToolResult = serde_json::from_value(Value["Result"].clone())
        .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?;
    let Note = Value["Note"]
        .as_str()
        .ok_or_else(|| Fault::New("Run.ReconcileNote", "An investigation note is required"))?;
    Ok(Json(
        Service
            .Approvals
            .Reconcile(&Caller, &Run, &Result, Note)
            .await?,
    ))
}
pub(crate) async fn ResolveRun(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Run): RoutePath<String>,
    Body: Body,
) -> Api<RunView> {
    Ok(Json(
        Service
            .Approvals
            .ResolveRun(&Caller, &Run, &Parse(Body, "RunResolution")?)
            .await?,
    ))
}
pub(crate) async fn DecideApproval(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Approval): RoutePath<String>,
    Body: Body,
) -> Api<ApprovalView> {
    let Decision: ApprovalDecision = Parse(Body, "ApprovalDecision")?;
    Ok(Json(
        Service
            .Approvals
            .Decide(&Caller, &Approval, &Decision)
            .await?,
    ))
}
pub(crate) async fn PreviewWorkflowSubmission(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<WorkflowSubmissionPreview> {
    let Selector = Parse(Body, "WorkflowRunInput")?;
    Ok(Json(
        Service
            .Jobs
            .PreviewWorkflowSubmission(&Caller, &Session, &Selector)
            .await?,
    ))
}

pub(crate) async fn GetRunEffect(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Run, Call)): RoutePath<(String, String)>,
) -> Api<RunEffectReceipt> {
    Ok(Json(
        Service.Approvals.RunEffect(&Caller, &Run, &Call).await?,
    ))
}
