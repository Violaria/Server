use super::*;

pub(crate) async fn createRun(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<RunView> {
    let key = idempotencyKey(&headers)?;
    Ok(Json(
        service
            .startRun(&caller, &session, key, parse(body, "RunRequest")?)
            .await?,
    ))
}
pub(crate) async fn getRun(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(run): RoutePath<String>,
) -> Api<RunView> {
    Ok(Json(service.host.run(&caller, &run).await?))
}
pub(crate) async fn cancelRun(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(run): RoutePath<String>,
) -> Api<RunView> {
    Ok(Json(service.cancel(&caller, &run).await?))
}
pub(crate) async fn runSnapshot(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(run): RoutePath<String>,
) -> Api<SessionSnapshot> {
    Ok(Json(service.host.runSnapshot(&caller, &run).await?))
}
pub(crate) async fn reconcileRun(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(run): RoutePath<String>,
    body: Body,
) -> Api<RunView> {
    let value = document(body)?;
    ValidateDocument("ToolResult", &value["result"])
        .map_err(|error| Fault::new("request.invalid", error))?;
    let result: ToolResult = serde_json::from_value(value["result"].clone())
        .map_err(|error| Fault::new("request.invalid", error.to_string()))?;
    let note = value["note"]
        .as_str()
        .ok_or_else(|| Fault::new("run.reconcileNote", "An investigation note is required"))?;
    Ok(Json(
        service.host.reconcile(&caller, &run, &result, note).await?,
    ))
}
pub(crate) async fn resolveRun(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(run): RoutePath<String>,
    body: Body,
) -> Api<RunView> {
    Ok(Json(
        service
            .host
            .resolveRun(&caller, &run, &parse(body, "RunResolution")?)
            .await?,
    ))
}
pub(crate) async fn decideApproval(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(approval): RoutePath<String>,
    body: Body,
) -> Api<ApprovalView> {
    let decision: ApprovalDecision = parse(body, "ApprovalDecision")?;
    Ok(Json(
        service.host.decide(&caller, &approval, &decision).await?,
    ))
}
pub(crate) async fn previewWorkflowSubmission(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<WorkflowSubmissionPreview> {
    let selector = parse(body, "WorkflowRunInput")?;
    Ok(Json(
        service
            .host
            .previewWorkflowSubmission(&caller, &session, &selector)
            .await?,
    ))
}

pub(crate) async fn getRunEffect(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((run, call)): RoutePath<(String, String)>,
) -> Api<RunEffectReceipt> {
    Ok(Json(service.host.runEffect(&caller, &run, &call).await?))
}
