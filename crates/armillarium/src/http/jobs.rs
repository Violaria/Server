use super::*;

/// Longest step path a workflow activity query may name, in bytes.
const STEP_PATH_BYTES: usize = 512;

pub(crate) async fn listJobs(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(cursor): Query<PageCursor>,
) -> Api<JobList> {
    let before = cursor.before.as_deref().map(decimalCursor).transpose()?;
    Ok(Json(service.host.jobs(&caller, &session, before).await?))
}
pub(crate) async fn getJob(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(service.host.job(&caller, &session, &job).await?))
}
pub(crate) async fn enqueueJobNotice(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        service
            .host
            .enqueueJobNotice(&caller, &session, &job)
            .await?,
    ))
}
pub(crate) async fn jobOutput(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    Query(cursor): Query<PageCursor>,
) -> Api<JobOutputPage> {
    let after = pageCursor(cursor.after.as_deref())?;
    Ok(Json(
        service
            .host
            .jobOutput(&caller, &session, &job, after)
            .await?,
    ))
}
pub(crate) async fn cancelJob(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(service.host.cancelJob(&caller, &session, &job).await?))
}
pub(crate) async fn observeJob(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    Query(cursor): Query<PageCursor>,
) -> Api<JobObservation> {
    Ok(Json(
        service
            .host
            .observeJob(
                &caller,
                &session,
                &job,
                pageCursor(cursor.after.as_deref())?,
            )
            .await?,
    ))
}
pub(crate) async fn interactJob(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    body: Body,
) -> Api<JobInteractionReceipt> {
    Ok(Json(
        service
            .host
            .interactJob(
                &caller,
                &session,
                &job,
                &parse(body, "JobInteractionRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn reconcileJob(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    body: Body,
) -> Api<JobView> {
    Ok(Json(
        service
            .host
            .reconcileJob(
                &caller,
                &session,
                &job,
                &parse(body, "JobReconcileRequest")?,
            )
            .await?,
    ))
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ActivityCursor {
    stepPath: String,
    after: Option<String>,
}
pub(crate) async fn workflowActivities(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    Query(cursor): Query<ActivityCursor>,
) -> Api<WorkflowActivityPage> {
    if cursor.stepPath.is_empty() || cursor.stepPath.len() > STEP_PATH_BYTES {
        return Err(Fault::new("request.path", "Step path must contain 1..512 bytes").into());
    }
    let after = pageCursor(cursor.after.as_deref())?;
    Ok(Json(
        service
            .host
            .workflowActivities(&caller, &session, &job, &cursor.stepPath, after)
            .await?,
    ))
}
pub(crate) async fn reconcileWorkflowActivity(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job, sequence)): RoutePath<(String, String, String)>,
    body: Body,
) -> Api<WorkflowActivity> {
    let sequence = decimalCursor(&sequence)?;
    Ok(Json(
        service
            .host
            .reconcileWorkflowActivity(
                &caller,
                &session,
                &job,
                sequence,
                &parse(body, "WorkflowReconcileRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn resumeWorkflow(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(
        service.host.resumeWorkflow(&caller, &session, &job).await?,
    ))
}
pub(crate) async fn signalWorkflow(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, job)): RoutePath<(String, String)>,
    body: Body,
) -> Api<WorkflowWait> {
    Ok(Json(
        service
            .host
            .signalWorkflow(
                &caller,
                &session,
                &job,
                &parse(body, "WorkflowSignalRequest")?,
            )
            .await?,
    ))
}
