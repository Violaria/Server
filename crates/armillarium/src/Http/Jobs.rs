use super::*;

/// Longest step path a workflow activity query may name, in bytes.
const StepPathBytes: usize = 512;

pub(crate) async fn ListJobs(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobList> {
    let Before = Cursor.Before.as_deref().map(DecimalCursor).transpose()?;
    Ok(Json(Service.Host.Jobs(&Caller, &Session, Before).await?))
}
pub(crate) async fn GetJob(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(Service.Host.Job(&Caller, &Session, &Job).await?))
}
pub(crate) async fn EnqueueJobNotice(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        Service
            .Host
            .EnqueueJobNotice(&Caller, &Session, &Job)
            .await?,
    ))
}
pub(crate) async fn JobOutput(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobOutputPage> {
    let After = PageCursor(Cursor.After.as_deref())?;
    Ok(Json(
        Service
            .Host
            .JobOutput(&Caller, &Session, &Job, After)
            .await?,
    ))
}
pub(crate) async fn CancelJob(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(Service.Host.CancelJob(&Caller, &Session, &Job).await?))
}
pub(crate) async fn ObserveJob(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobObservation> {
    Ok(Json(
        Service
            .Host
            .ObserveJob(
                &Caller,
                &Session,
                &Job,
                PageCursor(Cursor.After.as_deref())?,
            )
            .await?,
    ))
}
pub(crate) async fn InteractJob(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<JobInteractionReceipt> {
    Ok(Json(
        Service
            .Host
            .InteractJob(
                &Caller,
                &Session,
                &Job,
                &Parse(Body, "JobInteractionRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn ReconcileJob(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<JobView> {
    Ok(Json(
        Service
            .Host
            .ReconcileJob(
                &Caller,
                &Session,
                &Job,
                &Parse(Body, "JobReconcileRequest")?,
            )
            .await?,
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActivityCursor {
    StepPath: String,
    After: Option<String>,
}
pub(crate) async fn WorkflowActivities(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Query(Cursor): Query<ActivityCursor>,
) -> Api<WorkflowActivityPage> {
    if Cursor.StepPath.is_empty() || Cursor.StepPath.len() > StepPathBytes {
        return Err(Fault::New("Request.Path", "Step path must contain 1..512 bytes").into());
    }
    let After = PageCursor(Cursor.After.as_deref())?;
    Ok(Json(
        Service
            .Host
            .WorkflowActivities(&Caller, &Session, &Job, &Cursor.StepPath, After)
            .await?,
    ))
}
pub(crate) async fn ReconcileWorkflowActivity(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job, Sequence)): RoutePath<(String, String, String)>,
    Body: Body,
) -> Api<WorkflowActivity> {
    let Sequence = DecimalCursor(&Sequence)?;
    Ok(Json(
        Service
            .Host
            .ReconcileWorkflowActivity(
                &Caller,
                &Session,
                &Job,
                Sequence,
                &Parse(Body, "WorkflowReconcileRequest")?,
            )
            .await?,
    ))
}
pub(crate) async fn ResumeWorkflow(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(
        Service.Host.ResumeWorkflow(&Caller, &Session, &Job).await?,
    ))
}
pub(crate) async fn SignalWorkflow(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<WorkflowWait> {
    Ok(Json(
        Service
            .Host
            .SignalWorkflow(
                &Caller,
                &Session,
                &Job,
                &Parse(Body, "WorkflowSignalRequest")?,
            )
            .await?,
    ))
}
