use super::*;

/// Longest step path a workflow activity query may name, in bytes.
const StepPathBytes: usize = 512;

pub(crate) async fn ListJobs(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobList> {
    let Before = Cursor.Before.as_deref().map(DecimalCursor).transpose()?;
    Ok(Json(Service.Jobs.Jobs(&Caller, &Session, Before).await?))
}
pub(crate) async fn GetJob(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(Service.Jobs.Job(&Caller, &Session, &Job).await?))
}
pub(crate) async fn EnqueueJobNotice(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        Service
            .Sessions
            .EnqueueJobNotice(&Caller, &Session, &Job)
            .await?,
    ))
}
pub(crate) async fn JobOutput(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobOutputPage> {
    let After = PageCursor(Cursor.After.as_deref())?;
    Ok(Json(
        Service
            .Jobs
            .JobOutput(&Caller, &Session, &Job, After)
            .await?,
    ))
}
pub(crate) async fn CancelJob(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(Service.Jobs.CancelJob(&Caller, &Session, &Job).await?))
}
pub(crate) async fn ObserveJob(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Query(Cursor): Query<PageCursor>,
) -> Api<JobObservation> {
    Ok(Json(
        Service
            .Jobs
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
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<JobInteractionReceipt> {
    Ok(Json(
        Service
            .Jobs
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
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<JobView> {
    Ok(Json(
        Service
            .Approvals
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
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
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
            .Jobs
            .WorkflowActivities(&Caller, &Session, &Job, &Cursor.StepPath, After)
            .await?,
    ))
}
pub(crate) async fn ReconcileWorkflowActivity(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job, Sequence)): RoutePath<(String, String, String)>,
    Body: Body,
) -> Api<WorkflowActivity> {
    let Sequence = DecimalCursor(&Sequence)?;
    Ok(Json(
        Service
            .Approvals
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
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
) -> Api<JobView> {
    Ok(Json(
        Service.Jobs.ResumeWorkflow(&Caller, &Session, &Job).await?,
    ))
}
pub(crate) async fn SignalWorkflow(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Job)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<WorkflowWait> {
    Ok(Json(
        Service
            .Jobs
            .SignalWorkflow(
                &Caller,
                &Session,
                &Job,
                &Parse(Body, "WorkflowSignalRequest")?,
            )
            .await?,
    ))
}
