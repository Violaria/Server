//! Dedicated machine-to-machine execution routes.
use super::*;

pub(crate) async fn PrepareExecution(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ExecutionPreparation> {
    let Draft = Parse(Body, "ExecutionDraft")?;
    Ok(Json(Service.Host.PrepareExecution(&Caller, &Draft).await?))
}

pub(crate) async fn AcceptExecution(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ExecutionView> {
    let Ticket = Parse(Body, "ExecutionTicket")?;
    Ok(Json(Service.Host.AcceptExecution(&Caller, &Ticket).await?))
}

pub(crate) async fn GetExecution(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(Service.Host.GetExecution(&Caller, &Id).await?))
}

pub(crate) async fn RenewExecution(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(Service.Host.RenewExecution(&Caller, &Id).await?))
}

pub(crate) async fn CancelExecution(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(Service.Host.CancelExecution(&Caller, &Id).await?))
}
