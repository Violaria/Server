//! Dedicated machine-to-machine execution routes.
use super::*;

pub(crate) async fn prepareExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<ExecutionPreparation> {
    let draft = parse(body, "ExecutionDraft")?;
    Ok(Json(service.host.prepareExecution(&caller, &draft).await?))
}

pub(crate) async fn acceptExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<ExecutionView> {
    let ticket = parse(body, "ExecutionTicket")?;
    Ok(Json(service.host.acceptExecution(&caller, &ticket).await?))
}

pub(crate) async fn getExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(service.host.getExecution(&caller, &id).await?))
}

pub(crate) async fn renewExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(service.host.renewExecution(&caller, &id).await?))
}

pub(crate) async fn cancelExecution(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
) -> Api<ExecutionView> {
    Ok(Json(service.host.cancelExecution(&caller, &id).await?))
}
