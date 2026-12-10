use super::*;

pub(crate) async fn gatewayOperation(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    Extension(FamilyOperation(operation)): Extension<FamilyOperation>,
    body: Body,
) -> Api<Value> {
    Ok(Json(
        service
            .host
            .gatewayOperation(&caller, operation, document(body)?)
            .await?,
    ))
}
