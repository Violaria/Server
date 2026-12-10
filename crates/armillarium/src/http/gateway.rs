use super::*;

pub(crate) async fn gatewayOperation(
    State(service): State<Arc<Service>>,
    Extension(FamilyOperation(operation)): Extension<FamilyOperation>,
    body: Body,
) -> Api<Value> {
    Ok(Json(
        service
            .host
            .gatewayOperation(operation, document(body)?)
            .await?,
    ))
}
