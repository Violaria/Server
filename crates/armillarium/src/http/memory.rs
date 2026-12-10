use super::*;

pub(crate) async fn memoryOperation(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    Extension(FamilyOperation(operation)): Extension<FamilyOperation>,
    body: Body,
) -> Api<Value> {
    Ok(Json(
        service
            .host
            .memoryOperation(&caller, operation, document(body)?)
            .await?,
    ))
}
