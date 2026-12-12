use super::*;

pub(crate) async fn GatewayOperation(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Extension(FamilyOperation(Operation)): Extension<FamilyOperation>,
    Body: Body,
) -> Api<Value> {
    Ok(Json(
        Service
            .Gateway
            .GatewayOperation(&Caller, Operation, Document(Body)?)
            .await?,
    ))
}
