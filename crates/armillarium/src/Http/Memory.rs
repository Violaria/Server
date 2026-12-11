use super::*;

pub(crate) async fn MemoryOperation(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Extension(FamilyOperation(Operation)): Extension<FamilyOperation>,
    Body: Body,
) -> Api<Value> {
    Ok(Json(
        Service
            .Host
            .MemoryOperation(&Caller, Operation, Document(Body)?)
            .await?,
    ))
}
