use super::*;

pub(crate) async fn listHooks(State(service): State<Arc<Service>>) -> Json<HookList> {
    Json(service.hooks())
}
