use super::*;

pub(crate) async fn ListHooks(State(Service): State<Arc<Service>>) -> Json<HookList> {
    Json(Service.Tooling.Hooks())
}
