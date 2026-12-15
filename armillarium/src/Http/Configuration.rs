use super::*;
use ArmillaryServerCore::Caller;

pub(crate) async fn ListServices(
    State(Service): State<Arc<Service>>,
) -> Api<ArmillaryProtocol::ServiceDirectory> {
    Ok(Json(Service.Configuration.Services().await?))
}
pub(crate) async fn ListConfig(
    State(Service): State<Arc<Service>>,
    RoutePath(Kind): RoutePath<String>,
) -> Api<Vec<Value>> {
    Ok(Json(Service.Configuration.Configs(&Kind).await?))
}
pub(crate) async fn GetConfig(
    State(Service): State<Arc<Service>>,
    RoutePath((Kind, Key, Revision)): RoutePath<(String, String, u64)>,
) -> Api<Value> {
    Ok(Json(
        Service.Configuration.Config(&Kind, &Key, Revision).await?,
    ))
}
pub(crate) async fn PublishConfig(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Kind): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<Value> {
    let Expected = ExpectedRevision(&Headers)?;
    let Value = Document(Body)?;
    Ok(Json(
        Service
            .Configuration
            .PublishConfig(&Caller, &Kind, Expected, Value)
            .await?,
    ))
}
pub(crate) async fn DeleteConfig(
    State(Service): State<Arc<Service>>,
    Extension(Caller): Extension<Caller>,
    RoutePath((Kind, Key)): RoutePath<(String, String)>,
    Headers: HeaderMap,
) -> Api<ConfigDeletion> {
    let Expected = ExpectedRevision(&Headers)?;
    Ok(Json(
        Service
            .Configuration
            .DeleteConfig(&Caller, &Kind, &Key, Expected)
            .await?,
    ))
}
/// The revision a configuration write expects to replace, from `If-Match`.
fn ExpectedRevision(Headers: &HeaderMap) -> Result<u64> {
    Headers
        .get(HeaderIfMatch)
        .and_then(|Value| Value.to_str().ok())
        .and_then(|Text| Text.parse().ok())
        .ok_or_else(|| {
            Fault::New(
                "Config.ExpectedRevision",
                format!("{HeaderIfMatch} must contain the expected numeric revision"),
            )
        })
}
pub(crate) async fn RenameRecipe(State(Service): State<Arc<Service>>, Body: Body) -> Api<Value> {
    let Request = serde_json::from_value(Document(Body)?)
        .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))?;
    Ok(Json(Service.Configuration.RenameRecipe(Request).await?))
}
pub(crate) async fn ProbeInstance(
    State(Service): State<Arc<Service>>,
    RoutePath((Key, Revision)): RoutePath<(String, u64)>,
) -> Api<Value> {
    Ok(Json(Service.Gateway.Probe(&Key, Revision).await?))
}
