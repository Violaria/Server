use super::*;
use armillaryHost::Caller;

pub(crate) async fn listConfig(
    State(service): State<Arc<Service>>,
    RoutePath(kind): RoutePath<String>,
) -> Api<Vec<Value>> {
    Ok(Json(service.host.configs(&kind).await?))
}
pub(crate) async fn getConfig(
    State(service): State<Arc<Service>>,
    RoutePath((kind, key, revision)): RoutePath<(String, String, u64)>,
) -> Api<Value> {
    Ok(Json(service.host.config(&kind, &key, revision).await?))
}
pub(crate) async fn publishConfig(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(kind): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<Value> {
    let expected = expectedRevision(&headers)?;
    let value = document(body)?;
    Ok(Json(
        service
            .host
            .publishConfig(&caller, &kind, expected, value)
            .await?,
    ))
}
pub(crate) async fn deleteConfig(
    State(service): State<Arc<Service>>,
    Extension(caller): Extension<Caller>,
    RoutePath((kind, key)): RoutePath<(String, String)>,
    headers: HeaderMap,
) -> Api<ConfigDeletion> {
    let expected = expectedRevision(&headers)?;
    Ok(Json(
        service
            .host
            .deleteConfig(&caller, &kind, &key, expected)
            .await?,
    ))
}
/// The revision a configuration write expects to replace, from `If-Match`.
fn expectedRevision(headers: &HeaderMap) -> Result<u64> {
    headers
        .get(HEADER_IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| {
            Fault::new(
                "config.expectedRevision",
                format!("{HEADER_IF_MATCH} must contain the expected numeric revision"),
            )
        })
}
pub(crate) async fn renameRecipe(State(service): State<Arc<Service>>, body: Body) -> Api<Value> {
    let request = serde_json::from_value(document(body)?)
        .map_err(|error| Fault::new("config.invalid", error.to_string()))?;
    Ok(Json(service.host.renameRecipe(request).await?))
}
pub(crate) async fn probeInstance(
    State(service): State<Arc<Service>>,
    RoutePath((key, revision)): RoutePath<(String, u64)>,
) -> Api<Value> {
    Ok(Json(service.host.probe(&key, revision).await?))
}
