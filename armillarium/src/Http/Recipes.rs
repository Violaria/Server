//! The Agent API catalog and one-shot Recipe runs.
use super::*;
use ArmillaryServerCore::Caller;

pub(crate) async fn ListRecipes(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<RecipeList> {
    Ok(Json(
        Service
            .Configuration
            .Recipes(&Caller, Filter.get("After").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn GetRecipe(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Recipe): RoutePath<String>,
) -> Api<RecipeContract> {
    Ok(Json(Service.Configuration.Recipe(&Caller, &Recipe).await?))
}
/// A Recipe's avatar, versioned by the digest of its bytes.
pub(crate) async fn GetRecipeAvatar(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Recipe): RoutePath<String>,
) -> std::result::Result<Response, ApiError> {
    let (MediaType, Bytes) = Service.Configuration.RecipeAvatar(&Caller, &Recipe).await?;
    let Tag = format!("\"{}\"", ArmillaryServerPorts::Digest(&Bytes));
    let Invalid = || Fault::New("Config.Invalid", "Invalid avatar headers");
    let mut Response = axum::body::Body::from(Bytes).into_response();
    let Headers = Response.headers_mut();
    Headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_str(&MediaType).map_err(|_| Invalid())?,
    );
    Headers.insert(
        header::ETAG,
        header::HeaderValue::from_str(&Tag).map_err(|_| Invalid())?,
    );
    Headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, no-cache"),
    );
    Ok(Response)
}
pub(crate) async fn CreateRecipeRun(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Recipe): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<RecipeRunView> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .RunRecipe(&Caller, &Recipe, Key, Parse(Body, "RecipeRunRequest")?)
            .await?,
    ))
}
