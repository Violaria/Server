//! The Agent API catalog and one-shot Recipe runs.
use super::*;
use armillaryHost::Caller;

pub(crate) async fn listRecipes(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<RecipeList> {
    Ok(Json(
        service
            .recipes(&caller, query.get("after").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn getRecipe(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(recipe): RoutePath<String>,
) -> Api<RecipeContract> {
    Ok(Json(service.recipe(&caller, &recipe).await?))
}
pub(crate) async fn createRecipeRun(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(recipe): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<RecipeRunView> {
    let key = idempotencyKey(&headers)?;
    Ok(Json(
        service
            .runRecipe(&caller, &recipe, key, parse(body, "RecipeRunRequest")?)
            .await?,
    ))
}
