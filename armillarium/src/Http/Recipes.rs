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
