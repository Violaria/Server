//! The Agent API catalog: the Agent Recipes a caller may use, each with the
//! models it offers, the controls it pins, its tools and its budget.
use crate::*;
use armillaryCore::principals::{Caller, Resource};

/// The routes a client may choose as a recipe's primary model: the recipe's
/// own route first, then those of its model selection.
pub(crate) fn offeredRoutes(recipe: &AgentRecipe) -> Vec<String> {
    let mut routes: Vec<String> = recipe
        .modelRoute
        .iter()
        .map(|route| route.id.clone())
        .collect();
    for route in recipe
        .modelSelection
        .iter()
        .flat_map(|selection| selection.routes.iter())
    {
        if !routes.contains(route) {
            routes.push(route.clone());
        }
    }
    routes
}

fn contract(caller: &Caller, name: &str, recipe: &AgentRecipe) -> RecipeContract {
    RecipeContract {
        recipe: VersionRef {
            id: name.to_owned(),
            revision: recipe.revision,
        },
        selectableModels: offeredRoutes(recipe)
            .into_iter()
            .filter(|route| caller.allows(Resource::Models, route))
            .collect(),
        pinnedControls: recipe
            .pinnedControls
            .iter()
            .flatten()
            .map(|(name, _)| name.clone())
            .collect(),
        tools: recipe.permissions.allowedTools.clone(),
        budget: recipe.budget.clone(),
    }
}

impl Host {
    /// The newest revision of an Agent Recipe the caller may use; any other
    /// reads as absent.
    pub async fn recipe(&self, caller: &Caller, id: &str) -> Result<RecipeContract> {
        let (id, name) = self.store.recipeNames(id).await?;
        let absent =
            || Fault::new("recipe.notFound", "Agent Recipe does not exist").param("recipe", id);
        caller.require(Resource::Recipes, id, absent)?;
        let reference = self
            .store
            .latestConfig("recipes", id)
            .await
            .map_err(|_| absent())?;
        self.store.familyHead(&reference).await?;
        let recipe: AgentRecipe = serde_json::from_value(
            self.store
                .config("recipes", &reference.id, reference.revision)
                .await?,
        )
        .map_err(|error| Fault::new("config.invalid", error.to_string()))?;
        Ok(contract(caller, &name, &recipe))
    }
    /// The newest revision of each Agent Recipe the caller may use, by ID,
    /// after the ID that ended a previous page.
    pub async fn recipes(&self, caller: &Caller, after: Option<&str>) -> Result<RecipeList> {
        let limit = armillaryProtocol::LIMIT_LIST_PAGE as usize;
        let after = match after {
            Some(id) if id.ends_with("@root") => Some(self.store.recipeNames(id).await?.0),
            cursor => cursor,
        };
        let heads = self.store.recipeHeads().await?;
        let mut visible = heads.iter().filter(|(_, recipe)| {
            after.is_none_or(|after| recipe.id.as_str() > after)
                && caller.allows(Resource::Recipes, &recipe.id)
        });
        let page: Vec<_> = visible.by_ref().take(limit).collect();
        let next = if visible.next().is_some() {
            page.last().map(|(_, recipe)| recipe.id.clone())
        } else {
            None
        };
        let items = page
            .into_iter()
            .map(|(name, recipe)| contract(caller, name, recipe))
            .collect();
        Ok(RecipeList { items, next })
    }
}
