//! Resolve the complete immutable research dependency closure without network I/O.
use crate::*;

impl Store {
    pub async fn resolveWebSearch(&self, recipe: WebSearchRecipe) -> Result<ResolvedWebSearch> {
        let instance: WebSearchInstance = self
            .typedConfig("searchInstances", &recipe.instance)
            .await?;
        let scope = self.typedConfig("researchScopes", &instance.scope).await?;
        Ok(ResolvedWebSearch {
            recipe,
            instance,
            scope,
        })
    }

    pub async fn resolveResearch(&self, binding: &ResearchBinding) -> Result<ResearchSnapshot> {
        let mut search = BTreeMap::new();
        for (alias, reference) in &binding.search {
            let recipe = self.typedConfig("searchRecipes", reference).await?;
            search.insert(alias.clone(), self.resolveWebSearch(recipe).await?);
        }
        let fetchScope = match &binding.fetchScope {
            Some(reference) => Some(self.typedConfig("researchScopes", reference).await?),
            None => None,
        };
        Ok(ResearchSnapshot {
            search,
            fetchScope,
            egressDigests: BTreeMap::new(),
        })
    }
}
