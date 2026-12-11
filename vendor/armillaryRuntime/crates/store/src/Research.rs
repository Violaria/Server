//! Resolve the complete immutable research dependency closure without network I/O.
use crate::*;

impl Store {
    pub async fn ResolveWebSearch(&self, Recipe: WebSearchRecipe) -> Result<ResolvedWebSearch> {
        let Instance: WebSearchInstance = self
            .TypedConfig("SearchInstances", &Recipe.Instance)
            .await?;
        let Scope = self.TypedConfig("ResearchScopes", &Instance.Scope).await?;
        Ok(ResolvedWebSearch {
            Recipe,
            Instance,
            Scope,
        })
    }

    pub async fn ResolveResearch(&self, Binding: &ResearchBinding) -> Result<ResearchSnapshot> {
        let mut Search = BTreeMap::new();
        for (Alias, Reference) in &Binding.Search {
            let Recipe = self.TypedConfig("SearchRecipes", Reference).await?;
            Search.insert(Alias.clone(), self.ResolveWebSearch(Recipe).await?);
        }
        let FetchScope = match &Binding.FetchScope {
            Some(Reference) => Some(self.TypedConfig("ResearchScopes", Reference).await?),
            None => None,
        };
        Ok(ResearchSnapshot {
            Search,
            FetchScope,
            EgressDigests: BTreeMap::new(),
        })
    }
}
