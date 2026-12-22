//! The Agent API catalog: the Agent Recipes a caller may use, each with the
//! models it offers, the controls it pins, its tools and its budget.
use crate::*;
use ArmillaryServerPorts::Principals::{Caller, Resource};

/// The routes a client may choose as a recipe's primary model: the recipe's
/// own route first, then those of its model selection.
pub(crate) fn OfferedRoutes(Recipe: &AgentRecipe) -> Vec<String> {
    let mut Routes = vec![Recipe.ModelRoute.Id.clone()];
    for Route in Recipe
        .ModelSelection
        .iter()
        .flat_map(|Selection| Selection.Routes.iter())
    {
        if !Routes.contains(Route) {
            Routes.push(Route.clone());
        }
    }
    Routes
}

fn Contract(Caller: &Caller, Name: &str, Recipe: &AgentRecipe) -> RecipeContract {
    RecipeContract {
        Display: Recipe.Display.as_ref().map(|Display| RecipeDisplayView {
            Description: Display.Description.clone(),
            Color: Display.Color.clone(),
            Avatar: Display.Avatar.as_ref().and_then(|Avatar| {
                super::Documents::AvatarImage(Avatar)
                    .ok()
                    .map(|Bytes| RecipeAvatarView {
                        MediaType: Avatar.MediaType.clone(),
                        Sha256: ArmillaryServerPorts::Digest(&Bytes),
                    })
            }),
        }),
        Recipe: VersionRef {
            Id: Name.to_owned(),
            Revision: Recipe.Revision,
        },
        SelectableModels: OfferedRoutes(Recipe)
            .into_iter()
            .filter(|Route| Caller.Allows(Resource::Models, Route))
            .collect(),
        PinnedControls: Recipe
            .PinnedControls
            .iter()
            .flatten()
            .map(|(Name, _)| Name.clone())
            .collect(),
        Tools: Recipe.Permissions.AllowedTools.clone(),
        Budget: Recipe.Budget.clone(),
    }
}

impl ConfigurationService {
    /// The bytes and media type of a Recipe's avatar.
    pub async fn RecipeAvatar(&self, Caller: &Caller, Id: &str) -> Result<(String, Vec<u8>)> {
        let Recipe = self.UsableRecipe(Caller, Id).await?.1;
        let Avatar = Recipe
            .Display
            .and_then(|Display| Display.Avatar)
            .ok_or_else(|| Fault::New("Recipe.NoAvatar", "This Agent Recipe has no avatar"))?;
        Ok((
            Avatar.MediaType.clone(),
            super::Documents::AvatarImage(&Avatar)?,
        ))
    }
    async fn UsableRecipe(&self, Caller: &Caller, Id: &str) -> Result<(String, AgentRecipe)> {
        let (Id, Name) = self.Store.RecipeNames(Id).await?;
        let Absent =
            || Fault::New("Recipe.NotFound", "Agent Recipe does not exist").Param("Recipe", Id);
        Caller.Require(Resource::Recipes, Id, Absent)?;
        let Reference = self
            .Store
            .LatestConfig("Recipes", Id)
            .await
            .map_err(|_| Absent())?;
        self.Store.FamilyHead(&Reference).await?;
        let Recipe: AgentRecipe = serde_json::from_value(
            self.Store
                .Config("Recipes", &Reference.Id, Reference.Revision)
                .await?,
        )
        .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))?;
        Ok((Name, Recipe))
    }
    /// The newest revision of an Agent Recipe the caller may use; any other
    /// reads as absent.
    pub async fn Recipe(&self, Caller: &Caller, Id: &str) -> Result<RecipeContract> {
        let (Name, Recipe) = self.UsableRecipe(Caller, Id).await?;
        Ok(Contract(Caller, &Name, &Recipe))
    }
    /// The newest revision of each Agent Recipe the caller may use, by ID,
    /// after the ID that ended a previous page.
    pub async fn Recipes(&self, Caller: &Caller, After: Option<&str>) -> Result<RecipeList> {
        let Limit = ArmillaryProtocol::LimitListPage as usize;
        let After = match After {
            Some(Id) if Id.ends_with("@root") => Some(self.Store.RecipeNames(Id).await?.0),
            Cursor => Cursor,
        };
        let Heads = self.Store.RecipeHeads().await?;
        let mut Visible = Heads.iter().filter(|(_, Recipe)| {
            After.is_none_or(|After| Recipe.Id.as_str() > After)
                && Caller.Allows(Resource::Recipes, &Recipe.Id)
        });
        let Page: Vec<_> = Visible.by_ref().take(Limit).collect();
        let Next = if Visible.next().is_some() {
            Page.last().map(|(_, Recipe)| Recipe.Id.clone())
        } else {
            None
        };
        let Items = Page
            .into_iter()
            .map(|(Name, Recipe)| Contract(Caller, Name, Recipe))
            .collect();
        Ok(RecipeList { Items, Next })
    }
}
