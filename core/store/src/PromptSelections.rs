//! Check exact selections before publishing a recipe, agent or selector.
use super::*;

use ArmillaryServerPorts::Configuration::ReferencePaths;

impl Store {
    async fn CheckSelections(&self, Kind: &str, Body: &mut Value) -> Result<()> {
        for Path in ReferencePaths(Kind, Body, "Prompts") {
            let Purpose = Path
                .trim_end_matches("/Reference")
                .rsplit('/')
                .next()
                .expect("registered configuration path")
                .replace("~1", "/")
                .replace("~0", "~");
            let Slot = Body.pointer_mut(&Path).expect("reference path");
            let Reference: PromptRef = serde_json::from_value(Slot.clone()).map_err(Database)?;
            let Prompt = self
                .PromptDefinition(&Reference)
                .await
                .map_err(|E| E.Param("Purpose", Purpose.clone()))?;
            let (Language, _) =
                ArmillaryServerPorts::Prompts::Select(&Prompt, Reference.Language.as_deref())
                    .map_err(|E| E.Param("Purpose", Purpose))?;
            if let Some(Language) = Language {
                Slot["Language"] = Language.into();
            }
        }
        Ok(())
    }

    pub(super) async fn ValidatePromptSelections(
        &self,
        Kind: &str,
        Body: &mut Value,
    ) -> Result<()> {
        if Kind != "RecipeFamilies" {
            return self.CheckSelections(Kind, Body).await;
        }
        self.CheckSelections("Recipes", &mut Body["Root"]).await?;
        for (Member, mut Effective) in FamilyRecipes(Body)? {
            self.CheckSelections("Recipes", &mut Effective)
                .await
                .map_err(|E| E.Param("Recipe", Member.clone()))?;
            if let Some((_, Branch)) = Member.split_once('@') {
                for Path in ReferencePaths("Recipes", &Effective, "Prompts") {
                    let Tag = format!("{Path}/language");
                    if let Some(Language) = Body["Branches"][Branch]
                        .pointer_mut(&Tag)
                        .filter(|V| !V.is_null())
                    {
                        *Language = Effective
                            .pointer(&Tag)
                            .expect("validated branch language")
                            .clone();
                    }
                }
            }
        }
        Ok(())
    }
}
