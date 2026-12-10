//! Check exact selections before publishing a recipe, agent or selector.
use super::*;

use ArmillaryCore::Configuration::referencePaths;

impl Store {
    async fn checkSelections(&self, kind: &str, body: &mut Value) -> Result<()> {
        for path in referencePaths(kind, body, "prompts") {
            let purpose = path
                .trim_end_matches("/reference")
                .rsplit('/')
                .next()
                .expect("registered configuration path")
                .replace("~1", "/")
                .replace("~0", "~");
            let slot = body.pointer_mut(&path).expect("reference path");
            let reference: PromptRef = serde_json::from_value(slot.clone()).map_err(database)?;
            let prompt = self
                .promptDefinition(&reference)
                .await
                .map_err(|e| e.param("purpose", purpose.clone()))?;
            let (language, _) =
                ArmillaryCore::Prompts::select(&prompt, reference.language.as_deref())
                    .map_err(|e| e.param("purpose", purpose))?;
            if let Some(language) = language {
                slot["language"] = language.into();
            }
        }
        Ok(())
    }

    pub(super) async fn validatePromptSelections(
        &self,
        kind: &str,
        body: &mut Value,
    ) -> Result<()> {
        if kind != "recipeFamilies" {
            return self.checkSelections(kind, body).await;
        }
        self.checkSelections("recipes", &mut body["root"]).await?;
        for (member, mut effective) in familyRecipes(body)? {
            self.checkSelections("recipes", &mut effective)
                .await
                .map_err(|e| e.param("recipe", member.clone()))?;
            if let Some((_, branch)) = member.split_once('@') {
                for path in referencePaths("recipes", &effective, "prompts") {
                    let tag = format!("{path}/language");
                    if let Some(language) = body["branches"][branch]
                        .pointer_mut(&tag)
                        .filter(|v| !v.is_null())
                    {
                        *language = effective
                            .pointer(&tag)
                            .expect("validated branch language")
                            .clone();
                    }
                }
            }
        }
        Ok(())
    }
}
