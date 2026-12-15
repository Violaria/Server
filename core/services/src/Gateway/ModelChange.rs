use super::*;
use ArmillaryServerPorts::Gateway::Dispatch::ModelDispatch;
use ArmillaryStore::ModelChangePlan;

impl GatewayService {
    pub(super) async fn ChangeModel(
        &self,
        Caller: &Caller,
        mut Request: GatewayModelChange,
    ) -> Result<GatewayModelChangeResult> {
        let Confirm = Request.Confirm.take();
        let Source = Request.Source.Id.clone();
        let Plan = self.Store.PlanModelChange(Request).await?;
        let Target = &Plan.Preview().Target;
        self.Configuration
            .ValidateConfiguration("Bindings", &json!(Target))
            .await?;
        let Info = self.Driver.DriverInfo(&Plan.Instance().Driver)?;
        for Route in Plan.Routes() {
            ArmillaryGateway::RouteAdmission::CheckModelRequirements(
                Target,
                &Route.Requirements,
                &Info,
            )
            .map_err(|Error| Error.Param("Route", Route.Id.clone()))?;
        }
        for Recipe in Plan.Recipes() {
            self.CheckRecipeChange(&Plan, &Source, Recipe)
                .await
                .map_err(|Error| Error.Param("Recipe", Recipe.Id.clone()))?;
        }
        match Confirm {
            Some(Digest) => {
                self.Store
                    .ApplyModelChange(Plan, &Digest, Caller.PrincipalId())
                    .await
            }
            None => Ok(Plan.Preview().clone()),
        }
    }

    async fn CheckRecipeChange(
        &self,
        Plan: &ModelChangePlan,
        Source: &str,
        Recipe: &AgentRecipe,
    ) -> Result<()> {
        let Target = &Plan.Preview().Target;
        let Selected = |Id: &str| Plan.Routes().any(|Route| Route.Id == Id);
        let Offered = crate::RecipeCatalog::OfferedRoutes(Recipe);
        if Offered.iter().any(|Id| Selected(Id))
            && let Some(Pinned) = &Recipe.PinnedControls
        {
            let Controls = Target.Recipe.as_ref().and_then(|R| R.Controls.as_ref());
            ArmillaryServerPorts::ModelControls::ValidateValues(Controls, Pinned)?;
        }
        for Mapping in Recipe.ModelRoutes.iter().flatten() {
            if (Mapping.ModelBinding.Id == Source && Selected(&Mapping.Route.Id))
                || (Mapping.ModelBinding.Id == Target.Id
                    && Selected(&Recipe.ModelRoute.Id)
                    && Mapping.Route != Recipe.ModelRoute)
            {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "An explicit recipe binding would conflict with the changed route",
                )
                .Param("Binding", Mapping.ModelBinding.Id.clone())
                .Param("Route", Mapping.Route.Id.clone()));
            }
        }
        if let Some(Policy) = &Recipe.Compaction
            && Policy.Chunked.is_none()
            && Policy
                .SummaryRoute
                .as_ref()
                .is_some_and(|Route| Selected(&Route.Id))
        {
            let Required = Policy
                .MaxSummaryTokens
                .saturating_add(self.Configuration.SummaryPromptTokens(Recipe).await?);
            if Required > Target.ContextTokens {
                return Err(Fault::New(
                    "Compaction.SummaryWindow",
                    "The target cannot hold the summary and its prompt",
                )
                .Param("Binding", Target.Id.clone())
                .Param("RequiredTokens", Required));
            }
        }
        Ok(())
    }
}
