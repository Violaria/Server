//! Publish binding, routing and pricing revisions as one model change.
use super::*;
mod Pricing;
use ArmillaryServerPorts::Gateway::{CostQuotas, Ledger::CostBound, PriceBook};
use std::collections::BTreeSet;

pub struct ModelChangePlan {
    Request: GatewayModelChange,
    At: u64,
    Routes: Vec<GatewayRouteConfig>,
    Instance: BackendInstance,
    Recipes: Vec<AgentRecipe>,
    Preview: GatewayModelChangeResult,
    WithdrawSource: bool,
}

fn Conflict() -> Fault {
    Fault::New(
        "Gateway.RevisionConflict",
        "Model change requires a fresh preview",
    )
}

async fn Binding(Tx: &mut Transaction<'_, Sqlite>, Id: &str) -> Result<ModelBinding> {
    serde_json::from_value(Live(Tx, "Bindings", &ConfigRef { Id: Id.into() }).await?)
        .map_err(Database)
}

async fn TargetBinding(
    Tx: &mut Transaction<'_, Sqlite>,
    Request: &GatewayModelChange,
    Source: &ModelBinding,
) -> Result<ModelBinding> {
    if Source.Revision != Request.Source.Revision
        || (Source.Id == Request.Target && Request.ProviderModel.is_none())
    {
        return Err(Conflict());
    }
    let Some(Model) = &Request.ProviderModel else {
        return Binding(Tx, &Request.Target).await;
    };
    if Model == &Source.ProviderModel
        || Request.Target.trim().is_empty()
        || Request.Target.len() > crate::Limits::ConfigurationIdBytes
    {
        return Err(Invalid("Choose a different model and a valid binding name"));
    }
    let Revision = match ConfigurationRemoval::Newest(Tx, "Bindings", &Request.Target).await? {
        Some(_) if Source.Id == Request.Target => Source.Revision + 1,
        Some(Last) if ConfigurationRemoval::Deleted(Tx, "Bindings", &Request.Target).await? => {
            Last as u64 + 1
        }
        Some(_) => return Err(Conflict()),
        None => 1,
    };
    Ok(ModelBinding {
        Id: Request.Target.clone(),
        Revision,
        ProviderModel: Model.clone(),
        ..Source.clone()
    })
}

async fn Routes(
    Tx: &mut Transaction<'_, Sqlite>,
    Request: &GatewayModelChange,
) -> Result<Vec<GatewayRouteConfig>> {
    let mut Seen = BTreeSet::new();
    let mut Next = Vec::new();
    for Selected in &Request.Routes {
        let GatewayConfiguration::Routes(mut Entry) =
            Latest(Tx, Kinds::Routes, &Selected.Id).await?
        else {
            return Err(Invalid("Expected a route"));
        };
        let Route = &mut Entry.Value;
        if Route.Revision != Selected.Revision || !Seen.insert(&Selected.Id) {
            return Err(Conflict());
        }
        let mut Found = false;
        for Candidate in &mut Route.Candidates {
            let GatewayTargetRef::Model(Model) = &mut Candidate.Target else {
                continue;
            };
            if Model.Reference.Id == Request.Target && Request.Target != Request.Source.Id {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "The route already contains the target binding",
                )
                .Param("Route", Route.Id.clone()));
            }
            if Model.Reference.Id == Request.Source.Id {
                Model.Reference.Id.clone_from(&Request.Target);
                Found = true;
            }
        }
        if !Found {
            return Err(Conflict());
        }
        Route.Revision += 1;
        let Configuration = GatewayConfiguration::Routes(Entry.clone());
        ValidateConfiguration(&Configuration)?;
        if Encode(&Configuration)?.len() > crate::Limits::GatewayConfigurationBytes {
            return Err(Invalid("Route exceeds the configuration limit"));
        }
        Next.push(Entry);
    }
    Ok(Next)
}

async fn Impact(
    Tx: &mut Transaction<'_, Sqlite>,
    Request: &GatewayModelChange,
) -> Result<(Vec<GatewayModelChangeImpact>, Vec<AgentRecipe>)> {
    use ArmillaryServerPorts::Configuration::Names;
    let mut Items = Vec::new();
    let mut Recipes = Vec::new();
    let mut Agents = BTreeSet::new();
    let mut Workflows = BTreeSet::new();
    let Query = format!(
        "SELECT c.Kind,c.Id,c.Revision,c.Body FROM Configs c
        LEFT JOIN RecipeMembers m ON c.Kind='Recipes' AND m.Id=c.Id
        WHERE c.Kind IN ('Agents','Recipes','Workflows') AND COALESCE(m.Active,1)=1
        AND NOT {} AND c.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind=c.Kind AND Id=c.Id)
        UNION ALL SELECT h.Kind,h.Id,h.Revision,v.Body FROM GatewayConfigHeads h
        JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind='Consumers'
        ORDER BY 1,2",
        ConfigurationRemoval::DeletedCondition
    );
    let Rows: Vec<(String, String, i64, String)> = sqlx::query_as(&Query)
        .fetch_all(&mut **Tx)
        .await
        .map_err(Database)?;
    for (Kind, Id, Revision, Body) in Rows {
        let Body: Value = Decode(&Body)?;
        let Direct = Request
            .Routes
            .iter()
            .any(|R| Names(&Kind, &Body, Kinds::Routes, &R.Id));
        let Affected = match Kind.as_str() {
            "Agents" if Direct => Agents.insert(Id.clone()),
            "Recipes" => {
                let Recipe: AgentRecipe = serde_json::from_value(Body).map_err(Database)?;
                let Offered = Recipe.ModelSelection.as_ref().is_some_and(|Selection| {
                    Request
                        .Routes
                        .iter()
                        .any(|R| Selection.Routes.contains(&R.Id))
                });
                let ViaAgent = Recipe
                    .Agents
                    .as_ref()
                    .is_some_and(|Policy| Policy.Bindings.values().any(|A| Agents.contains(&A.Id)));
                if Direct || Offered || ViaAgent {
                    Workflows.extend(
                        Recipe
                            .WorkflowBindings
                            .iter()
                            .flat_map(|Map| Map.values().map(|W| W.Id.clone())),
                    );
                    Recipes.push(Recipe);
                }
                Direct || Offered || ViaAgent
            }
            "Workflows" => Workflows.contains(&Id),
            _ => Direct,
        };
        if Affected {
            Items.push(GatewayModelChangeImpact {
                Kind,
                Reference: VersionRef {
                    Id,
                    Revision: Revision as u64,
                },
            });
        }
    }
    Ok((Items, Recipes))
}

/// A single Session cannot assign the same binding to two different
/// routes. Reuse Session resolution's mapping rule with the proposed heads.
async fn CheckAgentRoutes(
    Tx: &mut Transaction<'_, Sqlite>,
    Routes: &[GatewayRouteConfig],
    Recipe: &AgentRecipe,
) -> Result<()> {
    let Some(Agents) = &Recipe.Agents else {
        return Ok(());
    };
    let mut References = vec![Recipe.ModelRoute.clone()];
    for Agent in Agents.Bindings.values() {
        let Definition: AgentDefinition =
            serde_json::from_value(Live(Tx, "Agents", Agent).await?).map_err(Database)?;
        References.push(Definition.ModelRoute);
    }
    let mut Check = Recipe.clone();
    for Reference in References {
        let Current;
        let Route = if let Some(Next) = Routes.iter().find(|Entry| Entry.Value.Id == Reference.Id) {
            &Next.Value
        } else {
            let GatewayConfiguration::Routes(Entry) =
                Latest(Tx, Kinds::Routes, &Reference.Id).await?
            else {
                return Err(Invalid("Expected a route"));
            };
            Current = Entry.Value;
            &Current
        };
        let Binding = Configs::FirstModel(Route).ok_or_else(|| Invalid("Route has no model"))?;
        Configs::MapAgentRoute(&mut Check, &Binding, &Reference)?;
    }
    Ok(())
}

/// These groups apply to every new call, even without a known principal or workspace.
async fn RequiredQuotas(
    Tx: &mut Transaction<'_, Sqlite>,
    Policy: &GatewayInstancePolicy,
) -> Result<Vec<GatewayQuotaGroup>> {
    let mut Ids: BTreeSet<String> = sqlx::query_scalar::<_, String>(
        "SELECT h.Id FROM GatewayConfigHeads h
        JOIN GatewayConfigVersions v USING(Kind,Id,Revision)
        WHERE h.Kind=? AND json_extract(v.Body,'$.Value.Scope.Kind')='Host'",
    )
    .bind(Kinds::Quotas)
    .fetch_all(&mut **Tx)
    .await
    .map_err(Database)?
    .into_iter()
    .collect();
    if let Some(Group) = &Policy.QuotaGroup {
        Ids.insert(Group.Id.clone());
    }
    let mut Groups = Vec::new();
    for Id in Ids {
        Groups.push(GatewayAccounting::Quota::Group(Tx, &Id).await?);
    }
    Ok(Groups)
}

async fn CheckCosts(
    Tx: &mut Transaction<'_, Sqlite>,
    At: u64,
    Target: &ModelBinding,
    Prices: &[GatewayPrice],
    Plan: Option<&GatewayPricePlan>,
    Driver: &str,
    Groups: &[GatewayQuotaGroup],
) -> Result<()> {
    let Bound = CostBound {
        InputTokens: Target.ContextTokens,
        OutputTokens: Target.MaxOutputTokens,
        ..Default::default()
    };
    for Limit in Groups
        .iter()
        .flat_map(|Group| &Group.Limits)
        .filter(|L| CostQuotas::IsCostLimit(L))
    {
        let Maximum = PriceBook::Ceiling(Prices, Plan, Driver, &Bound)?;
        GatewayAccounting::Billing::LimitBound(Tx, &Maximum, Plan, &Bound, Limit, At).await?;
    }
    Ok(())
}

async fn Prepare(
    Tx: &mut Transaction<'_, Sqlite>,
    mut Request: GatewayModelChange,
) -> Result<ModelChangePlan> {
    Request.Confirm = None;
    let Source = Binding(Tx, &Request.Source.Id).await?;
    let mut Target = TargetBinding(Tx, &Request, &Source).await?;
    let Instance: BackendInstance =
        serde_json::from_value(Live(Tx, "Instances", &Target.Instance).await?).map_err(Database)?;
    let Origin = Live(Tx, "Instances", &Source.Instance).await?;
    let Reference = VersionRef {
        Id: Instance.Id.clone(),
        Revision: Instance.Revision,
    };
    let Health = GatewayAccounting::InstanceHealth(Tx, &Instance.Id).await?;
    let Probe = Health
        .ProbedModels
        .filter(|P| P.InstanceRevision == Instance.Revision);
    let Listed = Probe
        .as_ref()
        .is_some_and(|P| P.Models.contains(&Target.ProviderModel));
    if Request.ProviderModel.is_some() && !Listed {
        return Err(Invalid("The instance has not listed this model"));
    }
    let Details = Probe
        .as_ref()
        .and_then(|P| P.Details.as_ref()?.get(&Target.ProviderModel));
    let Support = Probe
        .as_ref()
        .and_then(|P| P.Capabilities.as_ref()?.get(&Target.ProviderModel));
    if Instance.Driver == "Armillary" && Request.ProviderModel.is_some() {
        let Contract = Details
            .and_then(|M| M.Contract.as_ref())
            .ok_or_else(|| Invalid("Probe the remote model before replacing a binding"))?;
        Target.Parameters = json!({"Contract":Contract});
        Target.ContextTokens = Contract.ContextTokens;
        Target.MaxOutputTokens = Contract.MaxOutputTokens;
        Target.Capabilities = Contract.Capabilities.clone();
    }
    if let Some(Model) = Details {
        let Context = match Model.ContextTokens {
            Some(Explicit) => Explicit,
            // Unspecified model limits come from the target.
            None => Target.ContextTokens,
        };
        let Output = match Model.MaxOutputTokens {
            Some(Explicit) => Explicit,
            // Unspecified model limits come from the target.
            None => Target.MaxOutputTokens,
        };
        if Request.ProviderModel.is_some() {
            Target.ContextTokens = Target.ContextTokens.min(Context);
            Target.MaxOutputTokens = Target.MaxOutputTokens.min(Output).min(Target.ContextTokens);
        }
        if Target
            .Capabilities
            .iter()
            .any(|C| !Model.Capabilities.contains(C))
            || Target.ContextTokens > Context
            || Target.MaxOutputTokens > Output
        {
            return Err(Fault::New(
                "Binding.Capability",
                "Binding exceeds the model's reported capabilities or limits",
            ));
        }
    }
    let Policy = GatewayAccounting::CurrentInstancePolicy(Tx, &Reference)
        .await?
        .ok_or_else(|| {
            Fault::New(
                "Gateway.InstanceUnclassified",
                "Routed instances require an explicit instance policy",
            )
        })?;
    if !Policy.Enabled {
        return Err(Invalid("Target instance is disabled"));
    }
    let Quota = RequiredQuotas(Tx, &Policy).await?;
    let At = chrono::Utc::now().timestamp_millis();
    let SourcePrices = if Request.PriceChanges.is_some() {
        Some(
            GatewayAccounting::ModelPrices(
                Tx,
                &Source.Instance.Id,
                Some(&Source.ProviderModel),
                At,
            )
            .await?,
        )
    } else {
        None
    };
    let Previous =
        GatewayAccounting::ModelPrices(Tx, &Instance.Id, Some(&Target.ProviderModel), At).await?;
    let Changes = Request.PriceChanges.as_ref().map_or(&[][..], Vec::as_slice);
    if !Changes.is_empty()
        && Target.Instance == Source.Instance
        && Target.ProviderModel == Source.ProviderModel
    {
        return Err(Invalid("Cannot reprice the source model"));
    }
    let Prices = Pricing::Overlay(Tx, &Target, &Previous, Changes, At).await?;
    let Model = Some(Target.ProviderModel.as_str());
    let mut Candidates =
        GatewayAccounting::PriceCandidates(Tx, &Instance.Id, Some(&Instance.Driver), Model, At)
            .await?;
    Candidates.retain(|P| !Changes.iter().any(|Next| Next.Id == P.Id));
    Candidates.extend_from_slice(Changes);
    let (Pinned, mut Plan) =
        PriceBook::Freeze(&Instance.Driver, Model, At as u64, Candidates, None)?;
    GatewayAccounting::Billing::Pin(
        Tx,
        &VersionRef {
            Id: Instance.Id.clone(),
            Revision: Instance.Revision,
        },
        &mut Plan,
    )
    .await?;
    let CostIssue = CheckCosts(
        Tx,
        At as u64,
        &Target,
        &Pinned,
        Plan.as_ref(),
        &Instance.Driver,
        &Quota,
    )
    .await
    .err()
    .map(|Error| Error.Code);
    let Routes = Routes(Tx, &Request).await?;
    let Remaining: Vec<_> = ConfigurationRemoval::CurrentReferences(Tx, "Bindings", &Source.Id)
        .await?
        .into_iter()
        .filter(|(Kind, Id)| Kind != Kinds::Routes || !Request.Routes.iter().any(|R| &R.Id == Id))
        .collect();
    let InPlace = Target.Id == Source.Id;
    if InPlace && !Remaining.is_empty() {
        if Remaining.iter().any(|(Kind, _)| Kind == Kinds::Routes) {
            return Err(Conflict());
        }
        return Err(Fault::New(
            "Config.InUse",
            "An in-place change would affect other configurations",
        )
        .Param("Binding", Source.Id.clone()));
    }
    let (Impact, Recipes) = Impact(Tx, &Request).await?;
    for Recipe in &Recipes {
        CheckAgentRoutes(Tx, &Routes, Recipe)
            .await
            .map_err(|Error| Error.Param("Recipe", Recipe.Id.clone()))?;
    }
    let mut Policies = BTreeMap::new();
    for Route in &Routes {
        let Id = &Route.Value.Policy.Id;
        if !Policies.contains_key(Id) {
            let Entry = Latest(Tx, Kinds::Policies, Id).await?;
            Policies.insert(Id, ConfigurationIdentity(&Entry).2);
        }
    }
    let Digest = ArmillaryServerPorts::StableJson::Digest(&json!([
        Request,
        Source,
        Origin["Revision"],
        Target,
        Reference,
        Routes,
        Policies,
        Policy,
        Quota,
        SourcePrices,
        Previous,
        Pinned,
        Plan,
        Prices,
        Listed,
        Details,
        Support,
        Remaining,
        Impact
    ]));
    let Preview = GatewayModelChangeResult {
        Target,
        Impact,
        SourcePrices,
        Prices,
        Digest,
        Applied: false,
        CostIssue,
    };
    ValidateDocument("GatewayModelChangeResult", &json!(Preview)).map_err(Invalid)?;
    Ok(ModelChangePlan {
        At: At as u64,
        Request,
        Routes,
        Instance,
        Recipes,
        Preview,
        WithdrawSource: !InPlace && Remaining.is_empty(),
    })
}

impl ModelChangePlan {
    pub fn Preview(&self) -> &GatewayModelChangeResult {
        &self.Preview
    }
    pub fn Routes(&self) -> impl Iterator<Item = &GatewayRoute> {
        self.Routes.iter().map(|Entry| &Entry.Value)
    }
    pub fn Instance(&self) -> &BackendInstance {
        &self.Instance
    }
    pub fn Recipes(&self) -> &[AgentRecipe] {
        &self.Recipes
    }
}

impl Store {
    pub async fn PlanModelChange(&self, Request: GatewayModelChange) -> Result<ModelChangePlan> {
        ValidateDocument("GatewayModelChange", &json!(Request)).map_err(Invalid)?;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Prepare(&mut Tx, Request).await
    }

    /// The service validated a read snapshot. Compare it again under the write
    /// lock, including the latest probe, prices and newly affected dependents.
    pub async fn ApplyModelChange(
        &self,
        Plan: ModelChangePlan,
        Confirm: &str,
        Actor: Option<&str>,
    ) -> Result<GatewayModelChangeResult> {
        if Plan.Preview.Digest != Confirm {
            return Err(Conflict());
        }
        let mut Tx = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Current = Prepare(&mut Tx, Plan.Request).await?;
        let mut Result = Current.Preview;
        if Result.Digest != Confirm {
            return Err(Conflict());
        }
        if let Some(Code) = &Result.CostIssue {
            return Err(Fault::New(
                Code,
                "The cost quota cannot be evaluated for this model",
            ));
        }
        if Current.Request.ProviderModel.is_some() {
            let Target = &Result.Target;
            Configs::AppendConfig(
                &mut Tx,
                "Bindings",
                &Target.Id,
                Target.Revision,
                &json!(Target),
            )
            .await?;
        }
        if let Some(Changes) = Current.Request.PriceChanges {
            for Price in &mut Result.Prices {
                if Changes.iter().any(|Draft| Draft.Id == Price.Id) {
                    Price.EffectiveFromUnixMs = Current.At;
                }
            }
            Pricing::Publish(&mut Tx, Changes, Current.At).await?;
        }
        for Route in Current.Routes {
            AppendVersion(&mut Tx, &GatewayConfiguration::Routes(Route)).await?;
        }
        if Current.WithdrawSource {
            ConfigurationRemoval::WithdrawBinding(&mut Tx, &Current.Request.Source, Actor).await?;
        }
        Tx.Commit().await.map_err(Database)?;
        Result.Applied = true;
        Ok(Result)
    }
}
