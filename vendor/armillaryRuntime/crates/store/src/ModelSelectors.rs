use super::*;
use ArmillaryCore::ModelResults::Selectors;
pub(crate) mod Sampling;

/// Child and workflow sampling must use the same frozen route choice as dispatch.
pub(crate) async fn selected(
    transaction: &mut Transaction<'_, Sqlite>,
    original: &SessionSnapshot,
    owner: &GatewayCallOwner,
    selectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    let mut snapshot = original.clone();
    let invalid = || {
        Fault::new(
            "model.selector",
            "Sampling does not own its frozen model selection",
        )
    };
    if let Some(route) = ArmillaryCore::Gateway::Selection::routeFor(original) {
        let selection =
            crate::GatewayAccounting::Selection::load(transaction, selectionId.ok_or_else(invalid)?)
                .await?;
        if selection.intent.owner != *owner || selection.intent.route != *route {
            return Err(invalid());
        }
        let choice = selection.choice.as_ref().ok_or_else(invalid)?;
        let target = route
            .targets
            .iter()
            .find(|target| {
                ArmillaryCore::Gateway::Snapshot::targetIdentity(target) == choice.target
            })
            .ok_or_else(invalid)?;
        let GatewayFrozenTarget::Model(target) = target else {
            return Err(invalid());
        };
        snapshot.binding = target.model.binding.clone();
        snapshot.instance = target.model.instance.clone();
    } else if selectionId.is_some() {
        return Err(invalid());
    }
    Ok(snapshot)
}
/// The snapshot a summary sampling runs on: the frozen summary Route's chosen target when
/// the selection was made on that Route, otherwise the ordinary selection.
pub(crate) async fn selectedSummary(
    transaction: &mut Transaction<'_, Sqlite>,
    original: &SessionSnapshot,
    owner: &GatewayCallOwner,
    selectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    if let (Some(route), Some(id)) = (&original.summaryRoute, selectionId) {
        let selection = crate::GatewayAccounting::Selection::load(transaction, id).await?;
        if selection.intent.route == *route {
            let invalid = || {
                Fault::new(
                    "compaction.selection",
                    "Summary does not own its frozen model selection",
                )
            };
            if selection.intent.owner != *owner {
                return Err(invalid());
            }
            let choice = selection.choice.as_ref().ok_or_else(invalid)?;
            let Some(GatewayFrozenTarget::Model(target)) = route.targets.iter().find(|target| {
                ArmillaryCore::Gateway::Snapshot::targetIdentity(target) == choice.target
            }) else {
                return Err(invalid());
            };
            let mut snapshot = original.clone();
            snapshot.binding = target.model.binding.clone();
            snapshot.instance = target.model.instance.clone();
            return Ok(snapshot);
        }
    }
    selected(transaction, original, owner, selectionId).await
}
impl Store {
    /// Pin after route closure resolution, before the Session is persisted. Every
    /// dependency is an exact immutable revision; this performs no inference.
    pub async fn pinModelSelectors(
        &self,
        snapshot: &mut SessionSnapshot,
        values: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut frozen = BTreeMap::new();
        for (key, source) in Selectors::sources(snapshot)? {
            let Some(ModelCandidateSelection::Model(policy)) = source
                .recipe
                .as_ref()
                .and_then(|recipe| recipe.candidateSelection.as_ref())
            else {
                continue;
            };
            let binding: ModelBinding = self.typedConfig("bindings", &policy.binding).await?;
            let instance: BackendInstance = ArmillaryCore::Configuration::bindingInstance(
                self.typedConfig("instances", &binding.instance).await?,
                binding.driver.as_ref(),
            );
            frozen.insert(
                key,
                ModelSelectorSnapshot {
                    sourceBinding: VersionRef {
                        id: source.id.clone(),
                        revision: source.revision,
                    },
                    model: ResolvedModel { binding, instance },
                    prompt: self
                        .resolvePrompt(&policy.prompt, values, "candidateSelection")
                        .await?,
                },
            );
        }
        snapshot.modelSelectors = (!frozen.is_empty()).then_some(frozen);
        Selectors::validate(snapshot)
    }
}
