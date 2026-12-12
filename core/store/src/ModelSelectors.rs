use super::*;
use ArmillaryServerPorts::ModelResults::Selectors;
pub(crate) mod Sampling;

/// Child and workflow sampling must use the same frozen route choice as dispatch.
pub(crate) async fn Selected(
    Transaction: &mut Transaction<'_, Sqlite>,
    Original: &SessionSnapshot,
    Owner: &GatewayCallOwner,
    SelectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    let mut Snapshot = Original.clone();
    let Invalid = || {
        Fault::New(
            "Model.Selector",
            "Sampling does not own its frozen model selection",
        )
    };
    if let Some(Route) = ArmillaryServerPorts::Gateway::Selection::RouteFor(Original) {
        let Selection = crate::GatewayAccounting::Selection::Load(
            Transaction,
            SelectionId.ok_or_else(Invalid)?,
        )
        .await?;
        if Selection.Intent.Owner != *Owner || Selection.Intent.Route != *Route {
            return Err(Invalid());
        }
        let Choice = Selection.Choice.as_ref().ok_or_else(Invalid)?;
        let Target = Route
            .Targets
            .iter()
            .find(|Target| {
                ArmillaryServerPorts::Gateway::Snapshot::TargetIdentity(Target) == Choice.Target
            })
            .ok_or_else(Invalid)?;
        let GatewayFrozenTarget::Model(Target) = Target else {
            return Err(Invalid());
        };
        Snapshot.Binding = Target.Model.Binding.clone();
        Snapshot.Instance = Target.Model.Instance.clone();
    } else if SelectionId.is_some() {
        return Err(Invalid());
    }
    Ok(Snapshot)
}
/// The snapshot a summary sampling runs on: the frozen summary Route's chosen target when
/// the selection was made on that Route, otherwise the ordinary selection.
pub(crate) async fn SelectedSummary(
    Transaction: &mut Transaction<'_, Sqlite>,
    Original: &SessionSnapshot,
    Owner: &GatewayCallOwner,
    SelectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    if let (Some(Route), Some(Id)) = (&Original.SummaryRoute, SelectionId) {
        let Selection = crate::GatewayAccounting::Selection::Load(Transaction, Id).await?;
        if Selection.Intent.Route == *Route {
            let Invalid = || {
                Fault::New(
                    "Compaction.Selection",
                    "Summary does not own its frozen model selection",
                )
            };
            if Selection.Intent.Owner != *Owner {
                return Err(Invalid());
            }
            let Choice = Selection.Choice.as_ref().ok_or_else(Invalid)?;
            let Some(GatewayFrozenTarget::Model(Target)) = Route.Targets.iter().find(|Target| {
                ArmillaryServerPorts::Gateway::Snapshot::TargetIdentity(Target) == Choice.Target
            }) else {
                return Err(Invalid());
            };
            let mut Snapshot = Original.clone();
            Snapshot.Binding = Target.Model.Binding.clone();
            Snapshot.Instance = Target.Model.Instance.clone();
            return Ok(Snapshot);
        }
    }
    Selected(Transaction, Original, Owner, SelectionId).await
}
impl Store {
    /// Pin after route closure resolution, before the Session is persisted. Every
    /// dependency is an exact immutable revision; this performs no inference.
    pub async fn PinModelSelectors(
        &self,
        Snapshot: &mut SessionSnapshot,
        Values: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut Frozen = BTreeMap::new();
        for (Key, Source) in Selectors::Sources(Snapshot)? {
            let Some(ModelCandidateSelection::Model(Policy)) = Source
                .Recipe
                .as_ref()
                .and_then(|Recipe| Recipe.CandidateSelection.as_ref())
            else {
                continue;
            };
            let Binding: ModelBinding = self.TypedConfig("Bindings", &Policy.Binding).await?;
            let Instance: BackendInstance = ArmillaryServerPorts::Configuration::BindingInstance(
                self.TypedConfig("Instances", &Binding.Instance).await?,
                None,
            );
            Frozen.insert(
                Key,
                ModelSelectorSnapshot {
                    SourceBinding: VersionRef {
                        Id: Source.Id.clone(),
                        Revision: Source.Revision,
                    },
                    Model: ResolvedModel { Binding, Instance },
                    Prompt: self
                        .ResolvePrompt(&Policy.Prompt, Values, "CandidateSelection")
                        .await?,
                },
            );
        }
        Snapshot.ModelSelectors = (!Frozen.is_empty()).then_some(Frozen);
        Selectors::Validate(Snapshot)
    }
}
