//! Session settings through the Host: the controls a Session's model or Route
//! offers, the settings a client reads and replaces, and their application to
//! the Run that starts under them.
use crate::*;
use ArmillaryProtocol::{
    BackendInstance, GatewayFrozenTarget, ModelBinding, ModelControlContract, SessionSettings,
    SessionSettingsUpdate, SessionSettingsView, SessionSnapshot,
};
use ArmillaryServerPorts::ModelControls::{self, ControlValues};
use std::collections::BTreeMap;

/// The most characters Session instructions hold.
const InstructionsCharacters: usize = 16_000;

impl ConfigurationService {
    /// One candidate's controls: the standard controls of its driver's
    /// parameter catalog and its Recipe's own controls.
    fn CandidateControls(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> BTreeMap<String, ModelControlContract> {
        let Driver = Instance.Driver.as_str();
        if Driver == "Armillary"
            && let Ok(Contract) = serde_json::from_value::<ArmillaryProtocol::ModelContract>(
                Binding.Parameters["Contract"].clone(),
            )
        {
            return Contract.Controls;
        }
        let Catalog = self
            .Driver
            .Manifests()
            .into_iter()
            .find(|Manifest| Manifest.Id == Driver)
            .and_then(|Manifest| Manifest.ModelRecipes?.Catalog)
            .map(|Catalog| json!(Catalog));
        ModelControls::Candidate(
            ModelControls::Standard(
                Catalog.as_ref(),
                &Binding.ProviderModel,
                Binding.MaxOutputTokens,
            ),
            Binding
                .Recipe
                .as_ref()
                .and_then(|Recipe| Recipe.Controls.as_ref()),
        )
    }
    /// The controls a direct call to a Route may set: the union over its
    /// model candidates.
    pub(crate) fn RouteControls(
        &self,
        Route: &ArmillaryProtocol::GatewayRouteSnapshot,
    ) -> BTreeMap<String, ModelControlContract> {
        ModelControls::Offered(
            Route
                .Targets
                .iter()
                .filter_map(|Target| match Target {
                    GatewayFrozenTarget::Model(Target) => Some((
                        Target.Model.Binding.Id.clone(),
                        self.CandidateControls(&Target.Model.Instance, &Target.Model.Binding),
                    )),
                    GatewayFrozenTarget::Capability(_) => None,
                })
                .collect(),
            None,
        )
    }
    /// The controls a client may set for a Session's primary model: the union
    /// over its Route's model candidates, or its frozen model's, less pinned ones.
    pub(crate) fn OfferedControls(
        &self,
        Snapshot: &SessionSnapshot,
    ) -> BTreeMap<String, ModelControlContract> {
        let mut Controls = match ArmillaryServerPorts::Gateway::Selection::RouteFor(Snapshot) {
            Some(Route) => self.RouteControls(Route),
            None => ModelControls::Offered(
                vec![(
                    Snapshot.Binding.Id.clone(),
                    self.CandidateControls(&Snapshot.Instance, &Snapshot.Binding),
                )],
                None,
            ),
        };
        for Name in Snapshot
            .Recipe
            .PinnedControls
            .iter()
            .flatten()
            .map(|(Name, _)| Name)
        {
            Controls.remove(Name);
        }
        Controls
    }
    /// Admits values a client states for a Session's primary model.
    pub(crate) fn ValidateClientControls(
        &self,
        Snapshot: &SessionSnapshot,
        Values: &ControlValues,
    ) -> Result<()> {
        ModelControls::ValidateOffered(&self.OfferedControls(Snapshot), Values)
    }
    pub async fn SessionSettings(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<SessionSettingsView> {
        self.Identity.Reach(Caller, Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        Ok(SessionSettingsView {
            Settings: self.Store.SessionSettings(Session).await?,
            Controls: self.OfferedControls(&Snapshot),
        })
    }
    pub async fn PublishSessionSettings(
        &self,
        Caller: &Caller,
        Session: &str,
        Update: SessionSettingsUpdate,
    ) -> Result<SessionSettingsView> {
        self.Identity.Reach(Caller, Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        let Controls = self.OfferedControls(&Snapshot);
        ModelControls::ValidateOffered(&Controls, &Update.Controls)?;
        if Update
            .Instructions
            .as_ref()
            .is_some_and(|Text| Text.chars().count() > InstructionsCharacters)
        {
            return Err(Fault::New(
                "Settings.InstructionsLength",
                "Session instructions exceed their length limit",
            )
            .Param("Maximum", InstructionsCharacters));
        }
        let mut Update = Update;
        Update.Instructions = Update.Instructions.filter(|Text| !Text.trim().is_empty());
        Ok(SessionSettingsView {
            Settings: self.Store.PublishSessionSettings(Session, &Update).await?,
            Controls,
        })
    }
}

/// The control values a Run's settings add to the Session's creation values.
pub(crate) fn SessionControls(
    Created: Option<&ControlValues>,
    Settings: Option<&SessionSettings>,
) -> ControlValues {
    // Settings start from the creation controls, so a Run that recorded
    // settings carries every Session value.
    match Settings {
        Some(Settings) => Settings.Controls.clone(),
        None => Created.map_or_else(Default::default, Clone::clone),
    }
}

/// The heading of appended instructions, in the language they are written in.
fn Heading(Instructions: &str) -> &'static str {
    let Han = Instructions
        .chars()
        .any(|Character| ('\u{4e00}'..='\u{9fff}').contains(&Character));
    if Han {
        "会话补充说明"
    } else {
        "Session instructions"
    }
}

/// Applies a Run's Session instructions to the system prompt of its primary
/// model. `append` adds them as their own section; `replace` makes them the
/// whole system prompt.
pub(crate) fn ApplyInstructions(
    Snapshot: &mut SessionSnapshot,
    Settings: Option<&SessionSettings>,
) {
    let Some((Settings, Instructions)) =
        Settings.and_then(|Settings| Some((Settings, Settings.Instructions.as_deref()?)))
    else {
        return;
    };
    let Prompt = Snapshot.Prompts.entry("System".into()).or_insert_with(|| {
        ArmillaryServerPorts::Layers::Instruction(
            "Session",
            "Session",
            Settings.Revision,
            String::new(),
        )
        .Prompt
    });
    Prompt.Content = match Settings.InstructionsMode.as_str() {
        "Replace" => Instructions.to_owned(),
        _ if Prompt.Content.trim().is_empty() => {
            format!("## {}\n\n{Instructions}", Heading(Instructions))
        }
        _ => format!(
            "{}\n\n## {}\n\n{Instructions}",
            Prompt.Content.trim_end(),
            Heading(Instructions)
        ),
    };
    Prompt.Sha256 = ArmillaryServerPorts::Digest(Prompt.Content.as_bytes());
}
