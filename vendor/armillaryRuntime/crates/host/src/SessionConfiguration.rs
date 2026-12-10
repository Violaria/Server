//! Session settings through the Host: the controls a Session's model or Route
//! offers, the settings a client reads and replaces, and their application to
//! the Run that starts under them.
use crate::*;
use ArmillaryCore::ModelControls::{self, ControlValues};
use ArmillaryProtocol::{
    BackendInstance, GatewayFrozenTarget, ModelBinding, ModelControlContract, SessionSettings,
    SessionSettingsUpdate, SessionSettingsView, SessionSnapshot,
};
use std::collections::BTreeMap;

/// The most characters Session instructions hold.
const INSTRUCTIONS_CHARACTERS: usize = 16_000;

impl Host {
    /// One candidate's controls: the standard controls of its driver's
    /// parameter catalog and its Recipe's own controls.
    fn candidateControls(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> BTreeMap<String, ModelControlContract> {
        let driver = binding.driver.as_deref().unwrap_or(&instance.driver);
        let catalog = self
            .driver
            .manifests()
            .into_iter()
            .find(|manifest| manifest.id == driver)
            .and_then(|manifest| manifest.modelRecipes?.catalog)
            .map(|catalog| json!(catalog));
        ModelControls::candidate(
            ModelControls::standard(
                catalog.as_ref(),
                &binding.providerModel,
                binding.maxOutputTokens,
            ),
            binding
                .recipe
                .as_ref()
                .and_then(|recipe| recipe.controls.as_ref()),
        )
    }
    /// The controls a direct call to a Route may set: the union over its
    /// model candidates.
    pub(crate) fn routeControls(
        &self,
        route: &ArmillaryProtocol::GatewayRouteSnapshot,
    ) -> BTreeMap<String, ModelControlContract> {
        ModelControls::offered(
            route
                .targets
                .iter()
                .filter_map(|target| match target {
                    GatewayFrozenTarget::Model(target) => Some((
                        target.model.binding.id.clone(),
                        self.candidateControls(&target.model.instance, &target.model.binding),
                    )),
                    GatewayFrozenTarget::Capability(_) => None,
                })
                .collect(),
            None,
        )
    }
    /// The controls a client may set for a Session's primary model: the union
    /// over its Route's model candidates, or its frozen model's, less pinned ones.
    pub(crate) fn offeredControls(
        &self,
        snapshot: &SessionSnapshot,
    ) -> BTreeMap<String, ModelControlContract> {
        let mut controls = match ArmillaryCore::Gateway::Selection::routeFor(snapshot) {
            Some(route) => self.routeControls(route),
            None => ModelControls::offered(
                vec![(
                    snapshot.binding.id.clone(),
                    self.candidateControls(&snapshot.instance, &snapshot.binding),
                )],
                None,
            ),
        };
        for name in snapshot
            .recipe
            .pinnedControls
            .iter()
            .flatten()
            .map(|(name, _)| name)
        {
            controls.remove(name);
        }
        controls
    }
    /// Admits values a client states for a Session's primary model.
    pub(crate) fn validateClientControls(
        &self,
        snapshot: &SessionSnapshot,
        values: &ControlValues,
    ) -> Result<()> {
        ModelControls::validateOffered(&self.offeredControls(snapshot), values)
    }
    pub async fn sessionSettings(
        &self,
        caller: &Caller,
        session: &str,
    ) -> Result<SessionSettingsView> {
        self.reach(caller, session).await?;
        let snapshot = self.store.sessionSnapshot(session).await?;
        Ok(SessionSettingsView {
            settings: self.store.sessionSettings(session).await?,
            controls: self.offeredControls(&snapshot),
        })
    }
    pub async fn publishSessionSettings(
        &self,
        caller: &Caller,
        session: &str,
        update: SessionSettingsUpdate,
    ) -> Result<SessionSettingsView> {
        self.reach(caller, session).await?;
        let snapshot = self.store.sessionSnapshot(session).await?;
        let controls = self.offeredControls(&snapshot);
        ModelControls::validateOffered(&controls, &update.controls)?;
        if update
            .instructions
            .as_ref()
            .is_some_and(|text| text.chars().count() > INSTRUCTIONS_CHARACTERS)
        {
            return Err(Fault::new(
                "settings.instructionsLength",
                "Session instructions exceed their length limit",
            )
            .param("maximum", INSTRUCTIONS_CHARACTERS));
        }
        let mut update = update;
        update.instructions = update.instructions.filter(|text| !text.trim().is_empty());
        Ok(SessionSettingsView {
            settings: self.store.publishSessionSettings(session, &update).await?,
            controls,
        })
    }
}

/// The control values a Run's settings add to the Session's creation values.
pub(crate) fn sessionControls(
    created: Option<&ControlValues>,
    settings: Option<&SessionSettings>,
) -> ControlValues {
    // Settings start from the creation controls, so a Run that recorded
    // settings carries every Session value.
    match settings {
        Some(settings) => settings.controls.clone(),
        None => created.cloned().unwrap_or_default(),
    }
}

/// The heading of appended instructions, in the language they are written in.
fn heading(instructions: &str) -> &'static str {
    let han = instructions
        .chars()
        .any(|character| ('\u{4e00}'..='\u{9fff}').contains(&character));
    if han {
        "会话补充说明"
    } else {
        "Session instructions"
    }
}

/// Applies a Run's Session instructions to the system prompt of its primary
/// model. `append` adds them as their own section; `replace` makes them the
/// whole system prompt.
pub(crate) fn applyInstructions(
    snapshot: &mut SessionSnapshot,
    settings: Option<&SessionSettings>,
) {
    let Some((settings, instructions)) =
        settings.and_then(|settings| Some((settings, settings.instructions.as_deref()?)))
    else {
        return;
    };
    let Some(prompt) = snapshot.prompts.get_mut("system") else {
        return;
    };
    prompt.content = match settings.instructionsMode.as_str() {
        "replace" => instructions.to_owned(),
        _ if prompt.content.trim().is_empty() => {
            format!("## {}\n\n{instructions}", heading(instructions))
        }
        _ => format!(
            "{}\n\n## {}\n\n{instructions}",
            prompt.content.trim_end(),
            heading(instructions)
        ),
    };
    prompt.sha256 = ArmillaryCore::digest(prompt.content.as_bytes());
}
