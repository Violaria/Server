//! What a Recipe lets its Sessions do with the devices of their principal.
use crate::*;
use ArmillaryProtocol::{AgentRecipe, DeviceAbility, DeviceView, RecipeDeviceGrant};

/// Omitted grants allow the original device abilities only. Phones always
/// require an explicit grant on a specific binding.
pub(crate) struct DeviceGrants<'a>(
    Option<&'a [RecipeDeviceGrant]>,
    Option<&'a [ArmillaryProtocol::PhoneResourceGrant]>,
);
impl<'a> DeviceGrants<'a> {
    pub(crate) fn Of(Recipe: &'a AgentRecipe) -> Self {
        Self(Recipe.Devices.as_deref(), Recipe.Phones.as_deref())
    }
    fn Entries(&self, Device: &str) -> impl Iterator<Item = &RecipeDeviceGrant> {
        self.0
            .into_iter()
            .flatten()
            .filter(move |Grant| Grant.Device == "*" || Grant.Device == Device)
    }
    /// Whether the Sessions see the device at all.
    pub(crate) fn Sees(&self, Device: &str) -> bool {
        self.0.is_none() || self.Entries(Device).next().is_some()
    }
    pub(crate) fn Allows(&self, Device: &str, Ability: &DeviceAbility) -> bool {
        self.0.is_none()
            || self
                .Entries(Device)
                .any(|Grant| Grant.Abilities.contains(Ability))
    }
    pub(crate) fn Require(&self, View: &DeviceView, Ability: DeviceAbility) -> Result<()> {
        if self.Allows(&View.Id, &Ability) {
            return Ok(());
        }
        Err(Fault::New(
            "Device.NotGranted",
            "The Session's Recipe does not grant this use of the device",
        )
        .Param("Device", format!("#{} {}", View.Number, View.Name))
        .Param("Ability", format!("{Ability:?}")))
    }
}

impl DeviceGrants<'_> {
    /// A computer's screens need a grant that names the computer. Neither
    /// omitted grants nor the entry for every device include them.
    pub(crate) fn NamesScreen(&self, Computer: &str, Ability: &DeviceAbility) -> bool {
        self.0.into_iter().flatten().any(|Grant| {
            Grant.Device == Computer
                && Grant.Abilities.contains(&DeviceAbility::Watch)
                && Grant.Abilities.contains(Ability)
        })
    }
    pub(crate) fn HasPhones(&self) -> bool {
        match self.1 {
            Some(Phones) => !Phones.is_empty(),
            None => self
                .0
                .is_some_and(|Grants| Grants.iter().any(|G| G.Device != "*" && G.Phones.is_some())),
        }
    }

    fn AllowsPhone(
        &self,
        R: &ArmillaryProtocol::PhoneResource,
        Package: &str,
        Action: &ArmillaryProtocol::PhoneAction,
    ) -> bool {
        let Allows = |App: &ArmillaryProtocol::PhoneApplication| {
            App.Package == Package && App.Actions.contains(Action)
        };
        if let Some(Grants) = self.1 {
            return Grants.iter().any(|G| {
                G.PhoneId == R.Phone.PhoneId
                    && G.BindingRevision == R.BindingRevision
                    && G.Applications.iter().any(Allows)
            });
        }
        R.Legacy
            && R.BindingRevision == 1
            && self
                .0
                .into_iter()
                .flatten()
                .filter(|G| G.Device != "*" && G.Device == R.Device)
                .filter_map(|G| G.Phones.as_deref())
                .flatten()
                .any(|G| G.PhoneId == R.Phone.PhoneId && G.Applications.iter().any(Allows))
    }

    pub(crate) fn Phone(
        &self,
        R: &ArmillaryProtocol::PhoneResource,
        Live: &DeviceGrants<'_>,
    ) -> Option<ArmillaryProtocol::PhoneView> {
        if R.Binding != "Active"
            || R.Control == "Review"
            || matches!(R.Outcome.as_str(), "Pending" | "Unknown")
        {
            return None;
        }
        let mut View = R.Phone.clone();
        // A hold changes availability, not the set of applications this caller may see.
        if matches!(R.Control.as_str(), "Paused" | "Human" | "Local") {
            View.State = ArmillaryProtocol::PhoneState::Human;
        }
        View.Applications.retain_mut(|App| {
            App.Actions.retain(|Action| {
                self.AllowsPhone(R, &App.Package, Action)
                    && Live.AllowsPhone(R, &App.Package, Action)
            });
            !App.Actions.is_empty()
        });
        (!View.Applications.is_empty()).then_some(View)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use ArmillaryProtocol::{PhoneResource, PhoneResourceGrant};

    #[test]
    fn OnlyANamedComputerShowsItsScreens() {
        let Read = |Value| -> Vec<RecipeDeviceGrant> { serde_json::from_value(Value).unwrap() };
        let Grants = Read(json!([
            {"Device":"*","Abilities":["Commands","Watch","Operate"]},
            {"Device":"A","Abilities":["Watch"]},
            {"Device":"B","Abilities":["Watch","Operate"]},
            {"Device":"C","Abilities":["Operate"]}
        ]));
        let Named = DeviceGrants(Some(&Grants), None);
        for (Computer, Watch, Operate) in [
            ("A", true, false),
            ("B", true, true),
            ("C", false, false),
            ("D", false, false),
        ] {
            assert_eq!(Named.NamesScreen(Computer, &DeviceAbility::Watch), Watch);
            assert_eq!(
                Named.NamesScreen(Computer, &DeviceAbility::Operate),
                Operate
            );
        }
        assert!(!DeviceGrants(None, None).NamesScreen("A", &DeviceAbility::Watch));
    }

    #[test]
    fn PhoneConversionKeepsOriginalNodeAndNeverAddsDeviceAbilities() {
        let Id = "1".repeat(64);
        let Apps = json!([{"Package":"org.example.test","Actions":["Observe","Tap"]}]);
        let mut R:PhoneResource=serde_json::from_value(json!({"Phone":{"PhoneId":Id,"Kind":"Emulator","Name":"Test","State":"Connected","Applications":Apps},"Device":"A","NodeName":"node","BindingRevision":1,"Binding":"Active","Control":"Ready","Outcome":"None","Legacy":true})).unwrap();
        let Prior: Vec<RecipeDeviceGrant> = serde_json::from_value(
            json!([{"Device":"A","Abilities":[],"Phones":[{"PhoneId":Id,"Applications":Apps}]}]),
        )
        .unwrap();
        let New:Vec<PhoneResourceGrant>=serde_json::from_value(json!([{"PhoneId":Id,"BindingRevision":1,"Applications":[{"Package":"org.example.test","Actions":["Observe"]}]}])).unwrap();
        let Old = DeviceGrants(Some(&Prior), None);
        let Converted = DeviceGrants(Some(&[]), Some(&New));
        let Default = DeviceGrants(None, None);
        assert!(Default.Allows("A", &DeviceAbility::Shell));
        assert!(Default.Phone(&R, &Old).is_none());
        assert!(!Converted.Allows("A", &DeviceAbility::Commands));
        assert!(!Old.Allows("A", &DeviceAbility::Shell));
        assert_eq!(
            Old.Phone(&R, &Converted).unwrap().Applications[0]
                .Actions
                .len(),
            1
        );
        for Control in ["Human", "Paused", "Local"] {
            R.Control = Control.into();
            assert_eq!(
                Old.Phone(&R, &Converted).unwrap().State,
                ArmillaryProtocol::PhoneState::Human
            );
            assert!(Default.Phone(&R, &Converted).is_none());
        }
        R.Control = "Review".into();
        assert!(Old.Phone(&R, &Converted).is_none());
        R.Control = "Ready".into();
        R.Device = "B".into();
        assert!(Old.Phone(&R, &Converted).is_none());
        R.BindingRevision = 2;
        R.Legacy = false;
        assert!(Converted.Phone(&R, &Converted).is_none());
    }
}
