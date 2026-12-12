//! What a Recipe lets its Sessions do with the devices of their principal.
use crate::*;
use ArmillaryProtocol::{AgentRecipe, DeviceAbility, DeviceView, RecipeDeviceGrant};

/// The grants of one Recipe; without any, every device and ability.
pub(crate) struct DeviceGrants<'a>(Option<&'a [RecipeDeviceGrant]>);
impl<'a> DeviceGrants<'a> {
    pub(crate) fn Of(Recipe: &'a AgentRecipe) -> Self {
        Self(Recipe.Devices.as_deref())
    }
    fn Entries(&self, Device: &str) -> impl Iterator<Item = &RecipeDeviceGrant> {
        self.0
            .unwrap_or_default()
            .iter()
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
