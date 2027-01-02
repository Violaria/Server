//! A node advertises only locally trusted components. A saved selection
//! cannot turn an unadvertised parameter into a new path or a new driver.
use super::Refusal;
use ArmillaryProtocol::{
    ScreenCatalog, ScreenComponent, ScreenConfiguration, ScreenOffering, ScreenRole,
    ValidateDocument,
};
use std::collections::BTreeSet;

pub fn ValidateCatalog(Catalog: &ScreenCatalog) -> Result<(), Refusal> {
    ValidateDocument("ScreenCatalog", &serde_json::json!(Catalog)).map_err(|_| Refusal::Invalid)?;
    let mut Seen = BTreeSet::new();
    for Entry in &Catalog.Items {
        let mut Properties = BTreeSet::new();
        let mut Capabilities = BTreeSet::new();
        if !Seen.insert((Entry.Role.clone() as u8, &Entry.Driver, &Entry.Endpoint))
            || Entry.Title.trim().is_empty()
            || !Entry
                .Capabilities
                .iter()
                .all(|C| Capabilities.insert(&C.Name))
            || !Entry.Parameters.iter().all(|P| {
                Properties.insert(&P.Name)
                    && (P.Choices.is_empty() || P.Choices.contains(&P.Default))
            })
        {
            return Err(Refusal::Invalid);
        }
    }
    Ok(())
}
/// The offer a component selects, with every setting among its parameters.
pub fn ValidateComponent<'a>(
    Catalog: &'a ScreenCatalog,
    Role: ScreenRole,
    Part: &ScreenComponent,
) -> Result<&'a ScreenOffering, Refusal> {
    let Item = Catalog
        .Items
        .iter()
        .find(|C| C.Role == Role && C.Driver == Part.Driver && C.Endpoint == Part.Endpoint)
        .ok_or(Refusal::Stale)?;
    if !Part.Settings.iter().all(|(Key, Value)| {
        Item.Parameters
            .iter()
            .any(|P| P.Name == *Key && (P.Choices.is_empty() || P.Choices.contains(Value)))
    }) {
        return Err(Refusal::Invalid);
    }
    Ok(Item)
}
pub fn ValidateConfiguration(
    Catalog: &ScreenCatalog,
    Config: &ScreenConfiguration,
) -> Result<(), Refusal> {
    ValidateCatalog(Catalog)?;
    ValidateDocument("ScreenConfiguration", &serde_json::json!(Config))
        .map_err(|_| Refusal::Invalid)?;
    if Config.Name.trim().is_empty() {
        return Err(Refusal::Invalid);
    }
    let Check =
        |Role: ScreenRole, Part: &ScreenComponent| ValidateComponent(Catalog, Role, Part).map(drop);
    Check(ScreenRole::Source, &Config.Source)?;
    Check(ScreenRole::Input, &Config.Input)?;
    let mut Seen = BTreeSet::new();
    for Extra in &Config.Extras {
        if !Seen.insert((&Extra.Driver, &Extra.Endpoint)) {
            return Err(Refusal::Invalid);
        }
        Check(ScreenRole::Extra, Extra)?;
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn ReplacementDriverNeedsOnlyAnOfferAndALocalImplementation() {
        let Catalog:ScreenCatalog=serde_json::from_value(json!({"Items":[
            {"Role":"Source","Driver":"View","Endpoint":"camera","Title":"Display","Capabilities":[],"Parameters":[]},
            {"Role":"Input","Driver":"Replacement","Endpoint":"pad","Title":"Input","Capabilities":[{"Name":"Touches","Value":"2"}],
            "Parameters":[{"Name":"Layout","Default":"default","Choices":["default","alternate"]}]}]})).unwrap();
        let mut Config:ScreenConfiguration=serde_json::from_value(json!({"Name":"Lab","Revision":0,"TargetId":"sample","BindingRevision":1,
            "Source":{"Driver":"View","Endpoint":"camera","Settings":{}},"Input":{"Driver":"Replacement","Endpoint":"pad","Settings":{"Layout":"alternate"}},"Extras":[]})).unwrap();
        ValidateConfiguration(&Catalog, &Config).unwrap();
        Config
            .Input
            .Settings
            .insert("Path".into(), "unexpected".into());
        assert_eq!(
            ValidateConfiguration(&Catalog, &Config),
            Err(Refusal::Invalid)
        );
        Config.Input.Settings.clear();
        Config.Input.Endpoint = "other".into();
        assert_eq!(
            ValidateConfiguration(&Catalog, &Config),
            Err(Refusal::Stale)
        );
        Config.Input = Config.Source.clone();
        assert_eq!(
            ValidateConfiguration(&Catalog, &Config),
            Err(Refusal::Stale)
        );
    }
}
