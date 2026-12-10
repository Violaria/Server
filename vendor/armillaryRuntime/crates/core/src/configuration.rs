//! Configuration kinds as the Protocol registers them.
use crate::{Fault, Result};
use serde_json::Value;
use std::collections::BTreeSet;

/// The wire type a configuration of `kind` is validated against.
pub fn wireType(kind: &str) -> Result<&'static str> {
    armillaryProtocol::CONFIGURATION_KINDS
        .iter()
        .find(|(registered, _)| *registered == kind)
        .map(|(_, wire)| *wire)
        .ok_or_else(|| Fault::new("config.kind", "Unknown configuration kind"))
}

/// The instance as a binding that names `driver` sees it: a driver other than the
/// instance driver serves the binding with the instance's endpoint, credential and
/// capacity, without the instance parameters, which belong to the instance driver.
pub fn bindingInstance(
    mut instance: armillaryProtocol::BackendInstance,
    driver: Option<&String>,
) -> armillaryProtocol::BackendInstance {
    if let Some(driver) = driver.filter(|driver| **driver != instance.driver) {
        instance.driver = driver.clone();
        instance.parameters = serde_json::json!({});
    }
    instance
}

/// Where a configuration of one kind names another: the referring kind, the
/// field path with `*` for every entry of a map or list, and the kind named. A
/// path ends at a version reference, whose ID is the name.
const REFERENCES: &[(&str, &str, &str)] = &[
    ("recipes", "/modelBinding", "bindings"),
    ("recipes", "/modelRoute", "routes"),
    ("recipes", "/modelBindings/*", "bindings"),
    ("recipes", "/modelRoutes/*/modelBinding", "bindings"),
    ("recipes", "/modelRoutes/*/route", "routes"),
    ("recipes", "/capabilityBindings/*", "capabilityBindings"),
    ("recipes", "/workflowBindings/*", "workflows"),
    ("recipes", "/skillBindings/*", "skills"),
    ("recipes", "/prompts/*/reference", "prompts"),
    ("recipes", "/agents/bindings/*", "agents"),
    ("recipes", "/memory/bindings/*/space", "memorySpaces"),
    (
        "recipes",
        "/sourceMemory/bindings/*/archive",
        "memoryArchives",
    ),
    (
        "recipes",
        "/sourceMemory/bindings/*/recall/plan/rerank",
        "capabilityBindings",
    ),
    ("recipes", "/research/search/*", "searchRecipes"),
    ("recipes", "/research/fetchScope", "researchScopes"),
    ("agents", "/modelBinding", "bindings"),
    ("agents", "/modelRoute", "routes"),
    ("agents", "/prompt/reference", "prompts"),
    ("agents", "/sourceMemoryPrompt/reference", "prompts"),
    (
        "agents",
        "/sourceMemory/bindings/*/archive",
        "memoryArchives",
    ),
    (
        "agents",
        "/sourceMemory/bindings/*/recall/plan/rerank",
        "capabilityBindings",
    ),
    ("bindings", "/instance", "instances"),
    ("bindings", "/recipe/candidateSelection/binding", "bindings"),
    ("bindings", "/recipe/candidateSelection/prompt", "prompts"),
    ("capabilityBindings", "/capability", "capabilities"),
    ("capabilityBindings", "/instance", "instances"),
    (
        "memoryArchives",
        "/index/embedding/binding",
        "capabilityBindings",
    ),
    ("searchRecipes", "/instance", "searchInstances"),
    ("searchInstances", "/scope", "researchScopes"),
];

/// The kinds whose configurations can name a configuration of `kind`.
pub fn referringKinds(kind: &str) -> BTreeSet<&'static str> {
    REFERENCES
        .iter()
        .filter(|(_, _, named)| *named == kind)
        .map(|(referring, _, _)| *referring)
        .collect()
}

/// Whether `body`, a configuration of `referring`, names the configuration
/// `id` of `kind`.
pub fn names(referring: &str, body: &Value, kind: &str, id: &str) -> bool {
    referencePaths(referring, body, kind).iter().any(|path| {
        body.pointer(path)
            .is_some_and(|reference| reference["id"].as_str() == Some(id))
    })
}

/// JSON pointers to the references declared by this configuration kind.
pub fn referencePaths(referring: &str, body: &Value, kind: &str) -> Vec<String> {
    let mut found = Vec::new();
    for (_, path, _) in REFERENCES
        .iter()
        .filter(|(from, _, named)| *from == referring && *named == kind)
    {
        follow(
            body,
            path.trim_start_matches('/').split('/'),
            String::new(),
            &mut found,
        );
    }
    found
}

fn follow<'p>(
    value: &Value,
    mut path: impl Iterator<Item = &'p str> + Clone,
    pointer: String,
    found: &mut Vec<String>,
) {
    let Some(step) = path.next() else {
        found.push(pointer);
        return;
    };
    match (step, value) {
        ("*", Value::Object(entries)) => {
            for (key, entry) in entries {
                let key = key.replace('~', "~0").replace('/', "~1");
                follow(entry, path.clone(), format!("{pointer}/{key}"), found);
            }
        }
        ("*", Value::Array(entries)) => {
            for (index, entry) in entries.iter().enumerate() {
                follow(entry, path.clone(), format!("{pointer}/{index}"), found);
            }
        }
        (field, Value::Object(entries)) => {
            if let Some(entry) = entries.get(field) {
                follow(entry, path, format!("{pointer}/{field}"), found);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aKindResolvesToItsRegisteredWireType() {
        assert_eq!(wireType("instances").unwrap(), "BackendInstance");
        assert_eq!(wireType("searchRecipes").unwrap(), "WebSearchRecipe");
        assert_eq!(wireType("sessions").unwrap_err().code, "config.kind");
    }

    #[test]
    fn aRecipeNamesItsBindingsByKind() {
        let recipe = serde_json::json!({
            "id": "Esmeralda",
            "modelBinding": {"id": "Esmeralda", "revision": 2},
            "modelRoutes": [{"modelBinding": {"id": "Flash", "revision": 1}}],
            "capabilityBindings": {"ocr": {"id": "OCR", "revision": 1}},
            "sourceMemory": {"bindings": {"notes": {
                "archive": {"id": "Notes", "revision": 1},
                "recall": {"plan": {"rerank": {"id": "Rerank", "revision": 1}}}
            }}}
        });
        assert!(names("recipes", &recipe, "bindings", "Esmeralda"));
        assert!(names("recipes", &recipe, "bindings", "Flash"));
        assert!(names("recipes", &recipe, "capabilityBindings", "OCR"));
        assert!(names("recipes", &recipe, "capabilityBindings", "Rerank"));
        assert!(!names(
            "recipes",
            &recipe,
            "capabilityBindings",
            "Esmeralda"
        ));
        assert!(!names("recipes", &recipe, "prompts", "Esmeralda"));
        assert!(!names("recipes", &recipe, "bindings", "OCR"));
    }

    #[test]
    fn bindingsAndInstancesHaveTheirReferringKinds() {
        assert_eq!(
            referringKinds("instances"),
            BTreeSet::from(["bindings", "capabilityBindings"])
        );
        assert_eq!(
            referringKinds("bindings"),
            BTreeSet::from(["recipes", "agents", "bindings"])
        );
    }
}
