//! Configuration kinds as the Protocol registers them.
use crate::{Fault, Result};
use serde_json::Value;
use std::collections::BTreeSet;

/// The wire type a configuration of `kind` is validated against.
pub fn WireType(Kind: &str) -> Result<&'static str> {
    ArmillaryProtocol::ConfigurationKinds
        .iter()
        .find(|(Registered, _)| *Registered == Kind)
        .map(|(_, Wire)| *Wire)
        .ok_or_else(|| Fault::New("Config.Kind", "Unknown configuration kind"))
}

/// The instance as a binding that names `driver` sees it: a driver other than the
/// instance driver serves the binding with the instance's endpoint, credential and
/// capacity, without the instance parameters, which belong to the instance driver.
pub fn BindingInstance(
    mut Instance: ArmillaryProtocol::BackendInstance,
    Driver: Option<&String>,
) -> ArmillaryProtocol::BackendInstance {
    if let Some(Driver) = Driver.filter(|Driver| **Driver != Instance.Driver) {
        Instance.Driver = Driver.clone();
        Instance.Parameters = serde_json::json!({});
    }
    Instance
}

/// Where a configuration of one kind names another: the referring kind, the
/// field path with `*` for every entry of a map or list, and the kind named. A
/// path ends at a version reference, whose ID is the name.
const References: &[(&str, &str, &str)] = &[
    ("Recipes", "/ModelBinding", "Bindings"),
    ("Recipes", "/ModelRoute", "Routes"),
    ("Recipes", "/ModelBindings/*", "Bindings"),
    ("Recipes", "/ModelRoutes/*/ModelBinding", "Bindings"),
    ("Recipes", "/ModelRoutes/*/Route", "Routes"),
    ("Recipes", "/CapabilityBindings/*", "CapabilityBindings"),
    ("Recipes", "/WorkflowBindings/*", "Workflows"),
    ("Recipes", "/SkillBindings/*", "Skills"),
    ("Recipes", "/Prompts/*/Reference", "Prompts"),
    ("Recipes", "/Agents/Bindings/*", "Agents"),
    ("Recipes", "/Memory/Bindings/*/Space", "MemorySpaces"),
    (
        "Recipes",
        "/SourceMemory/Bindings/*/Archive",
        "MemoryArchives",
    ),
    (
        "Recipes",
        "/SourceMemory/Bindings/*/Recall/Plan/Rerank",
        "CapabilityBindings",
    ),
    ("Recipes", "/Research/Search/*", "SearchRecipes"),
    ("Recipes", "/Research/FetchScope", "ResearchScopes"),
    ("Agents", "/ModelBinding", "Bindings"),
    ("Agents", "/ModelRoute", "Routes"),
    ("Agents", "/Prompt/Reference", "Prompts"),
    ("Agents", "/SourceMemoryPrompt/Reference", "Prompts"),
    (
        "Agents",
        "/SourceMemory/Bindings/*/Archive",
        "MemoryArchives",
    ),
    (
        "Agents",
        "/SourceMemory/Bindings/*/Recall/Plan/Rerank",
        "CapabilityBindings",
    ),
    ("Bindings", "/Instance", "Instances"),
    ("Bindings", "/Recipe/CandidateSelection/Binding", "Bindings"),
    ("Bindings", "/Recipe/CandidateSelection/Prompt", "Prompts"),
    ("CapabilityBindings", "/Capability", "Capabilities"),
    ("CapabilityBindings", "/Instance", "Instances"),
    (
        "MemoryArchives",
        "/Index/Embedding/Binding",
        "CapabilityBindings",
    ),
    ("SearchRecipes", "/Instance", "SearchInstances"),
    ("SearchInstances", "/Scope", "ResearchScopes"),
    ("Recipes", "/Compaction/SummaryRoute", "Routes"),
    (
        "CapabilityBindings",
        "/Parameters/Embedding",
        "CapabilityBindings",
    ),
    (
        "CapabilityBindings",
        "/Parameters/Rerank",
        "CapabilityBindings",
    ),
];

/// Where a gateway configuration names another configuration, under the
/// `value` of its stored document. A route candidate's target names the kind
/// of its target.
const GatewayReferences: &[(&str, &str, &str)] = &[
    ("Routes", "/Value/Policy", "Policies"),
    (
        "Routes",
        "/Value/Candidates/*/Target/Capability",
        "Capabilities",
    ),
    ("Consumers", "/Value/Route", "Routes"),
    ("InstancePolicies", "/Value/Instance", "Instances"),
    ("InstancePolicies", "/Value/QuotaGroup", "Quotas"),
    ("Prices", "/Value/Instance", "Instances"),
];

/// Every reference in `Body`, a configuration of `Kind`: its JSON pointer and
/// the kind it names. A recipe family's root and branches hold recipe fields;
/// a gateway configuration is its stored document with `kind` and `value`.
pub fn ReferenceSites(Kind: &str, Body: &Value) -> Vec<(String, &'static str)> {
    let mut Sites = Vec::new();
    let mut Add =
        |Table: &[(&str, &str, &'static str)], Referring: &str, Prefix: &str, Value: &Value| {
            for (_, Path, Named) in Table.iter().filter(|(From, _, _)| *From == Referring) {
                let mut Found = Vec::new();
                Follow(
                    Value,
                    Path.trim_start_matches('/').split('/'),
                    String::new(),
                    &mut Found,
                );
                Sites.extend(
                    Found
                        .into_iter()
                        .map(|Pointer| (format!("{Prefix}{Pointer}"), *Named)),
                );
            }
        };
    match Kind {
        "RecipeFamilies" => {
            Add(References, "Recipes", "/Root", &Body["Root"]);
            for (Name, Branch) in Body["Branches"].as_object().into_iter().flatten() {
                let Name = Name.replace('~', "~0").replace('/', "~1");
                Add(References, "Recipes", &format!("/Branches/{Name}"), Branch);
            }
        }
        _ => {
            Add(References, Kind, "", Body);
            Add(GatewayReferences, Kind, "", Body);
        }
    }
    if Kind == "Routes" {
        for (Index, Candidate) in Body["Value"]["Candidates"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let Named = match Candidate["Target"]["Kind"].as_str() {
                Some("Model") => "Bindings",
                Some("Capability") => "CapabilityBindings",
                Some("Instance") => "Instances",
                _ => continue,
            };
            Sites.push((format!("/Value/Candidates/{Index}/Target/Reference"), Named));
        }
    }
    Sites.retain(|(Pointer, _)| {
        Body.pointer(Pointer)
            .is_some_and(|Reference| Reference["Id"].is_string())
    });
    Sites
}

/// Removes the revision of every reference in `Body`: a configuration names
/// another by ID. Returns whether anything changed.
pub fn StripRevisions(Kind: &str, Body: &mut Value) -> bool {
    let mut Changed = false;
    for (Pointer, _) in ReferenceSites(Kind, Body) {
        if let Some(Reference) = Body.pointer_mut(&Pointer).and_then(Value::as_object_mut) {
            Changed |= Reference.remove("Revision").is_some();
        }
    }
    Changed
}

/// The kinds whose configurations can name a configuration of `kind`.
pub fn ReferringKinds(Kind: &str) -> BTreeSet<&'static str> {
    References
        .iter()
        .filter(|(_, _, Named)| *Named == Kind)
        .map(|(Referring, _, _)| *Referring)
        .collect()
}

/// Whether `body`, a configuration of `referring`, names the configuration
/// `id` of `kind`.
pub fn Names(Referring: &str, Body: &Value, Kind: &str, Id: &str) -> bool {
    ReferencePaths(Referring, Body, Kind).iter().any(|Path| {
        Body.pointer(Path)
            .is_some_and(|Reference| Reference["Id"].as_str() == Some(Id))
    })
}

/// JSON pointers to the references declared by this configuration kind.
pub fn ReferencePaths(Referring: &str, Body: &Value, Kind: &str) -> Vec<String> {
    let mut Found = Vec::new();
    for (_, Path, _) in References
        .iter()
        .filter(|(From, _, Named)| *From == Referring && *Named == Kind)
    {
        Follow(
            Body,
            Path.trim_start_matches('/').split('/'),
            String::new(),
            &mut Found,
        );
    }
    Found
}

fn Follow<'p>(
    Value: &Value,
    mut Path: impl Iterator<Item = &'p str> + Clone,
    Pointer: String,
    Found: &mut Vec<String>,
) {
    let Some(Step) = Path.next() else {
        Found.push(Pointer);
        return;
    };
    match (Step, Value) {
        ("*", Value::Object(Entries)) => {
            for (Key, Entry) in Entries {
                let Key = Key.replace('~', "~0").replace('/', "~1");
                Follow(Entry, Path.clone(), format!("{Pointer}/{Key}"), Found);
            }
        }
        ("*", Value::Array(Entries)) => {
            for (Index, Entry) in Entries.iter().enumerate() {
                Follow(Entry, Path.clone(), format!("{Pointer}/{Index}"), Found);
            }
        }
        (Field, Value::Object(Entries)) => {
            if let Some(Entry) = Entries.get(Field) {
                Follow(Entry, Path, format!("{Pointer}/{Field}"), Found);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AKindResolvesToItsRegisteredWireType() {
        assert_eq!(WireType("Instances").unwrap(), "BackendInstance");
        assert_eq!(WireType("SearchRecipes").unwrap(), "WebSearchRecipe");
        assert_eq!(WireType("sessions").unwrap_err().Code, "Config.Kind");
    }

    #[test]
    fn ARecipeNamesItsBindingsByKind() {
        let Recipe = serde_json::json!({
            "Id": "Esmeralda",
            "ModelBinding": {"Id": "Esmeralda", "Revision": 2},
            "ModelRoutes": [{"ModelBinding": {"Id": "Flash", "Revision": 1}}],
            "CapabilityBindings": {"ocr": {"Id": "OCR", "Revision": 1}},
            "SourceMemory": {"Bindings": {"Notes": {
                "Archive": {"Id": "Notes", "Revision": 1},
                "Recall": {"Plan": {"Rerank": {"Id": "Rerank", "Revision": 1}}}
            }}}
        });
        assert!(Names("Recipes", &Recipe, "Bindings", "Esmeralda"));
        assert!(Names("Recipes", &Recipe, "Bindings", "Flash"));
        assert!(Names("Recipes", &Recipe, "CapabilityBindings", "OCR"));
        assert!(Names("Recipes", &Recipe, "CapabilityBindings", "Rerank"));
        assert!(!Names(
            "Recipes",
            &Recipe,
            "CapabilityBindings",
            "Esmeralda"
        ));
        assert!(!Names("Recipes", &Recipe, "Prompts", "Esmeralda"));
        assert!(!Names("Recipes", &Recipe, "Bindings", "OCR"));
    }

    #[test]
    fn PublicationKeepsReferencesByIdOnly() {
        let mut Family = serde_json::json!({
            "Id": "Model", "Revision": 3,
            "Root": {"ModelRoute": {"Id": "Model-Haiku", "Revision": 10},
                     "Prompts": {"System": {"Mode": "Reference", "Reference": {"Id": "System", "Revision": 2, "Language": "en"}}}},
            "Branches": {"Opus": {"ModelRoute": {"Id": "Model-Opus", "Revision": 9}}}
        });
        assert!(StripRevisions("RecipeFamilies", &mut Family));
        assert_eq!(Family["Revision"], 3);
        assert_eq!(
            Family["Root"]["ModelRoute"],
            serde_json::json!({"Id": "Model-Haiku"})
        );
        assert_eq!(
            Family["Root"]["Prompts"]["System"]["Reference"],
            serde_json::json!({"Id": "System", "Language": "en"})
        );
        assert_eq!(
            Family["Branches"]["Opus"]["ModelRoute"],
            serde_json::json!({"Id": "Model-Opus"})
        );
        let mut Route = serde_json::json!({"Kind": "Routes", "Value": {"Id": "R", "Revision": 2,
            "Policy": {"Id": "P", "Revision": 1},
            "Candidates": [{"Id": "a", "Target": {"Kind": "Model", "Reference": {"Id": "B", "Revision": 4}}}]}});
        assert!(StripRevisions("Routes", &mut Route));
        assert_eq!(Route["Value"]["Policy"], serde_json::json!({"Id": "P"}));
        assert_eq!(
            Route["Value"]["Candidates"][0]["Target"]["Reference"],
            serde_json::json!({"Id": "B"})
        );
        assert_eq!(
            ReferenceSites("Routes", &Route),
            vec![
                ("/Value/Policy".to_owned(), "Policies"),
                (
                    "/Value/Candidates/0/Target/Reference".to_owned(),
                    "Bindings"
                )
            ]
        );
        assert!(!StripRevisions("Routes", &mut Route));
    }

    #[test]
    fn BindingsAndInstancesHaveTheirReferringKinds() {
        assert_eq!(
            ReferringKinds("Instances"),
            BTreeSet::from(["Bindings", "CapabilityBindings"])
        );
        assert_eq!(
            ReferringKinds("Bindings"),
            BTreeSet::from(["Recipes", "Agents", "Bindings"])
        );
    }
}
