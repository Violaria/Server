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

/// The implementations through which a driver serves a capability other than
/// by itself: driver, capability, implementation, and the instance parameters
/// the implementation reads. Implementations are internal to the Runtime; an
/// instance and its bindings name the driver.
pub const Implementations: &[(&str, &str, &str, &[&str])] = &[
    ("Gemini", "Image.Generate", "Gemini-Images", &[]),
    ("Gemini", "Audio.Synthesize", "Gemini-Speech", &[]),
    ("Gemini", "Audio.Transcribe", "Gemini-Transcribe", &[]),
    ("Gemini", "Video.Generate", "Gemini-Video", &[]),
    ("Gemini", "Audio.Generate", "Gemini-Music", &[]),
    ("Gemini", "Audio.Describe", "Gemini-Listen", &[]),
    ("Gemini", "Audio.Realtime", "Gemini-Live", &[]),
    ("OpenAI", "Image.Generate", "OpenAI-Images", &[]),
    ("OpenAI", "Audio.Synthesize", "OpenAI-Speech", &[]),
    ("OpenAI", "Audio.Realtime", "OpenAI-Realtime", &[]),
    ("OpenAI", "Audio.Transcribe", "OpenAI-Transcribe", &[]),
    ("Seed", "Image.Generate", "Seed-Images", &[]),
    ("Seed", "Video.Generate", "Seed-Video", &[]),
    ("ComfyUI", "Video.Generate", "ComfyUI-Video", &[]),
    (
        "Ollama",
        "Text.Embedding",
        "Ollama-Embeddings",
        &["KeepAliveSeconds", "NumGpu"],
    ),
    ("vLLM", "Vision.Describe", "vLLM-Vision", &[]),
    ("vLLM", "Vision.Ocr", "MiniCPM-OCR", &[]),
    ("vLLM", "Audio.Transcribe", "Qwen3-ASR", &[]),
    ("vLLM", "Text.Rerank", "Cohere-Rerank", &[]),
    ("vLLM", "Text.Embedding", "OpenAI-Embeddings", &[]),
    ("vLLM", "Text.Decide", "vLLM-Decisions", &[]),
    ("DeepSeek", "Text.Decide", "DeepSeek-Decisions", &[]),
];

/// The implementation `driver` serves `capability` through, when not by itself.
pub fn Implementation(Driver: &str, Capability: &str) -> Option<&'static str> {
    Implementations
        .iter()
        .find(|(Owner, Served, ..)| *Owner == Driver && *Served == Capability)
        .map(|(_, _, Implementation, _)| *Implementation)
}

/// Implementations that are drivers of their own as well: server products an
/// instance may name directly.
const Standalone: &[&str] = &[
    "MiniCPM-OCR",
    "Qwen3-ASR",
    "Cohere-Rerank",
    "OpenAI-Embeddings",
];

/// Whether `id` is only an implementation, which instances and the driver
/// catalog do not name.
pub fn Internal(Id: &str) -> bool {
    !Standalone.contains(&Id)
        && Implementations
            .iter()
            .any(|(_, _, Implementation, _)| *Implementation == Id)
}

/// The instance as the implementation serving a binding sees it. A capability
/// binding (`capability` given) whose driver serves it through an implementation
/// gets that implementation as its driver and only the parameters it reads; any
/// other binding keeps the instance driver without the parameters its
/// implementations read.
pub fn BindingInstance(
    mut Instance: ArmillaryProtocol::BackendInstance,
    Capability: Option<&str>,
) -> ArmillaryProtocol::BackendInstance {
    let Entry = Capability.and_then(|Capability| {
        Implementations
            .iter()
            .find(|(Owner, Served, ..)| *Owner == Instance.Driver && *Served == Capability)
    });
    let Driver = Instance.Driver.clone();
    if let Some(Parameters) = Instance.Parameters.as_object_mut() {
        match Entry {
            Some((_, _, _, Reads)) => Parameters.retain(|Name, _| Reads.contains(&Name.as_str())),
            None => Parameters.retain(|Name, _| {
                !Implementations
                    .iter()
                    .any(|(Owner, _, _, Reads)| *Owner == Driver && Reads.contains(&Name.as_str()))
            }),
        }
    }
    if let Some((_, _, Implementation, _)) = Entry {
        Instance.Driver = (*Implementation).into();
    }
    Instance
}

/// Where a configuration of one kind names another: the referring kind, the
/// field path with `*` for every entry of a map or list, and the kind named. A
/// path ends at a version reference, whose ID is the name.
const References: &[(&str, &str, &str)] = &[
    (
        "GlobalSettings",
        "/CapabilityBindings/*",
        "CapabilityBindings",
    ),
    ("GlobalSettings", "/SkillBindings/*", "Skills"),
    (
        "UserSettings",
        "/CapabilityBindings/*",
        "CapabilityBindings",
    ),
    ("UserSettings", "/SkillBindings/*", "Skills"),
    (
        "WorkspaceSettings",
        "/CapabilityBindings/*",
        "CapabilityBindings",
    ),
    ("WorkspaceSettings", "/SkillBindings/*", "Skills"),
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

/// Refuses a configuration of `Kind` whose reference names a revision. A
/// configuration names others by ID; the fault names the reference's path.
pub fn RefuseRevisions(Kind: &str, Body: &Value) -> Result<()> {
    match ReferenceSites(Kind, Body).into_iter().find(|(Pointer, _)| {
        Body.pointer(Pointer)
            .is_some_and(|Reference| Reference.get("Revision").is_some())
    }) {
        Some((Pointer, Named)) => Err(Fault::New(
            "Config.Invalid",
            "A configuration reference names its configuration by ID only",
        )
        .Param("Path", Pointer)
        .Param("Kind", Named)),
        None => Ok(()),
    }
}

/// The revision a Session snapshot resolved `Reference`, a configuration of
/// `Kind`, to. The snapshot lists every ID it resolved; an ID it does not list
/// is a fault, never the newest revision.
pub fn FrozenRevision(
    Snapshot: &ArmillaryProtocol::SessionSnapshot,
    Kind: &str,
    Reference: &ArmillaryProtocol::ConfigRef,
) -> Result<ArmillaryProtocol::VersionRef> {
    Snapshot
        .ConfigurationRevisions
        .as_ref()
        .and_then(|Kinds| Kinds.get(Kind))
        .and_then(|Ids| Ids.get(&Reference.Id))
        .map(|Revision| ArmillaryProtocol::VersionRef {
            Id: Reference.Id.clone(),
            Revision: *Revision,
        })
        .ok_or_else(|| {
            Fault::New(
                "Snapshot.RevisionMissing",
                "The Session snapshot records no revision for the configuration",
            )
            .Param("Kind", Kind)
            .Param("Id", Reference.Id.clone())
        })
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
    fn AnImplementationSeesOnlyTheParametersItReads() {
        let Instance: ArmillaryProtocol::BackendInstance =
            serde_json::from_value(serde_json::json!({
                "Id":"server","Revision":1,"Driver":"Ollama","Endpoint":"http://127.0.0.1:11434",
                "ResourceGroup":"local","MaxConcurrency":1,
                "Parameters":{"ContextMeter":"Utf8Estimate","KeepAliveSeconds":0,"NumGpu":0}
            }))
            .unwrap();
        let Embedding = BindingInstance(Instance.clone(), Some("Text.Embedding"));
        assert_eq!(Embedding.Driver, "Ollama-Embeddings");
        assert_eq!(
            Embedding.Parameters,
            serde_json::json!({"KeepAliveSeconds":0,"NumGpu":0})
        );
        let Conversation = BindingInstance(Instance.clone(), None);
        assert_eq!(Conversation.Driver, "Ollama");
        assert_eq!(
            Conversation.Parameters,
            serde_json::json!({"ContextMeter":"Utf8Estimate"})
        );
        // A capability the driver serves by itself keeps the driver.
        assert_eq!(
            BindingInstance(Instance, Some("Text.Rerank")).Driver,
            "Ollama"
        );
        assert!(Internal("Gemini-Images") && !Internal("Cohere-Rerank") && !Internal("Gemini"));
    }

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
            "ModelRoute": {"Id": "Esmeralda"},
            "ModelRoutes": [{"ModelBinding": {"Id": "Flash"}}],
            "CapabilityBindings": {"ocr": {"Id": "OCR"}},
            "SourceMemory": {"Bindings": {"Notes": {
                "Archive": {"Id": "Notes"},
                "Recall": {"Plan": {"Rerank": {"Id": "Rerank"}}}
            }}}
        });
        assert!(Names("Recipes", &Recipe, "Routes", "Esmeralda"));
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
    fn ReferenceSitesFollowRecipeFamiliesAndRouteTargets() {
        let Family = serde_json::json!({
            "Id": "Model", "Revision": 3,
            "Root": {"ModelRoute": {"Id": "Model-Haiku"},
                     "Prompts": {"System": {"Mode": "Reference", "Reference": {"Id": "System", "Language": "en"}}}},
            "Branches": {"Opus": {"ModelRoute": {"Id": "Model-Opus"}}}
        });
        assert_eq!(
            ReferenceSites("RecipeFamilies", &Family),
            vec![
                ("/Root/ModelRoute".to_owned(), "Routes"),
                ("/Root/Prompts/System/Reference".to_owned(), "Prompts"),
                ("/Branches/Opus/ModelRoute".to_owned(), "Routes"),
            ]
        );
        let Route = serde_json::json!({"Kind": "Routes", "Value": {"Id": "R", "Revision": 2,
            "Policy": {"Id": "P"},
            "Candidates": [{"Id": "a", "Target": {"Kind": "Model", "Reference": {"Id": "B"}}}]}});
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
    }

    #[test]
    fn ASnapshotAnswersOnlyTheRevisionsItRecorded() {
        let mut Snapshot: ArmillaryProtocol::SessionSnapshot =
            serde_json::from_value(serde_json::json!({
                "Recipe": {"Id": "R", "Revision": 1, "ModelRoute": {"Id": "B"}, "Prompts": {},
                           "Permissions": {"AllowedTools": [], "RequireApproval": []},
                           "Budget": {"MaxTurns": 1, "MaxOutputTokens": 1, "TimeoutSeconds": 1}},
                "Binding": {"Id": "B", "Revision": 4, "Instance": {"Id": "Local"}, "ProviderModel": "m",
                            "ContextTokens": 1, "MaxOutputTokens": 1, "Capabilities": [], "Parameters": {}},
                "Instance": {"Id": "Local", "Revision": 2, "Driver": "vLLM", "Endpoint": "http://127.0.0.1",
                             "ResourceGroup": "Local", "MaxConcurrency": 1, "Parameters": {}},
                "Prompts": {}, "ToolDefinitions": []
            }))
            .unwrap();
        let Local = ArmillaryProtocol::ConfigRef { Id: "Local".into() };
        assert_eq!(
            FrozenRevision(&Snapshot, "Instances", &Local)
                .unwrap_err()
                .Code,
            "Snapshot.RevisionMissing"
        );
        Snapshot.ConfigurationRevisions =
            Some([("Instances".to_owned(), [("Local".to_owned(), 2)].into())].into());
        assert_eq!(
            FrozenRevision(&Snapshot, "Instances", &Local).unwrap(),
            ArmillaryProtocol::VersionRef {
                Id: "Local".into(),
                Revision: 2
            }
        );
        assert!(FrozenRevision(&Snapshot, "Bindings", &Local).is_err());
    }

    #[test]
    fn BindingsAndInstancesHaveTheirReferringKinds() {
        assert_eq!(
            ReferringKinds("Instances"),
            BTreeSet::from(["Bindings", "CapabilityBindings"])
        );
        assert_eq!(
            ReferringKinds("Bindings"),
            BTreeSet::from(["Recipes", "Bindings"])
        );
    }
}
