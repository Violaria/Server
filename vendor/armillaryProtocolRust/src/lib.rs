mod Commands;
pub use Commands::ParseSkillCommand;
mod Generated;
pub use Generated::*;

/// The bundled schema used for validation and tool descriptor composition.
pub const ProtocolSchema: &str = include_str!("../protocol.json");

/// Validate wire data before decoding. No network references are resolved.
pub fn ValidateDocument(name: &str, value: &serde_json::Value) -> Result<(), String> {
    use std::sync::{Arc, LazyLock, RwLock};
    static CACHE: LazyLock<RwLock<std::collections::HashMap<String, Arc<jsonschema::Validator>>>> =
        LazyLock::new(|| RwLock::new(std::collections::HashMap::new()));
    if let Some(validator) = CACHE
        .read()
        .map_err(|_| "Validator cache is unavailable")?
        .get(name)
        .cloned()
    {
        return validator.validate(value).map_err(|e| e.to_string());
    }
    let mut schema: serde_json::Value = serde_json::from_str(ProtocolSchema).map_err(|e| e.to_string())?;
    if schema["$defs"].get(name).is_none() {
        return Err(format!("Unknown wire type: {name}"));
    }
    schema["$ref"] = serde_json::Value::String(format!("#/$defs/{name}"));
    let validator = Arc::new(jsonschema::validator_for(&schema).map_err(|e| e.to_string())?);
    CACHE
        .write()
        .map_err(|_| "Validator cache is unavailable")?
        .insert(name.to_string(), validator.clone());
    validator.validate(value).map_err(|e| e.to_string())
}

impl From<VersionRef> for RecipeSelection {
    fn from(reference: VersionRef) -> Self {
        Self {
            id: reference.id,
            revision: Some(reference.revision),
        }
    }
}

impl ToolPreview {
    pub fn Digest(&self) -> &str {
        match self {
            Self::FileChange(v) => &v.digest,
            Self::Command(v) => &v.digest,
            Self::Job(v) => &v.digest,
            Self::Mcp(v) => &v.digest,
            Self::Research(v) => &v.digest,
            Self::JobInteraction(v) => &v.digest,
        }
    }
    pub fn FileChangeDetails(&self) -> Option<&FileChangePreview> {
        match self {
            Self::FileChange(v) => Some(&v.fileChange),
            _ => None,
        }
    }
    pub fn FileChangeDetailsMut(&mut self) -> Option<&mut FileChangePreview> {
        match self {
            Self::FileChange(v) => Some(&mut v.fileChange),
            _ => None,
        }
    }
}
impl EffectReceipt {
    pub fn Preview(&self) -> &ToolPreview {
        match self {
            Self::FileChange(v) => &v.fileChange.preview,
            Self::Command(v) => &v.command.preview,
            Self::JobSubmission(v) => &v.jobSubmission.preview,
            Self::Mcp(v) => &v.mcp.preview,
            Self::Research(v) => &v.research.preview,
            Self::JobInteraction(v) => &v.jobInteraction.preview,
        }
    }
}
impl From<FileChangeReceipt> for EffectReceipt {
    fn from(fileChange: FileChangeReceipt) -> Self {
        Self::FileChange(FileEffectReceipt {
            kind: "fileChange".into(),
            fileChange,
        })
    }
}
impl From<CommandReceipt> for EffectReceipt {
    fn from(command: CommandReceipt) -> Self {
        Self::Command(CommandEffectReceipt {
            kind: "command".into(),
            command,
        })
    }
}

impl From<JobSubmissionReceipt> for EffectReceipt {
    fn from(jobSubmission: JobSubmissionReceipt) -> Self {
        Self::JobSubmission(JobEffectReceipt {
            kind: "jobSubmission".into(),
            jobSubmission,
        })
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn sharedWireFixtures() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures.json")).unwrap();
        for fixture in fixtures.as_array().unwrap() {
            assert_eq!(
                ValidateDocument(fixture["type"].as_str().unwrap(), &fixture["value"]).is_ok(),
                fixture["valid"].as_bool().unwrap(),
                "{}",
                fixture["name"]
            );
        }
    }
    #[test]
    fn promptAbsenceIsExplicit() {
        assert!(ValidateDocument("PromptBinding", &serde_json::json!({"mode":"reference"})).is_err());
        assert!(ValidateDocument("PromptBinding", &serde_json::json!({"mode":"none"})).is_ok());
        assert!(
            ValidateDocument(
                "PromptBinding",
                &serde_json::json!({"mode":"none","reference":{"id":"p","revision":1}})
            )
            .is_err()
        );
    }
    #[test]
    fn sequenceDoesNotLoseJsPrecision() {
        let event = serde_json::json!({"protocolVersion":"2.0","sessionId":"s","sequence":"9007199254740993","eventId":"s:9007199254740993","type":"run.stateChanged","payload":{}});
        assert!(ValidateDocument("Event", &event).is_ok());
        let parsed: Event = serde_json::from_value(event.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), event);
    }

    #[test]
    fn nativeRecipeAndOldBindingRoundTrip() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures.json")).unwrap();
        for fixture in fixtures.as_array().unwrap().iter().filter(|f| {
            f["valid"] == true
                && ["ModelBinding", "DriverManifest", "RunRequest"]
                    .contains(&f["type"].as_str().unwrap())
        }) {
            let value = fixture["value"].clone();
            let encoded = match fixture["type"].as_str().unwrap() {
                "ModelBinding" => serde_json::to_value(
                    serde_json::from_value::<ModelBinding>(value.clone()).unwrap(),
                ),
                "DriverManifest" => serde_json::to_value(
                    serde_json::from_value::<DriverManifest>(value.clone()).unwrap(),
                ),
                _ => serde_json::to_value(
                    serde_json::from_value::<RunRequest>(value.clone()).unwrap(),
                ),
            }
            .unwrap();
            assert_eq!(encoded, value, "{}", fixture["name"]);
        }
    }
}
