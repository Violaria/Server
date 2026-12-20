pub mod Mobile;
mod DeviceEndpoint;
mod DeviceHelloRecord;
mod Commands;
pub use Commands::ParseSkillCommand;
mod Generated;
pub use Generated::*;

/// The bundled schema used for validation and tool descriptor composition.
pub const ProtocolSchema: &str = include_str!("../protocol.json");

/// Validate wire data before decoding. No network references are resolved.
pub fn ValidateDocument(Name: &str, Value: &serde_json::Value) -> Result<(), String> {
    use std::sync::{Arc, LazyLock, RwLock};
    static Cache: LazyLock<RwLock<std::collections::HashMap<String, Arc<jsonschema::Validator>>>> =
        LazyLock::new(|| RwLock::new(std::collections::HashMap::new()));
    if let Some(Validator) = Cache
        .read()
        .map_err(|_| "Validator cache is unavailable")?
        .get(Name)
        .cloned()
    {
        return Validator.validate(Value).map_err(|E| E.to_string());
    }
    let mut Schema: serde_json::Value =
        serde_json::from_str(ProtocolSchema).map_err(|E| E.to_string())?;
    if Schema["$defs"].get(Name).is_none() {
        return Err(format!("Unknown wire type: {Name}"));
    }
    Schema["$ref"] = serde_json::Value::String(format!("#/$defs/{Name}"));
    let Validator = Arc::new(jsonschema::validator_for(&Schema).map_err(|E| E.to_string())?);
    Cache
        .write()
        .map_err(|_| "Validator cache is unavailable")?
        .insert(Name.to_string(), Validator.clone());
    Validator.validate(Value).map_err(|E| E.to_string())
}

impl From<VersionRef> for RecipeSelection {
    fn from(Reference: VersionRef) -> Self {
        Self {
            Id: Reference.Id,
            Revision: Some(Reference.Revision),
        }
    }
}

impl ToolPreview {
    pub fn Digest(&self) -> &str {
        match self {
            Self::FileChange(V) => &V.Digest,
            Self::Command(V) => &V.Digest,
            Self::Job(V) => &V.Digest,
            Self::Mcp(V) => &V.Digest,
            Self::Research(V) => &V.Digest,
            Self::JobInteraction(V) => &V.Digest,
            Self::Mail(V) => &V.Digest,
            Self::Phone(V) => &V.Digest,
            Self::Patch(V) => &V.Digest,
        }
    }
    pub fn FileChangeDetails(&self) -> Option<&FileChangePreview> {
        match self {
            Self::FileChange(V) => Some(&V.FileChange),
            _ => None,
        }
    }
    pub fn FileChangeDetailsMut(&mut self) -> Option<&mut FileChangePreview> {
        match self {
            Self::FileChange(V) => Some(&mut V.FileChange),
            _ => None,
        }
    }
}
impl EffectReceipt {
    pub fn Preview(&self) -> &ToolPreview {
        match self {
            Self::FileChange(V) => &V.FileChange.Preview,
            Self::Command(V) => &V.Command.Preview,
            Self::JobSubmission(V) => &V.JobSubmission.Preview,
            Self::Mcp(V) => &V.Mcp.Preview,
            Self::Research(V) => &V.Research.Preview,
            Self::JobInteraction(V) => &V.JobInteraction.Preview,
            Self::Mail(V) => &V.Mail.Preview,
            Self::Phone(V) => &V.Phone.Preview,
            Self::Patch(V) => &V.Patch.Preview,
        }
    }
}
impl From<MailReceipt> for EffectReceipt {
    fn from(Mail: MailReceipt) -> Self {
        Self::Mail(MailEffectReceipt {
            Kind: "Mail".into(),
            Mail,
        })
    }
}
impl From<FileChangeReceipt> for EffectReceipt {
    fn from(FileChange: FileChangeReceipt) -> Self {
        Self::FileChange(FileEffectReceipt {
            Kind: "FileChange".into(),
            FileChange,
        })
    }
}
impl From<CommandReceipt> for EffectReceipt {
    fn from(Command: CommandReceipt) -> Self {
        Self::Command(CommandEffectReceipt {
            Kind: "Command".into(),
            Command,
        })
    }
}

impl From<JobSubmissionReceipt> for EffectReceipt {
    fn from(JobSubmission: JobSubmissionReceipt) -> Self {
        Self::JobSubmission(JobEffectReceipt {
            Kind: "JobSubmission".into(),
            JobSubmission,
        })
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn SharedWireFixtures() {
        let Fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures.json")).unwrap();
        for Fixture in Fixtures.as_array().unwrap() {
            assert_eq!(
                ValidateDocument(Fixture["Type"].as_str().unwrap(), &Fixture["Value"]).is_ok(),
                Fixture["Valid"].as_bool().unwrap(),
                "{}",
                Fixture["Name"]
            );
        }
    }
    #[test]
    fn PromptAbsenceIsExplicit() {
        assert!(
            ValidateDocument("PromptBinding", &serde_json::json!({"Mode":"Reference"})).is_err()
        );
        assert!(ValidateDocument("PromptBinding", &serde_json::json!({"Mode":"None"})).is_ok());
        assert!(
            ValidateDocument(
                "PromptBinding",
                &serde_json::json!({"Mode":"None","Reference":{"Id":"p","Revision":1}})
            )
            .is_err()
        );
    }
    #[test]
    fn AConfigurationReferenceHasNoRevision() {
        let Reference = serde_json::json!({"Id":"Local","Revision":2});
        assert!(ValidateDocument("ConfigRef", &serde_json::json!({"Id":"Local"})).is_ok());
        assert!(ValidateDocument("ConfigRef", &Reference).is_err());
        assert!(ValidateDocument("VersionRef", &Reference).is_ok());
        assert!(ValidateDocument("VersionRef", &serde_json::json!({"Id":"Local"})).is_err());
        assert!(
            ValidateDocument(
                "PromptRef",
                &serde_json::json!({"Id":"System","Revision":1,"Language":"en"})
            )
            .is_err()
        );
    }
    #[test]
    fn SequenceDoesNotLoseJsPrecision() {
        let Event = serde_json::json!({"ProtocolVersion":"3.0","SessionId":"s","Sequence":"9007199254740993","EventId":"s:9007199254740993","Type":"Run.StateChanged","Payload":{}});
        assert!(ValidateDocument("Event", &Event).is_ok());
        let Parsed: Event = serde_json::from_value(Event.clone()).unwrap();
        assert_eq!(serde_json::to_value(Parsed).unwrap(), Event);
    }

    #[test]
    fn NativeRecipeAndOldBindingRoundTrip() {
        let Fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures.json")).unwrap();
        for Fixture in Fixtures.as_array().unwrap().iter().filter(|F| {
            F["Valid"] == true
                && ["ModelBinding", "DriverManifest", "RunRequest"]
                    .contains(&F["Type"].as_str().unwrap())
        }) {
            let Value = Fixture["Value"].clone();
            let Encoded = match Fixture["Type"].as_str().unwrap() {
                "ModelBinding" => serde_json::to_value(
                    serde_json::from_value::<ModelBinding>(Value.clone()).unwrap(),
                ),
                "DriverManifest" => serde_json::to_value(
                    serde_json::from_value::<DriverManifest>(Value.clone()).unwrap(),
                ),
                _ => serde_json::to_value(
                    serde_json::from_value::<RunRequest>(Value.clone()).unwrap(),
                ),
            }
            .unwrap();
            assert_eq!(Encoded, Value, "{}", Fixture["Name"]);
        }
    }
}
