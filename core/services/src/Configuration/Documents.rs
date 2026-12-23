//! Documents of composed prompts and the display of Recipes.
use super::*;
use ArmillaryDrivers::Capabilities::NoteFolders;
use ArmillaryServerPorts::Prompts::{DocumentFault, PromptDocuments};
use async_trait::async_trait;
use base64::Engine;

/// The bytes of an avatar, at most this many.
const AvatarBytes: usize = 65_536;

/// The image bytes of an avatar, checked against its media type.
pub(crate) fn AvatarImage(Avatar: &RecipeAvatar) -> Result<Vec<u8>> {
    let Invalid =
        |Message: &str| Fault::New("Config.Invalid", Message).Param("Field", "Display.Avatar");
    let Bytes = base64::engine::general_purpose::STANDARD
        .decode(&Avatar.Data)
        .map_err(|_| Invalid("The avatar is not base64"))?;
    if Bytes.len() > AvatarBytes {
        return Err(Invalid("The avatar exceeds 64 KiB"));
    }
    let Matches = match Avatar.MediaType.as_str() {
        "image/png" => Bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => Bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/webp" => Bytes.len() >= 12 && &Bytes[..4] == b"RIFF" && &Bytes[8..12] == b"WEBP",
        _ => false,
    };
    if !Matches {
        return Err(Invalid("The avatar's bytes are not of its media type"));
    }
    Ok(Bytes)
}

pub(super) fn CheckAvatar(Avatar: &RecipeAvatar) -> Result<()> {
    AvatarImage(Avatar).map(|_| ())
}

impl ConfigurationService {
    /// A composed prompt names Prompt configurations and files of bases that
    /// read them. Compaction prompts reference one Prompt, which their
    /// checkpoints record.
    pub(super) async fn CheckComposition(
        &self,
        Purpose: &str,
        Binding: &PromptBinding,
    ) -> Result<()> {
        let Some(Parts) = &Binding.Parts else {
            return Ok(());
        };
        if matches!(Purpose, "Compact" | "CompactChunk") {
            return Err(Fault::New(
                "Config.Invalid",
                "A compaction prompt references one Prompt",
            )
            .Param("Purpose", Purpose));
        }
        for Part in Parts {
            if let Some(Reference) = &Part.Prompt {
                let Prompt: PromptDefinition = Decode(
                    &self
                        .Store
                        .ResolvedConfig(
                            "Prompts",
                            &ConfigRef {
                                Id: Reference.Id.clone(),
                            },
                        )
                        .await?,
                )?;
                ArmillaryServerPorts::Prompts::Select(&Prompt, Reference.Language.as_deref())?;
            }
            if let Some(Document) = &Part.Document {
                ArmillaryServerPorts::Prompts::DocumentPath(&Document.Base.Id, &Document.Path)?;
                self.DocumentBase(&Document.Base).await?;
            }
        }
        Ok(())
    }

    /// The knowledge base a document part names, when it can read files.
    async fn DocumentBase(&self, Base: &ConfigRef) -> Result<ResolvedCapability> {
        let Refused =
            |Message: &str| Fault::New("Config.Invalid", Message).Param("Base", Base.Id.as_str());
        let Binding: CapabilityBinding = Decode(
            &self
                .Store
                .ResolvedConfig("CapabilityBindings", Base)
                .await?,
        )?;
        if Binding.Capability.Id != crate::CapabilityRouting::Retrieval {
            return Err(Refused("A document part names a knowledge base"));
        }
        let Capability: CapabilityDefinition = Decode(
            &self
                .Store
                .ResolvedConfig("Capabilities", &Binding.Capability)
                .await?,
        )?;
        let Instance = ArmillaryServerPorts::Configuration::BindingInstance(
            Decode(
                &self
                    .Store
                    .ResolvedConfig("Instances", &Binding.Instance)
                    .await?,
            )?,
            Some(&Binding.Capability.Id),
        );
        if !Knowledge::Notes::Notes::ReadsFiles(&Instance.Driver) {
            return Err(Refused("This knowledge base cannot read files"));
        }
        self.Capabilities.PinService(Binding, Capability, Instance)
    }
}

impl ConfigurationService {
    /// The files of the knowledge base `Base` names, at most as many as a list holds.
    pub(super) async fn PromptDocumentFiles(
        &self,
        Base: &ConfigRef,
    ) -> Result<(Vec<String>, bool)> {
        let Resolved = self.DocumentBase(Base).await?;
        self.Notes.Files(&Resolved, 5000).await
    }
}

/// Reads the documents of composed prompts from their bases now.
pub(crate) struct LiveDocuments<'a>(pub &'a ConfigurationService);

#[async_trait]
impl PromptDocuments for LiveDocuments<'_> {
    async fn Read(&self, Base: &ConfigRef, Path: &str) -> Result<(VersionRef, String)> {
        let Fail = |Error: Fault| {
            let Message = Error.Message.clone();
            DocumentFault(&Base.Id, Path, &Message).Param("Reason", Error.Code)
        };
        let Resolved = self.0.DocumentBase(Base).await.map_err(Fail)?;
        let Text = self
            .0
            .Notes
            .Document(
                &Resolved,
                Path,
                ArmillaryServerPorts::Prompts::DocumentBytes as u64,
            )
            .await
            .map_err(Fail)?;
        Ok((
            VersionRef {
                Id: Resolved.Binding.Id.clone(),
                Revision: Resolved.Binding.Revision,
            },
            Text,
        ))
    }
}

/// The composed prompts a frozen Session read; resolving it again keeps them.
pub(crate) struct FrozenDocuments<'a> {
    Prompts: BTreeMap<String, &'a PromptSnapshot>,
}
impl<'a> FrozenDocuments<'a> {
    pub(crate) fn Of(Snapshot: &'a SessionSnapshot) -> Self {
        let mut Prompts: BTreeMap<String, &PromptSnapshot> = Snapshot
            .Prompts
            .iter()
            .map(|(Purpose, Prompt)| (Purpose.clone(), Prompt))
            .collect();
        // Outer instructions rewrite the system text; the Recipe's own part keeps it.
        if let Some(Part) = Snapshot
            .Settings
            .iter()
            .flat_map(|Settings| &Settings.Instructions)
            .find(|Part| Part.Level == "Recipe")
        {
            Prompts.insert("System".into(), &Part.Prompt);
        }
        for (Alias, Agent) in Snapshot.AgentDefinitions.iter().flatten() {
            if let Some(Prompt) = &Agent.Prompt {
                Prompts.insert(format!("Agent:{Alias}"), Prompt);
            }
            if let Some(Prompt) = &Agent.SourceMemoryPrompt {
                Prompts.insert(format!("SourceMemoryPrompt:{Alias}"), Prompt);
            }
        }
        Self { Prompts }
    }
}

#[async_trait]
impl PromptDocuments for FrozenDocuments<'_> {
    async fn Read(&self, Base: &ConfigRef, Path: &str) -> Result<(VersionRef, String)> {
        Err(DocumentFault(
            &Base.Id,
            Path,
            "The frozen Session did not read this document",
        ))
    }
    fn Frozen(&self, Purpose: &str) -> Option<&PromptSnapshot> {
        self.Prompts
            .get(Purpose)
            .copied()
            .filter(|Prompt| Prompt.Parts.is_some())
    }
}
