//! Markdown notes, of a folder or copied from a service. The Host indexes them
//! and searches its own index; these drivers state what an instance and a
//! binding may hold.
use super::*;
use ArmillaryProtocol::VersionRef;
use std::path::{Component, Path, PathBuf};
use tokio_util::sync::CancellationToken;

/// A note passage a search found.
pub struct NotePassage {
    pub text: String,
    /// The note's title.
    pub title: String,
    /// The note's file, and the headings the passage stands under.
    pub location: String,
    pub url: Option<String>,
    pub score: f64,
}
/// The Host's side of notes: their indexes and what they hold.
#[async_trait::async_trait]
pub trait NoteFolders: Send + Sync {
    async fn search(
        &self,
        resolved: &ResolvedCapability,
        query: &str,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<NotePassage>>;
    /// The folders below an instance's root, and the state of its indexes.
    async fn observe(&self, instance: &BackendInstance) -> Result<Value>;
}
/// Where the notes of a driver come from.
#[async_trait::async_trait]
pub trait NoteSource: Send + Sync {
    const ID: &'static str;
    const FAMILY: &'static str;
    /// Checks the driver's own part of an instance.
    fn instance(&self, instance: &BackendInstance) -> Result<()>;
    /// Asks the source whether it is up.
    async fn reach(&self, _instance: &BackendInstance) -> Result<()> {
        Ok(())
    }
}
/// The driver of the notes of one source.
pub struct NoteDriver<S> {
    pub source: S,
    pub folders: Arc<dyn NoteFolders>,
}
/// Notes in a folder of the Host.
pub struct Markdown;

/// The folder a `file:` address names.
pub fn noteRoot(endpoint: &str) -> Result<PathBuf> {
    url::Url::parse(endpoint)
        .ok()
        .filter(|url| url.scheme() == "file" && url.query().is_none() && url.fragment().is_none())
        .and_then(|url| url.to_file_path().ok())
        .filter(|path| path.parent().is_some())
        .ok_or_else(|| {
            Fault::new(
                "instance.endpoint",
                "Endpoint must be the file: address of a folder",
            )
        })
}
/// What a binding searches and with which models.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NoteSelection {
    /// Folders below the root; the whole root when empty.
    pub folders: Vec<String>,
    pub embedding: Option<VersionRef>,
    pub rerank: Option<VersionRef>,
}
impl NoteSelection {
    pub fn parse(parameters: &Value) -> Result<Self> {
        let parameters = parameters
            .as_object()
            .ok_or_else(|| Fault::new("binding.parameters", "Parameters must be an object"))?;
        let mut selection = Self::default();
        for (key, value) in parameters {
            let refused = || unsupportedParameter(key);
            match key.as_str() {
                "folders" => {
                    selection.folders = value
                        .as_array()
                        .filter(|items| (1..=64).contains(&items.len()))
                        .and_then(|items| items.iter().map(folder).collect())
                        .ok_or_else(refused)?;
                }
                "embedding" => selection.embedding = Some(reference(value).ok_or_else(refused)?),
                "rerank" => selection.rerank = Some(reference(value).ok_or_else(refused)?),
                _ if knowledgeParameter(key, value) => {}
                _ => return Err(refused()),
            }
        }
        Ok(selection)
    }
    /// Whether the note at a path below the root is searched.
    pub fn holds(&self, path: &str) -> bool {
        self.folders.is_empty()
            || self.folders.iter().any(|folder| {
                path.strip_prefix(folder.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
            })
    }
}
/// A path below the root, of names that are not hidden.
fn folder(value: &Value) -> Option<String> {
    let text = value.as_str().filter(|text| text.len() <= 1024)?;
    let names: Option<Vec<&str>> = Path::new(text)
        .components()
        .map(|part| match part {
            Component::Normal(name) => name.to_str().filter(|name| !name.starts_with('.')),
            _ => None,
        })
        .collect();
    names
        .filter(|names| !names.is_empty())
        .map(|names| names.join("/"))
}
fn reference(value: &Value) -> Option<VersionRef> {
    ArmillaryProtocol::ValidateDocument("VersionRef", value).ok()?;
    serde_json::from_value(value.clone()).ok()
}

impl NoteSource for Markdown {
    const ID: &'static str = "Markdown";
    const FAMILY: &'static str = "markdown";
    fn instance(&self, instance: &BackendInstance) -> Result<()> {
        noteRoot(&instance.endpoint)?;
        if !(1..=ArmillaryCore::Limits::RESOURCE_GROUP_CAPACITY).contains(&instance.maxConcurrency)
            || instance.resourceGroup.is_empty()
        {
            return Err(Fault::new(
                "instance.capacity",
                "Resource capacity is outside its bounds",
            ));
        }
        if instance
            .parameters
            .as_object()
            .is_none_or(|parameters| !parameters.is_empty())
        {
            return Err(Fault::new(
                "instance.parameters",
                "A note folder takes no instance parameters",
            ));
        }
        Ok(())
    }
}
impl<S: NoteSource> NoteDriver<S> {
    fn instance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != S::ID {
            return Err(Fault::new(
                "driver.missing",
                "Instance selects a different driver",
            ));
        }
        self.source.instance(instance)
    }
    async fn answer(
        &self,
        cancel: &CancellationToken,
        resolved: &ResolvedCapability,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        let (query, limit) = retrieval(input, &resolved.binding.parameters)?;
        let found = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Fault::cancelled()),
            found = self.folders.search(resolved, query, limit as usize, cancel) => found?,
        };
        let passages: Vec<_> = found
            .iter()
            .take(limit as usize)
            .filter_map(|found| {
                passage(
                    &found.text,
                    Some(&found.title),
                    Some(&found.location),
                    found.url.as_deref(),
                    Some(found.score),
                )
            })
            .collect();
        Ok(CapabilityOutput {
            summary: json!({"passages":passages.len()}),
            data: json!({"passages":passages}),
            usage: json!({}),
            artifacts: vec![],
        })
    }
}
#[async_trait::async_trait]
impl<S: NoteSource> CapabilityDriver for NoteDriver<S> {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            modelRecipes: None,
            id: S::ID.into(),
            family: Some(S::FAMILY.into()),
            version: "1.0.0".into(),
            protocol: S::ID.into(),
            capabilities: vec!["text.retrieve".into()],
            remoteCancellation: false,
            instanceParametersSchema: Some(crate::Configuration::instanceParameters(&[])),
            modelParametersSchema: None,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:armillaryCapabilities", S::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        self.instance(instance)
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.instance(instance)?;
        self.source.reach(instance).await?;
        let mut observation = json!({"reachable":true,"models":[],"capabilitiesVerified":false,"driver":instance.driver});
        if let Value::Object(entries) = self.folders.observe(instance).await? {
            for (key, value) in entries {
                observation[key] = value;
            }
        }
        Ok(observation)
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.instance(&resolved.instance)?;
        if resolved.capability.id != "text.retrieve"
            || resolved.capability.version != "1.0.0"
            || resolved.capability.streaming
            || resolved.capability.sideEffect != SideEffect::None
        {
            return Err(Fault::new(
                "capability.unsupported",
                "Driver does not implement this capability version or effect",
            ));
        }
        NoteSelection::parse(&resolved.binding.parameters).map(|_| ())
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        retrieval(input, &resolved.binding.parameters)?;
        Ok(ArmillaryCore::StableJson::digest(&json!({
            "endpoint":resolved.instance.endpoint,
            "parameters":resolved.binding.parameters,
            "input":input
        })))
    }
    fn supportsService(&self) -> bool {
        true
    }
    async fn invoke(
        &self,
        context: &ArmillaryCore::SessionContext,
        resolved: &ResolvedCapability,
        _callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.answer(&context.control.cancel, resolved, input).await
    }
    async fn invokeService(
        &self,
        cancel: &CancellationToken,
        resolved: &ResolvedCapability,
        _workId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.answer(cancel, resolved, input).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn aSelectionHoldsTheNotesOfItsFoldersAndNamesNothingOutsideTheRoot() {
        let selection =
            NoteSelection::parse(&json!({"folders":["Commentarii","Scripta/测评"],"limit":8}))
                .unwrap();
        assert!(selection.holds("Commentarii/服务运维/a.md"));
        assert!(selection.holds("Scripta/测评/b.md"));
        assert!(!selection.holds("Scripta/文稿/c.md"));
        assert!(!selection.holds("Commentarii.md"));
        assert!(NoteSelection::default().holds("a.md"));
        for path in ["", "/etc", "../x", "a/../b", ".git", "a/.obsidian"] {
            assert!(NoteSelection::parse(&json!({"folders":[path]})).is_err());
        }
    }
    #[test]
    fn aNoteFolderIsNamedByItsFileAddress() {
        assert_eq!(
            noteRoot("file:///opt/%E5%BA%93").unwrap(),
            PathBuf::from("/opt/库")
        );
        for address in ["file:///", "http://127.0.0.1/opt", "/opt/x", "file:///a?b"] {
            assert!(noteRoot(address).is_err(), "{address}");
        }
    }
}
