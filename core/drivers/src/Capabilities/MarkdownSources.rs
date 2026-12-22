//! Markdown notes, of a folder or copied from a service. The Host indexes them
//! and searches its own index; these drivers state what an instance and a
//! binding may hold.
use super::*;
use ArmillaryProtocol::ConfigRef;
use std::path::{Component, Path, PathBuf};
use tokio_util::sync::CancellationToken;

/// A note passage a search found.
pub struct NotePassage {
    pub Text: String,
    /// The note's title.
    pub Title: String,
    /// The note's file, and the headings the passage stands under.
    pub Location: String,
    pub Url: Option<String>,
    pub Score: f64,
    /// The first and last line of the passage in its file.
    pub Lines: Option<(u64, u64)>,
}
/// The Host's side of notes: their indexes and what they hold.
#[async_trait::async_trait]
pub trait NoteFolders: Send + Sync {
    async fn Search(
        &self,
        Resolved: &ResolvedCapability,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<Vec<NotePassage>>;
    /// The folders below an instance's root, and the state of its indexes.
    async fn Observe(&self, Instance: &BackendInstance) -> Result<Value>;
    /// Passages that hold the query verbatim, and whether every file was read.
    async fn Exact(
        &self,
        Resolved: &ResolvedCapability,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<(Vec<NotePassage>, bool)>;
    /// Lines of a file of a base, as a `KnowledgeReadResult` without its base.
    async fn Read(
        &self,
        Resolved: &ResolvedCapability,
        Path: &str,
        Lines: (Option<u64>, Option<u64>),
    ) -> Result<Value>;
    /// The whole text of a file of a base, at most `Limit` bytes.
    async fn Document(
        &self,
        Resolved: &ResolvedCapability,
        Path: &str,
        Limit: u64,
    ) -> Result<String>;
}
/// Where the notes of a driver come from.
#[async_trait::async_trait]
pub trait NoteSource: Send + Sync {
    const Id: &'static str;
    const Family: &'static str;
    /// Whether its bases select projects of code rather than folders of notes.
    const Repositories: bool = false;
    /// Checks the driver's own part of an instance.
    fn Instance(&self, Instance: &BackendInstance) -> Result<()>;
    /// Asks the source whether it is up.
    async fn Reach(&self, _Instance: &BackendInstance) -> Result<()> {
        Ok(())
    }
}
/// The driver of the notes of one source.
pub struct NoteDriver<S> {
    pub Source: S,
    pub Folders: Arc<dyn NoteFolders>,
}
/// Notes in a folder of the Host.
pub struct Markdown;

/// The folder a `file:` address names.
pub fn NoteRoot(Endpoint: &str) -> Result<PathBuf> {
    url::Url::parse(Endpoint)
        .ok()
        .filter(|Url| Url.scheme() == "file" && Url.query().is_none() && Url.fragment().is_none())
        .and_then(|Url| Url.to_file_path().ok())
        .filter(|Path| Path.parent().is_some())
        .ok_or_else(|| {
            Fault::New(
                "Instance.Endpoint",
                "Endpoint must be the file: address of a folder",
            )
        })
}
/// The folders of a copy of code projects that hold their wikis and their
/// snippets. A namespace of GitLab cannot start with `-`.
pub const WikiFolder: &str = "-wiki";
pub const SnippetFolder: &str = "-snippets";

/// What a binding searches and with which models.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NoteSelection {
    /// Folders below the root; the whole root when empty. In a copy of
    /// projects, folders of them that limit what of their code is searched.
    pub Folders: Vec<String>,
    /// Projects and groups of projects, by their paths.
    pub Projects: Vec<String>,
    pub Groups: Vec<String>,
    /// Whether the wikis and the snippets of the projects are searched.
    pub Wiki: bool,
    pub Snippets: bool,
    pub Embedding: Option<ConfigRef>,
    pub Rerank: Option<ConfigRef>,
}
impl NoteSelection {
    pub fn Parse(Parameters: &Value) -> Result<Self> {
        let Parameters = Parameters
            .as_object()
            .ok_or_else(|| Fault::New("Binding.Parameters", "Parameters must be an object"))?;
        let mut Selection = Self::default();
        for (Key, Value) in Parameters {
            let Refused = || UnsupportedParameter(Key);
            match Key.as_str() {
                "Folders" => {
                    Selection.Folders = Value
                        .as_array()
                        .filter(|Items| (1..=64).contains(&Items.len()))
                        .and_then(|Items| Items.iter().map(Folder).collect())
                        .ok_or_else(Refused)?;
                }
                "Projects" | "Groups" => {
                    let Paths: Vec<String> = Value
                        .as_array()
                        .filter(|Items| (1..=256).contains(&Items.len()))
                        .and_then(|Items| Items.iter().map(Folder).collect())
                        .ok_or_else(Refused)?;
                    if Key == "Projects" {
                        Selection.Projects = Paths;
                    } else {
                        Selection.Groups = Paths;
                    }
                }
                "Wiki" => Selection.Wiki = Value.as_bool().ok_or_else(Refused)?,
                "Snippets" => Selection.Snippets = Value.as_bool().ok_or_else(Refused)?,
                "Embedding" => Selection.Embedding = Some(Reference(Value).ok_or_else(Refused)?),
                "Rerank" => Selection.Rerank = Some(Reference(Value).ok_or_else(Refused)?),
                _ if KnowledgeParameter(Key, Value) => {}
                _ => return Err(Refused()),
            }
        }
        Ok(Selection)
    }
    /// Whether it selects projects of code.
    pub fn Repositories(&self) -> bool {
        !self.Projects.is_empty() || !self.Groups.is_empty()
    }
    /// The projects and groups whose copies it searches.
    fn Selected(&self) -> impl Iterator<Item = &String> {
        self.Projects.iter().chain(&self.Groups)
    }
    /// Whether the note at a path below the root is searched.
    pub fn Holds(&self, Path: &str) -> bool {
        let Under = |Path: &str, Folder: &String| {
            Path.strip_prefix(Folder.as_str())
                .is_some_and(|Rest| Rest.starts_with('/'))
        };
        if !self.Repositories() {
            return self.Folders.is_empty()
                || self.Folders.iter().any(|Folder| Under(Path, Folder));
        }
        if let Some(Rest) = Path
            .strip_prefix(WikiFolder)
            .and_then(|Rest| Rest.strip_prefix('/'))
        {
            return self.Wiki && self.Selected().any(|Project| Under(Rest, Project));
        }
        if let Some(Rest) = Path
            .strip_prefix(SnippetFolder)
            .and_then(|Rest| Rest.strip_prefix('/'))
        {
            return self.Snippets && self.Selected().any(|Project| Under(Rest, Project));
        }
        self.Selected().any(|Project| Under(Path, Project))
            && (self.Folders.is_empty() || self.Folders.iter().any(|Folder| Under(Path, Folder)))
    }
    /// The folders a walk of the root starts from; the root itself when empty.
    pub fn Starts(&self) -> Vec<String> {
        if !self.Repositories() {
            return self.Folders.clone();
        }
        let mut Starts: Vec<String> = if self.Folders.is_empty() {
            self.Selected().cloned().collect()
        } else {
            self.Folders.clone()
        };
        for (Wanted, Folder) in [(self.Wiki, WikiFolder), (self.Snippets, SnippetFolder)] {
            if Wanted {
                Starts.extend(self.Selected().map(|Project| format!("{Folder}/{Project}")));
            }
        }
        Starts.sort();
        Starts.dedup();
        Starts
    }
}
/// A path below the root, of names that are not hidden.
fn Folder(Value: &Value) -> Option<String> {
    let Text = Value.as_str().filter(|Text| Text.len() <= 1024)?;
    let Names: Option<Vec<&str>> = Path::new(Text)
        .components()
        .map(|Part| match Part {
            Component::Normal(Name) => Name.to_str().filter(|Name| !Name.starts_with('.')),
            _ => None,
        })
        .collect();
    Names
        .filter(|Names| !Names.is_empty())
        .map(|Names| Names.join("/"))
}
/// A model named by ID, as configurations store it; the Host resolves its newest revision.
fn Reference(Value: &Value) -> Option<ConfigRef> {
    ArmillaryProtocol::ValidateDocument("ConfigRef", Value).ok()?;
    serde_json::from_value(Value.clone()).ok()
}

impl NoteSource for Markdown {
    const Id: &'static str = "Markdown";
    const Family: &'static str = "Markdown";
    fn Instance(&self, Instance: &BackendInstance) -> Result<()> {
        NoteRoot(&Instance.Endpoint)?;
        if !(1..=ArmillaryServerPorts::Limits::ResourceGroupCapacity)
            .contains(&Instance.MaxConcurrency)
            || Instance.ResourceGroup.is_empty()
        {
            return Err(Fault::New(
                "Instance.Capacity",
                "Resource capacity is outside its bounds",
            ));
        }
        if Instance
            .Parameters
            .as_object()
            .is_none_or(|Parameters| !Parameters.is_empty())
        {
            return Err(Fault::New(
                "Instance.Parameters",
                "A note folder takes no instance parameters",
            ));
        }
        Ok(())
    }
}
impl<S: NoteSource> NoteDriver<S> {
    /// Lines of a file: `{"Read":{"Path","StartLine"?,"EndLine"?}}`.
    async fn ReadLines(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Read: &Value,
    ) -> Result<CapabilityOutput> {
        let Line = |Key: &str| -> Result<Option<u64>> {
            match Read.get(Key) {
                None => Ok(None),
                Some(Value) => Value
                    .as_u64()
                    .filter(|Line| *Line >= 1)
                    .map(Some)
                    .ok_or_else(|| InvalidInput("Lines are counted from 1")),
            }
        };
        if Input.as_object().is_none_or(|Object| Object.len() != 1)
            || Read.as_object().is_none_or(|Object| {
                Object
                    .keys()
                    .any(|Key| !["Path", "StartLine", "EndLine"].contains(&Key.as_str()))
            })
        {
            return Err(InvalidInput("A read names a path and its lines"));
        }
        let Path = Text(&Read["Path"])?;
        let Data = self
            .Folders
            .Read(Resolved, Path, (Line("StartLine")?, Line("EndLine")?))
            .await?;
        Ok(CapabilityOutput {
            Summary: json!({"Lines":(Data["EndLine"].as_u64().unwrap_or(0) + 1).saturating_sub(Data["StartLine"].as_u64().unwrap_or(1))}),
            Data,
            Usage: json!({}),
            Artifacts: vec![],
        })
    }
    fn Instance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != S::Id {
            return Err(Fault::New(
                "Driver.Missing",
                "Instance selects a different driver",
            ));
        }
        self.Source.Instance(Instance)
    }
    async fn Answer(
        &self,
        Cancel: &CancellationToken,
        Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        if let Some(Read) = Input.get("Read") {
            return self.ReadLines(Resolved, Input, Read).await;
        }
        let Exact = Input.get("Exact") == Some(&Value::Bool(true));
        let mut Asked = Input.clone();
        if let Some(Asked) = Asked.as_object_mut() {
            Asked.remove("Exact");
        }
        let (Query, Limit) = Retrieval(&Asked, &Resolved.Binding.Parameters)?;
        let (Found, Complete) = tokio::select! {
            biased;
            _ = Cancel.cancelled() => return Err(Fault::Cancelled()),
            Found = async {
                if Exact {
                    self.Folders.Exact(Resolved, Query, Limit as usize, Cancel).await
                } else {
                    self.Folders
                        .Search(Resolved, Query, Limit as usize, Cancel)
                        .await
                        .map(|Found| (Found, true))
                }
            } => Found?,
        };
        let Passages: Vec<_> = Found
            .iter()
            .take(Limit as usize)
            .filter_map(|Found| {
                Passage(
                    &Found.Text,
                    Some(&Found.Title),
                    Some(&Found.Location),
                    Found.Url.as_deref(),
                    Some(Found.Score),
                )
                .map(|mut Value| {
                    if let Some((Start, End)) = Found.Lines {
                        Value["StartLine"] = json!(Start);
                        Value["EndLine"] = json!(End);
                    }
                    Value
                })
            })
            .collect();
        Ok(CapabilityOutput {
            Summary: json!({"Passages":Passages.len()}),
            Data: if Complete {
                json!({"Passages":Passages})
            } else {
                json!({"Passages":Passages,"Incomplete":true})
            },
            Usage: json!({}),
            Artifacts: vec![],
        })
    }
}
#[async_trait::async_trait]
impl<S: NoteSource> CapabilityDriver for NoteDriver<S> {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::KnowledgeSource
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            ModelRecipes: None,
            Id: S::Id.into(),
            Family: Some(S::Family.into()),
            Version: "1.0.0".into(),
            Protocol: S::Id.into(),
            Capabilities: vec!["Text.Retrieve".into()],
            RemoteCancellation: false,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:armillaryCapabilities", S::Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        self.Instance(Instance)
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Instance(Instance)?;
        self.Source.Reach(Instance).await?;
        let mut Observation = json!({"Reachable":true,"Models":[],"CapabilitiesVerified":false,"Driver":Instance.Driver});
        if let Value::Object(Entries) = self.Folders.Observe(Instance).await? {
            for (Key, Value) in Entries {
                Observation[Key] = Value;
            }
        }
        Ok(Observation)
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.Instance(&Resolved.Instance)?;
        if Resolved.Capability.Id != "Text.Retrieve"
            || Resolved.Capability.Version != "1.0.0"
            || Resolved.Capability.Streaming
            || Resolved.Capability.SideEffect != SideEffect::None
        {
            return Err(Fault::New(
                "Capability.Unsupported",
                "Driver does not implement this capability version or effect",
            ));
        }
        let Selection = NoteSelection::Parse(&Resolved.Binding.Parameters)?;
        let Kept = Selection.Projects.is_empty()
            && Selection.Groups.is_empty()
            && !Selection.Wiki
            && !Selection.Snippets;
        if S::Repositories != !Kept || S::Repositories && !Selection.Repositories() {
            return Err(Fault::New(
                "Binding.Parameters",
                if S::Repositories {
                    "A base of code selects projects or groups"
                } else {
                    "A base of notes selects folders"
                },
            ));
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        // A read names a file and is checked when it runs; a search may also
        // ask for the query verbatim.
        if Input.get("Read").is_none() {
            let mut Asked = Input.clone();
            if let Some(Asked) = Asked.as_object_mut() {
                Asked.remove("Exact");
            }
            Retrieval(&Asked, &Resolved.Binding.Parameters)?;
        }
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Endpoint":Resolved.Instance.Endpoint,
            "Parameters":Resolved.Binding.Parameters,
            "Input":Input
        })))
    }
    fn SupportsService(&self) -> bool {
        true
    }
    async fn Invoke(
        &self,
        Context: &ArmillaryServerPorts::SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Answer(&Context.Control.Cancel, Resolved, Input).await
    }
    async fn InvokeService(
        &self,
        Cancel: &CancellationToken,
        Resolved: &ResolvedCapability,
        _WorkId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Answer(Cancel, Resolved, Input).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn ASelectionHoldsTheNotesOfItsFoldersAndNamesNothingOutsideTheRoot() {
        let Selection =
            NoteSelection::Parse(&json!({"Folders":["Commentarii","Scripta/测评"],"Limit":8}))
                .unwrap();
        assert!(Selection.Holds("Commentarii/服务运维/a.md"));
        assert!(Selection.Holds("Scripta/测评/b.md"));
        assert!(!Selection.Holds("Scripta/文稿/c.md"));
        assert!(!Selection.Holds("Commentarii.md"));
        assert!(NoteSelection::default().Holds("a.md"));
        for Path in ["", "/etc", "../x", "a/../b", ".git", "a/.obsidian"] {
            assert!(NoteSelection::Parse(&json!({"Folders":[Path]})).is_err());
        }
    }
    #[test]
    fn ANoteFolderIsNamedByItsFileAddress() {
        assert_eq!(
            NoteRoot("file:///opt/%E5%BA%93").unwrap(),
            PathBuf::from("/opt/库")
        );
        for Address in ["file:///", "http://127.0.0.1/opt", "/opt/x", "file:///a?b"] {
            assert!(NoteRoot(Address).is_err(), "{Address}");
        }
    }
}
