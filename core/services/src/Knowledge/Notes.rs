//! Knowledge bases of notes kept in folders, or of pages the Host copies to
//! one. It reads the folders, keeps an index of each base as its notes change,
//! and answers searches from it.
use super::*;
use crate::CapabilityRouting::CapabilityInvocation;
use crate::Knowledge::MemoryEmbedding::EmbeddingBatch;
use ArmillaryDrivers::Capabilities::{
    GitLab, Markdown, NoteFolders, NotePassage, NoteRoot, NoteSelection, NoteSource, Notion,
};
use ArmillaryMemoryIndex::{
    CodeChunker, CodeLanguage, EmbeddedIndex, IdentifierWords, StructureChunker,
};
use ArmillaryServerPorts::{
    Gateway::Ledger::{CapabilityCallId, DispatchAuthority},
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
    MemoryQuery::Rerank,
    MemoryRetrieval::{Fuse, FusedCandidate, FusionPlan},
};
use std::collections::{BTreeSet, HashMap};
use std::sync::RwLock;
use std::time::SystemTime;
use tokio::time::Instant;

/// Bytes of the largest note an index takes.
const NoteBytes: u64 = 2_097_152;
/// Rows written to an index at a time.
const RowCount: usize = 64;
/// Candidates each search of an index contributes, and how many are ranked.
const CandidateCount: usize = 50;
const RankedCount: usize = 30;
/// How long a base whose upkeep failed waits before it is tried again.
const RetryInterval: Duration = Duration::from_secs(30);

fn ReadNote(Path: &Path) -> std::io::Result<String> {
    Ok(String::from_utf8_lossy(&std::fs::read(Path)?).into_owned())
}
fn IsNote(Name: &str) -> bool {
    Path::new(Name)
        .extension()
        .is_some_and(|Extension| Extension == "md" || Extension == "markdown")
}
/// Where the notes of a base come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// A folder of the Memory.
    Folder,
    /// Pages the Host copies.
    Pages,
    /// Projects of code the Host copies; every file of the copy is taken.
    Repos,
}
impl Kind {
    fn Of(Driver: &str) -> Option<Self> {
        match Driver {
            Markdown::Id => Some(Self::Folder),
            Notion::Id => Some(Self::Pages),
            GitLab::Id => Some(Self::Repos),
            _ => None,
        }
    }
}
type Stamp = (SystemTime, u64);
/// The notes below a root, by their path, with when each last changed. Links
/// and hidden names are passed over.
fn Walk(
    Root: &Path,
    Selection: &NoteSelection,
    Every: bool,
) -> std::io::Result<BTreeMap<String, Stamp>> {
    let mut Found = BTreeMap::new();
    let Starts = Selection.Starts();
    let mut Pending: Vec<String> = if Starts.is_empty() {
        vec![String::new()]
    } else {
        Starts
    };
    // A root that is gone leaves the index as it is.
    std::fs::read_dir(Root)?;
    while let Some(Folder) = Pending.pop() {
        let Entries = match std::fs::read_dir(Root.join(&Folder)) {
            Ok(Entries) => Entries,
            Err(Error)
                if matches!(
                    Error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                ) =>
            {
                continue;
            }
            Err(Error) => return Err(Error),
        };
        for Entry in Entries {
            let Entry = Entry?;
            let Some(Name) = Entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if Name.starts_with('.') {
                continue;
            }
            let Path = if Folder.is_empty() {
                Name.clone()
            } else {
                format!("{Folder}/{Name}")
            };
            let Kind = Entry.file_type()?;
            if Kind.is_dir() {
                Pending.push(Path);
            } else if Kind.is_file()
                && (Every || IsNote(&Name))
                && (!Selection.Repositories() || Selection.Holds(&Path))
            {
                // A file removed since it was listed is no longer a note.
                let Ok(Metadata) = Entry.metadata() else {
                    continue;
                };
                let Changed = Metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                Found.insert(Path, (Changed, Metadata.len()));
            }
        }
    }
    Ok(Found)
}
fn Unreadable(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Notes.Unreadable", Error.to_string())
}
pub(crate) async fn Blocking<T: Send + 'static>(
    Work: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(Work).await.map_err(Unreadable)
}

/// What a note is found under: its path without the extension, one name after
/// another, the title of a copied page, or the path of a file of code.
fn Names(Path: &str, Kind: Kind) -> Vec<String> {
    if Kind == Kind::Repos {
        return vec![Path.to_owned()];
    }
    if Kind == Kind::Pages {
        let (_, Title) = Pages::Named(Path);
        return (!Title.is_empty())
            .then(|| Title.to_owned())
            .into_iter()
            .collect();
    }
    let Stem = Path.rsplit_once('.').map_or(Path, |(Stem, _)| Stem);
    Stem.split('/').map(str::to_owned).collect()
}
fn SourceId(Path: &str) -> String {
    ArmillaryServerPorts::Digest(Path.as_bytes())
}
/// The index rows of one note, found under its path and its headings.
fn Rows(
    Target: &IndexTarget,
    Path: &str,
    Folders: &[String],
    Content: String,
    Kind: Kind,
) -> Result<Vec<IndexRow>> {
    if Content.trim().is_empty() {
        return Ok(vec![]);
    }
    let Id = SourceId(Path);
    let Document: MemorySourceDocument = serde_json::from_value(json!({
        "Version": {
            "Source": {"Space":Target.Space,"SourceId":Id,"Revision":1,"Epoch":1,"Digest":ArmillaryServerPorts::Digest(Content.as_bytes())},
            "State": "Active",
            "Actor": "External",
            "Provenance": {"Kind":"Document","RecordId":Id},
            "MediaType": if Kind != Kind::Repos || IsNote(Path) { "text/markdown" } else { "text/plain" },
            "Bytes": Content.len()
        },
        "Content": Content
    }))
    .map_err(Invalid)?;
    let Language = (Kind == Kind::Repos)
        .then(|| CodeLanguage::OfPath(Path))
        .flatten();
    let Plan = match Language {
        Some(Language) => CodeChunker(Language).Chunk(&Document, &Target.Spec.Chunking)?,
        None => StructureChunker.Chunk(&Document, &Target.Spec.Chunking)?,
    };
    Ok(Plan
        .Chunks
        .into_iter()
        .filter(|Chunk| !Chunk.Text.trim().is_empty())
        .map(|mut Chunk| {
            Chunk.Reference.HeadingPath = Folders
                .iter()
                .cloned()
                .chain(Chunk.Reference.HeadingPath)
                .take(16)
                .collect();
            // Code is also found by the words its identifiers join.
            let Terms = Language
                .map(|_| IdentifierWords(&Chunk.Text, 1024))
                .filter(|Words| !Words.is_empty());
            IndexRow {
                Chunk: Chunk.Reference,
                Text: Chunk.Text,
                Actor: Document.Version.Actor.clone(),
                Kind: Document.Version.Provenance.Kind.clone(),
                Vector: None,
                Terms,
            }
        })
        .collect())
}

/// What an index is built from.
#[derive(Clone)]
struct Plan {
    Instance: String,
    Root: PathBuf,
    Kind: Kind,
    /// The address of the service, for links to files of copied projects.
    Endpoint: String,
    Selection: NoteSelection,
    Target: IndexTarget,
    Embedding: Option<(ResolvedCapability, EmbeddingSpec)>,
}
/// The index a base answers from.
struct Published {
    Snapshot: IndexSnapshot,
    /// Note paths by source ID.
    Paths: HashMap<String, String>,
}
/// What a base's upkeep knows of its folder and its index.
#[derive(Default)]
struct Upkeep {
    /// The rows the index holds, once they have been read.
    Stored: Option<HashMap<String, String>>,
    Notes: BTreeMap<String, Note>,
    /// Rows of current notes the index does not hold yet.
    Pending: BTreeMap<String, IndexRow>,
    /// Whether the published index lacks a change already read.
    Unpublished: bool,
    Retry: Option<Instant>,
}
struct Note {
    Stamp: Stamp,
    Rows: Vec<String>,
}
#[derive(Clone, Default)]
struct Progress {
    Waiting: usize,
    Total: usize,
    Error: Option<String>,
}
struct Base {
    Plan: Plan,
    Upkeep: Mutex<Upkeep>,
    Published: RwLock<Option<Arc<Published>>>,
    Progress: RwLock<Progress>,
}
impl Base {
    fn Published(&self) -> Option<Arc<Published>> {
        self.Published.read().expect("never poisoned").clone()
    }
    fn Report(&self, Progress: Progress) {
        *self.Progress.write().expect("never poisoned") = Progress;
    }
}

/// Why a revision of a base cannot be set up, and when it is tried again.
struct Refusal {
    Instance: String,
    Revision: u64,
    Code: String,
    Retry: Instant,
}

pub(crate) struct Notes {
    Directory: PathBuf,
    pub Pages: Pages::Pages,
    pub Repos: Repos::Repos,
    Memory: Arc<ServiceLink<MemoryService>>,
    Index: tokio::sync::OnceCell<EmbeddedIndex>,
    Bases: RwLock<BTreeMap<String, Arc<Base>>>,
    /// Bases that cannot be set up.
    Refused: RwLock<BTreeMap<String, Refusal>>,
    /// Dimensions of the embedding capabilities in use, by fingerprint.
    Dimensions: Mutex<BTreeMap<String, usize>>,
}
impl Notes {
    pub fn New(DataDir: &Path, Memory: Arc<ServiceLink<MemoryService>>) -> Arc<Self> {
        Arc::new(Self {
            Directory: DataDir.join("knowledge-index"),
            Pages: Pages::Pages::New(DataDir),
            Repos: Repos::Repos::New(DataDir),
            Memory,
            Index: tokio::sync::OnceCell::new(),
            Bases: RwLock::default(),
            Refused: RwLock::default(),
            Dimensions: Mutex::default(),
        })
    }
    async fn Index(&self) -> Result<&EmbeddedIndex> {
        self.Index
            .get_or_try_init(|| EmbeddedIndex::Open(&self.Directory))
            .await
    }
    fn Service(&self) -> Result<Arc<MemoryService>> {
        self.Memory
            .Resolve()
            .ok_or_else(|| Fault::New("Server.Stopping", "The Host is stopping"))
    }
    /// The folder an instance's notes lie in.
    fn Root(&self, Instance: &BackendInstance) -> Result<PathBuf> {
        match Kind::Of(&Instance.Driver) {
            Some(Kind::Pages) => Ok(self.Pages.Root(Instance)),
            Some(Kind::Repos) => Ok(self.Repos.Root(Instance)),
            _ => NoteRoot(&Instance.Endpoint),
        }
    }
    fn Base(&self, Id: &str) -> Option<Arc<Base>> {
        self.Bases.read().expect("never poisoned").get(Id).cloned()
    }
}

/// The authority and identity of one call the Host makes for a base.
fn Owned() -> (DispatchAuthority, String) {
    let Operation = ArmillaryServerPorts::Id();
    (
        DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                SessionId: None,
                Kind: "Host".into(),
                OperationId: Operation.clone(),
            }),
            Fence: None,
        },
        Operation,
    )
}

impl MemoryService {
    pub(crate) fn StartNotes(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let mut Timer =
            tokio::time::interval(crate::WakeTimers::Period(self.Config.Intervals.NoteScanMs));
        Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        self.Tasks.spawn(async move {
            let mut Reported = String::new();
            loop {
                tokio::select! {biased; _=Shutdown.cancelled()=>return, _=Timer.tick()=>{}}
                let Some(Memory) = Weak.upgrade() else { return };
                let Result = tokio::select! {
                    biased;
                    _=Shutdown.cancelled()=>return,
                    Result=Memory.UpkeepNotes()=>Result,
                };
                let Failure = Result.err().map_or_else(Default::default, |Error| {
                    format!("{}: {}", Error.Code, Error.Message)
                });
                if Failure != Reported && !Failure.is_empty() {
                    eprintln!("Note index upkeep: {Failure}");
                }
                Reported = Failure;
            }
        });
    }
    /// Follows the configured bases and the notes of each. One base that fails
    /// does not hold up the others.
    async fn UpkeepNotes(&self) -> Result<()> {
        let Changed = self.PlanNotes().await?;
        let Bases: Vec<Arc<Base>> = {
            let Held = self.Notes.Bases.read().expect("never poisoned");
            Held.values().cloned().collect()
        };
        let Complete = self
            .Notes
            .Refused
            .read()
            .expect("never poisoned")
            .is_empty();
        if Changed && Complete && self.Notes.Directory.exists() {
            let Targets: Vec<_> = Bases.iter().map(|Base| Base.Plan.Target.clone()).collect();
            self.Notes.Index().await?.Retain(&Targets).await?;
        }
        let mut Failure = None;
        for Base in Bases {
            if let Err(Error) = self.FollowNotes(&Base).await {
                Failure = Some(Error);
            }
        }
        match Failure {
            Some(Error) => Err(Error),
            None => Ok(()),
        }
    }
    /// Brings the bases in step with the newest configuration, and tells
    /// whether any changed.
    async fn PlanNotes(&self) -> Result<bool> {
        let mut Newest: BTreeMap<String, CapabilityBinding> = BTreeMap::new();
        for Body in self.Store.Configs("CapabilityBindings").await? {
            let Binding: CapabilityBinding = serde_json::from_value(Body).map_err(Invalid)?;
            if Binding.Capability.Id == CapabilityRouting::Retrieval
                && Newest
                    .get(&Binding.Id)
                    .is_none_or(|Held| Held.Revision < Binding.Revision)
            {
                Newest.insert(Binding.Id.clone(), Binding);
            }
        }
        let mut Bases = BTreeMap::new();
        let mut Refused = std::mem::take(&mut *self.Notes.Refused.write().expect("never poisoned"));
        Refused.retain(|Id, Refusal| {
            Refusal.Retry > Instant::now()
                && Newest
                    .get(Id)
                    .is_some_and(|Binding| Binding.Revision == Refusal.Revision)
        });
        for (Id, Binding) in Newest {
            if Refused.contains_key(&Id) {
                if let Some(Held) = self.Notes.Base(&Id) {
                    Bases.insert(Id, Held);
                }
                continue;
            }
            match self.PlanBase(&Binding).await {
                Ok(None) => {}
                Ok(Some(Plan)) => {
                    let Base = match self.Notes.Base(&Id) {
                        Some(Held)
                            if Held.Plan.Target == Plan.Target
                                && Held.Plan.Root == Plan.Root
                                && Held.Plan.Selection == Plan.Selection =>
                        {
                            Held
                        }
                        _ => Arc::new(Base {
                            Plan,
                            Upkeep: Mutex::default(),
                            Published: RwLock::default(),
                            Progress: RwLock::default(),
                        }),
                    };
                    Bases.insert(Id, Base);
                }
                Err(Error) => {
                    // What a base already answers from stays while its setup fails.
                    if let Some(Held) = self.Notes.Base(&Id) {
                        Bases.insert(Id.clone(), Held);
                    }
                    Refused.insert(
                        Id,
                        Refusal {
                            Instance: Binding.Instance.Id.clone(),
                            Revision: Binding.Revision,
                            Code: Error.Code,
                            Retry: Instant::now() + RetryInterval,
                        },
                    );
                }
            }
        }
        *self.Notes.Refused.write().expect("never poisoned") = Refused;
        let mut Held = self.Notes.Bases.write().expect("never poisoned");
        let Changed = Held.len() != Bases.len()
            || Bases
                .iter()
                .any(|(Id, Base)| Held.get(Id).is_none_or(|Prior| !Arc::ptr_eq(Prior, Base)));
        *Held = Bases;
        Ok(Changed)
    }
    /// The plan of a base whose notes lie in a folder; none for any other base.
    async fn PlanBase(&self, Binding: &CapabilityBinding) -> Result<Option<Plan>> {
        let Instance: BackendInstance = serde_json::from_value(
            self.Store
                .ResolvedConfig("Instances", &Binding.Instance)
                .await?,
        )
        .map_err(Invalid)?;
        let Some(Kind) = Kind::Of(&Instance.Driver) else {
            return Ok(None);
        };
        // Pages and projects are indexed once all of them were copied.
        let Ready = match Kind {
            Kind::Folder => true,
            Kind::Pages => self.Notes.Pages.Ready(&Instance)?,
            Kind::Repos => self.Notes.Repos.Ready(&Instance)?,
        };
        if !Ready {
            return Ok(None);
        }
        let Root = self.Notes.Root(&Instance)?;
        let Selection = NoteSelection::Parse(&Binding.Parameters)?;
        let Embedding = match &Selection.Embedding {
            Some(Reference) => {
                let Resolved = self
                    .Configuration
                    .MemoryCapabilityBinding(Reference)
                    .await?;
                let Dimensions = self.EmbeddingDimensions(&Resolved).await?;
                let Spec = EmbeddingSpec::FromResolved(&Resolved, Dimensions)?;
                Some((Resolved, Spec))
            }
            None => None,
        };
        let Target = IndexTarget {
            Space: MemorySpaceIdentity {
                Authority: self.HostId.clone(),
                SpaceId: format!(
                    "notes:{}",
                    ArmillaryServerPorts::Digest(Binding.Id.as_bytes())
                ),
            },
            Generation: ArmillaryServerPorts::Digest(Root.to_string_lossy().as_bytes()),
            Lineage: None,
            Spec: IndexSpec {
                Chunking: Chunking::default(),
                Embedding: Embedding.as_ref().map(|(_, Spec)| Spec.clone()),
            },
        };
        Target.Validate()?;
        Ok(Some(Plan {
            Instance: Instance.Id,
            Root,
            Kind,
            Endpoint: Instance.Endpoint,
            Selection,
            Target,
            Embedding,
        }))
    }
    /// How long the vectors of an embedding capability are, which it tells with
    /// the first text it embeds.
    async fn EmbeddingDimensions(&self, Resolved: &ResolvedCapability) -> Result<usize> {
        let Fingerprint = ArmillaryServerPorts::Digest(
            &ArmillaryServerPorts::StableJson::ToVec(Resolved).map_err(Invalid)?,
        );
        let mut Known = self.Notes.Dimensions.lock().await;
        if let Some(Dimensions) = Known.get(&Fingerprint) {
            return Ok(*Dimensions);
        }
        let (Authority, Operation) = Owned();
        let Output = self
            .Capabilities
            .CallGoverned(
                CapabilityInvocation {
                    Context: None,
                    Authority: &Authority,
                    Consumer: "Knowledge.Embedding",
                    Operation: &Operation,
                    Fingerprint: None,
                },
                Resolved,
                &json!({"Texts":["Armillary"]}),
                &self.Shutdown,
            )
            .await?;
        let Dimensions = Output.Data["Dimensions"]
            .as_u64()
            .ok_or_else(|| Invalid("Embedding result states no dimensions"))?
            as usize;
        Known.insert(Fingerprint, Dimensions);
        Ok(Dimensions)
    }
    async fn FollowNotes(&self, Base: &Base) -> Result<()> {
        let mut Upkeep = Base.Upkeep.lock().await;
        if Upkeep.Retry.is_some_and(|Retry| Retry > Instant::now()) {
            return Ok(());
        }
        Upkeep.Retry = None;
        let Result = self.SyncNotes(Base, &mut Upkeep).await;
        if let Err(Error) = &Result {
            if matches!(
                Error.Code.as_str(),
                "Memory.IndexStorage" | "Memory.IndexInvalid"
            ) {
                // The index is derived: it is built again from the notes.
                *Upkeep = Upkeep::default();
                *Base.Published.write().expect("never poisoned") = None;
                self.Notes.Index().await?.Remove(&Base.Plan.Target).await?;
            }
            Upkeep.Retry = Some(Instant::now() + RetryInterval);
            let mut Progress = Base.Progress.read().expect("never poisoned").clone();
            Progress.Error = Some(Error.Code.clone());
            Base.Report(Progress);
        }
        Result
    }
    /// Reads the notes that changed and brings the index in step with them.
    async fn SyncNotes(&self, Base: &Base, Upkeep: &mut Upkeep) -> Result<()> {
        let Plan = &Base.Plan;
        let Index = self.Notes.Index().await?;
        if Upkeep.Stored.is_none() {
            Index.Create(&Plan.Target).await?;
            Upkeep.Stored = Some(Index.Stored(&Plan.Target).await?.into_iter().collect());
            Upkeep.Unpublished = true;
        }
        let Found = {
            let (Root, Selection, Every) = (
                Plan.Root.clone(),
                Plan.Selection.clone(),
                Plan.Kind == Kind::Repos,
            );
            Blocking(move || Walk(&Root, &Selection, Every))
                .await?
                .map_err(Unreadable)?
        };
        let Before = Upkeep.Notes.len();
        Upkeep.Notes.retain(|Path, _| Found.contains_key(Path));
        Upkeep.Unpublished |= Upkeep.Notes.len() != Before;
        let Changed: Vec<(String, Stamp)> = Found
            .into_iter()
            .filter(|(Path, Stamp)| {
                Upkeep
                    .Notes
                    .get(Path)
                    .is_none_or(|Note| Note.Stamp != *Stamp)
            })
            .collect();
        if !Changed.is_empty() {
            let (Root, Target, Kind) = (Plan.Root.clone(), Plan.Target.clone(), Plan.Kind);
            let Read = Blocking(move || {
                Changed
                    .into_iter()
                    .map(|(Path, Stamp)| {
                        // A note that cannot be read or taken has no rows until it changes.
                        let Rows = (Stamp.1 <= NoteBytes)
                            .then(|| ReadNote(&Root.join(&Path)).ok())
                            .flatten()
                            .and_then(|Content| {
                                Rows(&Target, &Path, &Names(&Path, Kind), Content, Kind).ok()
                            })
                            .unwrap_or_default();
                        (Path, Stamp, Rows)
                    })
                    .collect::<Vec<_>>()
            })
            .await?;
            let Stored = Upkeep.Stored.as_ref().expect("read above");
            Upkeep.Unpublished = true;
            for (Path, Stamp, Rows) in Read {
                let Ids = Rows.iter().map(|Row| Row.Chunk.Id.clone()).collect();
                Upkeep.Pending.extend(
                    Rows.into_iter()
                        .filter(|Row| !Stored.contains_key(&Row.Chunk.Id))
                        .map(|Row| (Row.Chunk.Id.clone(), Row)),
                );
                Upkeep.Notes.insert(Path, Note { Stamp, Rows: Ids });
            }
        }
        if !Upkeep.Unpublished {
            return Ok(());
        }
        let Wanted: BTreeSet<&String> = Upkeep.Notes.values().flat_map(|Note| &Note.Rows).collect();
        let Total = Wanted.len();
        if Total > ArmillaryServerPorts::Limits::MemoryIndexRows {
            return Err(Fault::New(
                "Memory.IndexQuota",
                "The notes of this base exceed the rows of one index",
            ));
        }
        Upkeep.Pending.retain(|Id, _| Wanted.contains(Id));
        let Stored = Upkeep.Stored.as_mut().expect("read above");
        Stored.retain(|Id, _| Wanted.contains(Id));
        let Kept: Vec<_> = Stored.clone().into_iter().collect();
        let Held: BTreeSet<String> = Index
            .Reconcile(&Plan.Target, &Kept)
            .await?
            .into_iter()
            .collect();
        if Held.len() != Stored.len() {
            return Err(Invalid("The index lost rows it held"));
        }
        while !Upkeep.Pending.is_empty() {
            Base.Report(Progress {
                Waiting: Upkeep.Pending.len(),
                Total,
                Error: None,
            });
            let mut Batch: Vec<_> = Upkeep.Pending.values().take(RowCount).cloned().collect();
            if let Some((Binding, Spec)) = &Plan.Embedding {
                let mut Texts: Vec<_> = Batch.iter().map(IndexRow::SearchText).collect();
                Texts.truncate(EmbeddingBatch(Binding, Spec, &Texts));
                Batch.truncate(Texts.len());
                let Vectors = self
                    .EmbedNotes(
                        Binding,
                        Spec,
                        "Knowledge.Index.Embedding",
                        &Texts,
                        &self.Shutdown,
                    )
                    .await?;
                for (Row, Vector) in Batch.iter_mut().zip(Vectors) {
                    Row.Vector = Some(Vector);
                }
            }
            Index.Upsert(&Plan.Target, &Batch).await?;
            for Row in Batch {
                Upkeep.Pending.remove(&Row.Chunk.Id);
                Stored.insert(Row.Chunk.Id.clone(), Row.Digest());
            }
        }
        let Manifest: Vec<_> = Stored.clone().into_iter().collect();
        let Snapshot = Index.Snapshot(&Plan.Target, &Manifest).await?;
        *Base.Published.write().expect("never poisoned") = Some(Arc::new(Published {
            Snapshot,
            Paths: Upkeep
                .Notes
                .keys()
                .map(|Path| (SourceId(Path), Path.clone()))
                .collect(),
        }));
        Upkeep.Unpublished = false;
        Base.Report(Progress {
            Waiting: 0,
            Total,
            Error: None,
        });
        Ok(())
    }
    /// Embeds texts of a base. The vectors stay in its index, not with the call.
    async fn EmbedNotes(
        &self,
        Binding: &ResolvedCapability,
        Spec: &EmbeddingSpec,
        Consumer: &str,
        Texts: &[String],
        Cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        let (Authority, Operation) = Owned();
        let Vectors = self
            .EmbedMemoryOwned(
                Binding,
                Spec,
                CapabilityInvocation {
                    Context: None,
                    Authority: &Authority,
                    Consumer,
                    Operation: &Operation,
                    Fingerprint: Some(&Spec.Fingerprint),
                },
                Texts,
                Cancel,
            )
            .await?;
        let Attempt = format!("{}:1", CapabilityCallId(&Authority.Owner, &Operation));
        self.Store.DiscardGatewayResult(&Attempt).await?;
        Ok(Vectors)
    }
    /// The candidates of both searches, best first.
    async fn FindNotes(
        &self,
        Base: &Base,
        Published: &Published,
        Query: &str,
        Cancel: &CancellationToken,
    ) -> Result<Vec<FusedCandidate>> {
        let Index = self.Notes.Index().await?;
        let Filter = CandidateFilter::default();
        let Lexical = Index
            .Candidates(
                &Published.Snapshot,
                &CandidateQuery::Lexical(Query.into()),
                &Filter,
                CandidateCount,
            )
            .await?;
        let mut Dense = vec![];
        if let Some((Binding, Spec)) = &Base.Plan.Embedding {
            let Texts = [Query.to_owned()];
            let Embedded = self
                .EmbedNotes(Binding, Spec, "Knowledge.Query.Embedding", &Texts, Cancel)
                .await;
            match Embedded {
                Ok(mut Vectors) => {
                    let Query = CandidateQuery::Dense {
                        Vector: Vectors.remove(0),
                        Fingerprint: Spec.Fingerprint.clone(),
                    };
                    Dense = Index
                        .Candidates(&Published.Snapshot, &Query, &Filter, CandidateCount)
                        .await?;
                }
                Err(Error) if Cancel.is_cancelled() => return Err(Error),
                // Words alone still find what they name.
                Err(Error) => eprintln!("Note search embedding: {}", Error.Code),
            }
        }
        Fuse(
            &FusionPlan {
                LexicalCandidates: CandidateCount,
                DenseCandidates: CandidateCount,
                ResultLimit: CandidateCount,
                RankConstant: 60,
                LexicalWeight: 1.0,
                DenseWeight: 1.0,
            },
            Lexical,
            Dense,
        )
    }
    /// The order a reranker gives passages, or the order they have when it does
    /// not answer.
    async fn RankNotes(
        &self,
        Reference: &ConfigRef,
        Query: &str,
        Found: &mut Vec<(FusedCandidate, NotePassage)>,
        Cancel: &CancellationToken,
    ) -> Result<()> {
        let Documents: Vec<_> = Found
            .iter()
            .map(|(Candidate, Passage)| {
                SearchText(
                    &Candidate.Chunk.HeadingPath,
                    &MemorySourceKind::Document,
                    &Passage.Text,
                )
            })
            .collect();
        let Binding = self
            .Configuration
            .MemoryCapabilityBinding(Reference)
            .await?;
        let (Authority, Operation) = Owned();
        let Output = self
            .Capabilities
            .CallGoverned(
                CapabilityInvocation {
                    Context: None,
                    Authority: &Authority,
                    Consumer: "Knowledge.Query.Rerank",
                    Operation: &Operation,
                    Fingerprint: None,
                },
                &Binding,
                &json!({"Query":Query,"Documents":Documents,"TopN":Documents.len()}),
                Cancel,
            )
            .await?;
        let Ranked = Rerank(
            Found
                .iter()
                .map(|(Candidate, _)| Candidate.clone())
                .collect(),
            &Output.Data,
        )?;
        let mut Passages: HashMap<String, NotePassage> = Found
            .drain(..)
            .map(|(Candidate, Passage)| (Candidate.Chunk.Id, Passage))
            .collect();
        for Candidate in Ranked {
            if let Some(mut Passage) = Passages.remove(&Candidate.Chunk.Id) {
                Passage.Score = Candidate.Score;
                Found.push((Candidate, Passage));
            }
        }
        Ok(())
    }
}

/// The lines a span of a text covers, counted from 1.
fn LinesOf(Content: &str, Start: usize, End: usize) -> (u64, u64) {
    let First = Content[..Start].matches('\n').count() + 1;
    let Span = Content[Start..End].trim_end_matches('\n');
    (First as u64, (First + Span.matches('\n').count()) as u64)
}
/// How the passages of a base are named and linked.
struct Naming<'a> {
    Root: &'a Path,
    Kind: Kind,
    Endpoint: &'a str,
    /// The record of a copy of projects.
    Record: Option<Repos::Record>,
}
impl Naming<'_> {
    fn New<'a>(Root: &'a Path, Kind: Kind, Endpoint: &'a str) -> Naming<'a> {
        Naming {
            Root,
            Kind,
            Endpoint,
            Record: (Kind == Kind::Repos).then(|| Repos::Read(Root)),
        }
    }
    /// The title, location and link of a passage of a note.
    fn Name(
        &self,
        Path: &str,
        Headings: &[String],
        Lines: (u64, u64),
    ) -> (String, String, Option<String>) {
        let Names = Names(Path, self.Kind);
        let Headings: Vec<String> = Headings.iter().skip(Names.len()).cloned().collect();
        match self.Kind {
            Kind::Repos => {
                let File = Path
                    .rsplit('/')
                    .next()
                    .expect("split always yields at least one field")
                    .to_owned();
                let Title = Headings.last().map_or_else(|| File, Clone::clone);
                let Place = format!("{Path}:{}-{}", Lines.0, Lines.1);
                let Location: Vec<String> = [Place].into_iter().chain(Headings).collect();
                let Url = self
                    .Record
                    .as_ref()
                    .and_then(|Record| Repos::Address(self.Endpoint, Record, Path, Some(Lines)));
                (Title, Location.join(" > "), Url)
            }
            Kind::Pages => (
                Names.last().map_or_else(Default::default, Clone::clone),
                Headings.join(" > "),
                Some(Pages::Address(Pages::Named(Path).0)),
            ),
            Kind::Folder => {
                let Place = self.Root.join(Path).to_string_lossy().into_owned();
                let Location: Vec<String> = [Place].into_iter().chain(Headings).collect();
                (
                    Names.last().map_or_else(Default::default, Clone::clone),
                    Location.join(" > "),
                    None,
                )
            }
        }
    }
}

/// The passages of candidates, read from their notes. A note that changed
/// since it was indexed yields none until it is indexed again.
fn Passages(
    Naming: &Naming,
    Paths: &HashMap<String, String>,
    Selection: &NoteSelection,
    Candidates: Vec<FusedCandidate>,
) -> Vec<(FusedCandidate, NotePassage)> {
    let mut Notes: HashMap<String, Option<String>> = HashMap::new();
    let mut Seen = BTreeSet::new();
    let mut Found = Vec::new();
    for Candidate in Candidates {
        let Source = &Candidate.Chunk.Source;
        let Some(Path) = Paths
            .get(&Source.SourceId)
            .filter(|Path| Selection.Holds(Path))
        else {
            continue;
        };
        let File = Naming.Root.join(Path);
        let Content = Notes
            .entry(Source.SourceId.clone())
            .or_insert_with(|| ReadNote(&File).ok());
        let Range = &Candidate.Chunk.Range;
        let (Start, End) = (Range.Start as usize, Range.End as usize);
        let Some((Content, Text)) = Content
            .as_ref()
            .filter(|Content| ArmillaryServerPorts::Digest(Content.as_bytes()) == Source.Digest)
            .and_then(|Content| Some((Content, Content.get(Start..End)?)))
        else {
            continue;
        };
        if !Seen.insert(Text.trim().to_owned()) {
            continue;
        }
        let Lines = LinesOf(Content, Start, End);
        let (Title, Location, Url) = Naming.Name(Path, &Candidate.Chunk.HeadingPath, Lines);
        Found.push((
            Candidate.clone(),
            NotePassage {
                Text: Text.to_owned(),
                Title,
                Location,
                Url,
                Score: Candidate.Score,
                Lines: Some(Lines),
            },
        ));
        if Found.len() >= RankedCount {
            break;
        }
    }
    Found
}

/// Lines around each place a file holds the query, within bounds of time and
/// bytes read.
fn ExactPassages(
    Naming: &Naming,
    Selection: &NoteSelection,
    Query: &str,
    Limit: usize,
) -> std::io::Result<(Vec<NotePassage>, bool)> {
    let Found = Walk(Naming.Root, Selection, Naming.Kind == Kind::Repos)?;
    let Deadline = std::time::Instant::now() + ExactTime;
    let mut Read = 0_u64;
    let mut Passages = Vec::new();
    for (Path, (_, Size)) in Found {
        if std::time::Instant::now() > Deadline || Read > ExactBytes {
            return Ok((Passages, false));
        }
        if Size > NoteBytes {
            continue;
        }
        Read += Size;
        let Ok(Content) = ReadNote(&Naming.Root.join(&Path)) else {
            continue;
        };
        let Lines: Vec<&str> = Content.split_inclusive('\n').collect();
        let mut Taken = 0;
        for (Index, Line) in Lines.iter().enumerate() {
            if !Line.contains(Query) || Index < Taken {
                continue;
            }
            let First = Index.saturating_sub(ExactContext);
            let Last = (Index + ExactContext).min(Lines.len() - 1);
            Taken = Last + 1;
            let Span = (First as u64 + 1, Last as u64 + 1);
            let (_, Location, Url) = Naming.Name(&Path, &[], Span);
            let Title = Path
                .rsplit('/')
                .next()
                .expect("split always yields at least one field")
                .to_owned();
            let Location = match Naming.Kind {
                Kind::Repos => Location,
                _ => format!(
                    "{}:{}",
                    Naming.Root.join(&Path).to_string_lossy(),
                    Index + 1
                ),
            };
            Passages.push(NotePassage {
                Text: Lines[First..=Last].concat(),
                Title,
                Location,
                Url,
                Score: f64::NAN,
                Lines: Some(Span),
            });
            if Passages.len() >= Limit {
                return Ok((Passages, true));
            }
        }
    }
    Ok((Passages, true))
}
/// Lines around a match, the time and the bytes an exact search takes at most.
const ExactContext: usize = 3;
const ExactTime: Duration = Duration::from_secs(5);
const ExactBytes: u64 = 67_108_864;
/// Lines and bytes one read returns at most.
const ReadLines: u64 = 400;
const ReadBytes: usize = 32_768;

/// The path of a file below a root, as a passage's location or a call names it.
/// The lines a read returns: from `Start` to `End`, both counted from 1, at
/// most `ReadLines` lines and `ReadBytes` bytes.
#[derive(Debug, PartialEq)]
struct Lines {
    First: u64,
    /// The last line returned; 0 for an empty file.
    Last: u64,
    Total: u64,
    Text: String,
    /// Lines asked for were left out.
    Truncated: bool,
}
fn Window(Content: &str, Start: Option<u64>, End: Option<u64>) -> Lines {
    let All: Vec<&str> = Content.split_inclusive('\n').collect();
    let Total = All.len() as u64;
    let First = (match Start {
        Some(Explicit) => Explicit,
        // Line numbers are one-based and a read spans at most one page.
        None => 1,
    })
    .clamp(1, Total.max(1));
    // An end before the start reads the start line.
    let mut Last = (match End {
        Some(Explicit) => Explicit,
        // Line numbers are one-based and a read spans at most one page.
        None => First + ReadLines - 1,
    })
    .clamp(First, First + ReadLines - 1)
    .min(Total);
    let mut Text = String::new();
    let mut Truncated = End.is_some_and(|End| End > Last);
    for Line in First..=Last {
        let Line = All[(Line - 1) as usize];
        if Text.len() + Line.len() > ReadBytes {
            Truncated = true;
            break;
        }
        Text.push_str(Line);
    }
    if Truncated {
        Last = First + Text.matches('\n').count().max(1) as u64 - 1;
        Last = Last.min(Total);
    }
    if Total == 0 {
        Last = 0;
    }
    Lines {
        First,
        Last,
        Total,
        Text,
        Truncated,
    }
}
fn Named(Root: &Path, Asked: &str) -> Option<String> {
    let Asked = Asked.split(" > ").next()?.trim();
    // A location ends with the lines of the passage.
    let Asked = match Asked.rsplit_once(':') {
        Some((Path, Lines))
            if !Lines.is_empty()
                && Lines
                    .bytes()
                    .all(|Byte| Byte.is_ascii_digit() || Byte == b'-') =>
        {
            Path
        }
        _ => Asked,
    };
    let Relative = match Path::new(Asked).strip_prefix(Root) {
        Ok(Relative) => Relative.to_string_lossy().into_owned(),
        Err(_) if Path::new(Asked).is_absolute() => return None,
        Err(_) => Asked.to_owned(),
    };
    let Names: Option<Vec<&str>> = Path::new(&Relative)
        .components()
        .map(|Part| match Part {
            std::path::Component::Normal(Name) => {
                Name.to_str().filter(|Name| !Name.starts_with('.'))
            }
            _ => None,
        })
        .collect();
    Names
        .filter(|Names| !Names.is_empty())
        .map(|Names| Names.join("/"))
}

#[async_trait::async_trait]
impl NoteFolders for Notes {
    async fn Search(
        &self,
        Resolved: &ResolvedCapability,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<Vec<NotePassage>> {
        let Memory = self.Service()?;
        let Selection = NoteSelection::Parse(&Resolved.Binding.Parameters)?;
        let Base = self.Base(&Resolved.Binding.Id).filter(|Base| {
            self.Root(&Resolved.Instance)
                .is_ok_and(|Root| Root == Base.Plan.Root)
        });
        let Some((Base, Published)) =
            Base.and_then(|Base| Base.Published().map(|Published| (Base, Published)))
        else {
            return Err(Fault::New(
                "Capability.Unavailable",
                "The index of this knowledge base is not built yet",
            ));
        };
        let Candidates = Memory.FindNotes(&Base, &Published, Query, Cancel).await?;
        let (Root, Kind, Endpoint) = (
            Base.Plan.Root.clone(),
            Base.Plan.Kind,
            Base.Plan.Endpoint.clone(),
        );
        let Folders = Selection.clone();
        let mut Found = Blocking(move || {
            let Naming = Naming::New(&Root, Kind, &Endpoint);
            Passages(&Naming, &Published.Paths, &Folders, Candidates)
        })
        .await?;
        if let Some(Reference) = &Selection.Rerank
            && Found.len() > 1
        {
            let Ranked = Memory.RankNotes(Reference, Query, &mut Found, Cancel).await;
            if let Err(Error) = Ranked {
                if Cancel.is_cancelled() {
                    return Err(Error);
                }
                eprintln!("Note search rerank: {}", Error.Code);
            }
        }
        Ok(Found
            .into_iter()
            .take(Limit)
            .map(|(_, Passage)| Passage)
            .collect())
    }
    async fn Observe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Kind = Kind::Of(&Instance.Driver).unwrap_or(Kind::Folder);
        let Root = self.Root(Instance)?;
        if Kind == Kind::Repos {
            return self.ObserveRepos(Instance, Root).await;
        }
        let (Found, Titles) = Blocking(move || {
            if Kind == Kind::Pages {
                // Pages not copied yet are none.
                let Found = Walk(&Root, &NoteSelection::default(), false).unwrap_or_default();
                return Ok((Found, Pages::Pages::Tops(&Root)));
            }
            Walk(&Root, &NoteSelection::default(), false).map(|Found| (Found, BTreeMap::new()))
        })
        .await?
        .map_err(Unreadable)?;
        let mut Folders: BTreeMap<&str, u64> = BTreeMap::new();
        for Path in Found.keys() {
            if let Some((Folder, _)) = Path.split_once('/') {
                *Folders.entry(Folder).or_default() += 1;
            }
        }
        let Collections: Vec<_> = Folders
            .iter()
            .map(|(Id, Notes)| {
                let Name = Titles.get(*Id).map_or(*Id, String::as_str);
                json!({"Id":Id,"Name":Name,"Documents":Notes})
            })
            .collect();
        let Failure = self.Pages.Error(&Instance.Id);
        Ok(
            json!({"Documents":Found.len(),"Collections":Collections,"Indexes":self.Indexes(Instance, Failure)}),
        )
    }
    async fn Exact(
        &self,
        Resolved: &ResolvedCapability,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<(Vec<NotePassage>, bool)> {
        let Selection = NoteSelection::Parse(&Resolved.Binding.Parameters)?;
        let Instance = &Resolved.Instance;
        let Kind = Kind::Of(&Instance.Driver).ok_or_else(|| {
            Fault::New(
                "Knowledge.ExactUnsupported",
                "This base cannot be searched verbatim",
            )
        })?;
        let (Root, Endpoint, Query) = (
            self.Root(Instance)?,
            Instance.Endpoint.clone(),
            Query.to_owned(),
        );
        let Found = Blocking(move || {
            ExactPassages(
                &Naming::New(&Root, Kind, &Endpoint),
                &Selection,
                &Query,
                Limit,
            )
        });
        tokio::select! {
            biased;
            _ = Cancel.cancelled() => Err(Fault::Cancelled()),
            Found = Found => Found?.map_err(Unreadable),
        }
    }
    async fn Document(
        &self,
        Resolved: &ResolvedCapability,
        Path: &str,
        Limit: u64,
    ) -> Result<String> {
        let (Root, Relative, _) = self.FileOf(Resolved, Path)?;
        Blocking(move || -> Result<String> {
            let File = Root.join(&Relative);
            let Metadata = std::fs::symlink_metadata(&File).map_err(|_| Outside())?;
            if !Metadata.is_file() {
                return Err(Outside());
            }
            if Metadata.len() > Limit {
                return Err(
                    Fault::New("Knowledge.FileLimit", "The file exceeds its limit")
                        .Param("Limit", Limit),
                );
            }
            ReadNote(&File).map_err(Unreadable)
        })
        .await?
    }
    async fn Read(
        &self,
        Resolved: &ResolvedCapability,
        Path: &str,
        (Start, End): (Option<u64>, Option<u64>),
    ) -> Result<Value> {
        let (Root, Relative, Kind) = self.FileOf(Resolved, Path)?;
        let Endpoint = Resolved.Instance.Endpoint.clone();
        Blocking(move || -> Result<Value> {
            let File = Root.join(&Relative);
            let Metadata = std::fs::symlink_metadata(&File).map_err(|_| Outside())?;
            if !Metadata.is_file() || Metadata.len() > NoteBytes {
                return Err(Outside());
            }
            let Content = ReadNote(&File).map_err(Unreadable)?;
            let Lines = Window(&Content, Start, End);
            let (First, Last, Total, Text, Truncated) = (
                Lines.First,
                Lines.Last,
                Lines.Total,
                Lines.Text,
                Lines.Truncated,
            );
            let Naming = Naming::New(&Root, Kind, &Endpoint);
            let (_, _, Url) = Naming.Name(&Relative, &[], (First, Last.max(First)));
            let mut Read = json!({
                "Path":Relative,"StartLine":First,"EndLine":Last,"TotalLines":Total,
                "Text":Text,"Untrusted":true,
            });
            if Truncated {
                Read["Truncated"] = json!(true);
            }
            if let Some(Url) = Url {
                Read["Url"] = json!(Url);
            }
            Ok(Read)
        })
        .await?
    }
}

fn Outside() -> Fault {
    Fault::New(
        "Knowledge.PathOutside",
        "The path is not a file of this base",
    )
}

impl Notes {
    /// The copy's root, the file's path relative to it and the kind of base,
    /// when `Path` names a file the base holds.
    fn FileOf(&self, Resolved: &ResolvedCapability, Path: &str) -> Result<(PathBuf, String, Kind)> {
        let Selection = NoteSelection::Parse(&Resolved.Binding.Parameters)?;
        let Instance = &Resolved.Instance;
        let Kind = Kind::Of(&Instance.Driver).ok_or_else(|| {
            Fault::New("Knowledge.ReadUnsupported", "This base cannot read files")
        })?;
        let Root = self.Root(Instance)?;
        let Relative = Named(&Root, Path)
            .filter(|Relative| {
                Selection.Holds(Relative) && (Kind == Kind::Repos || IsNote(Relative))
            })
            .ok_or_else(Outside)?;
        Ok((Root, Relative, Kind))
    }
    /// The files of a base that a read may name, by path, at most `Limit`,
    /// and whether more remain.
    pub(crate) async fn Files(
        &self,
        Resolved: &ResolvedCapability,
        Limit: usize,
    ) -> Result<(Vec<String>, bool)> {
        let Selection = NoteSelection::Parse(&Resolved.Binding.Parameters)?;
        let Instance = &Resolved.Instance;
        let Kind = Kind::Of(&Instance.Driver).ok_or_else(|| {
            Fault::New("Knowledge.ReadUnsupported", "This base cannot read files")
        })?;
        let Root = self.Root(Instance)?;
        Blocking(move || -> Result<(Vec<String>, bool)> {
            let Found = Walk(&Root, &Selection, Kind == Kind::Repos).map_err(Unreadable)?;
            let mut Paths: Vec<String> = Found
                .into_keys()
                .filter(|Path| Selection.Holds(Path))
                .collect();
            let Truncated = Paths.len() > Limit;
            Paths.truncate(Limit);
            Ok((Paths, Truncated))
        })
        .await?
    }
    /// Whether bases of `Driver` can read their files.
    pub(crate) fn ReadsFiles(Driver: &str) -> bool {
        Kind::Of(Driver).is_some()
    }
    /// The state of the indexes of an instance's bases.
    fn Indexes(&self, Instance: &BackendInstance, Failure: Option<String>) -> Vec<Value> {
        let Bases = self.Bases.read().expect("never poisoned");
        let Refused = self.Refused.read().expect("never poisoned");
        let mut Indexes: Vec<_> = Bases
            .iter()
            .filter(|(_, Base)| Base.Plan.Instance == Instance.Id)
            .map(|(Id, Base)| {
                let Progress = Base.Progress.read().expect("never poisoned");
                let mut Index =
                    json!({"Base":Id,"Passages":Progress.Total,"Waiting":Progress.Waiting});
                if let Some(Published) = Base.Published() {
                    Index["Notes"] = json!(Published.Paths.len());
                }
                if let Some(Error) = Progress
                    .Error
                    .as_ref()
                    .or(Refused.get(Id).map(|Refusal| &Refusal.Code))
                    .or(Failure.as_ref())
                {
                    Index["Error"] = json!(Error);
                }
                Index
            })
            .collect();
        // A base that cannot be set up has no index to tell of.
        Indexes.extend(
            Refused
                .iter()
                .filter(|(Id, Refusal)| {
                    Refusal.Instance == Instance.Id && !Bases.contains_key(*Id)
                })
                .map(|(Id, Refusal)| {
                    json!({"Base":Id,"Passages":0,"Waiting":0,"Error":Refusal.Code})
                }),
        );
        Indexes
    }
    /// The projects and groups a GitLab service offers, and what its copy holds.
    async fn ObserveRepos(&self, Instance: &BackendInstance, Root: PathBuf) -> Result<Value> {
        let Memory = self.Service()?;
        let GitLab = GitLab {
            Transport: Memory.Driver.Transport.clone(),
        };
        let Projects = GitLab.Projects(Instance).await?;
        let Groups = GitLab.Groups(Instance).await?;
        let Repositories = Blocking(move || Repos::Repos::Observe(&Root)).await?;
        let Documents: u64 = Repositories
            .iter()
            .map(|Repository| Repository["Files"].as_u64().unwrap_or(0))
            .sum();
        let Collections: Vec<Value> = Projects
            .iter()
            .map(|Project| {
                json!({"Id":Project.Path,"Name":Project.Name,"Kind":"Project","Wiki":Project.Wiki,"Snippets":Project.Snippets})
            })
            .chain(Groups.iter().map(|Group| json!({"Id":Group,"Name":Group,"Kind":"Group"})))
            .collect();
        let Failure = self.Repos.Error(&Instance.Id);
        Ok(json!({
            "Documents":Documents,
            "Collections":Collections,
            "Repositories":Repositories,
            "Indexes":self.Indexes(Instance, Failure),
        }))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn TheNotesOfAFolderAreFoundWithoutHiddenNamesOrLinks() {
        let Root = tempfile::tempdir().unwrap();
        for Path in ["a.md", "b/c.markdown", "b/d.txt", ".git/e.md", "f/g.md"] {
            let Path = Root.path().join(Path);
            std::fs::create_dir_all(Path.parent().unwrap()).unwrap();
            std::fs::write(Path, "Text").unwrap();
        }
        std::os::unix::fs::symlink(Root.path().join("f"), Root.path().join("link")).unwrap();
        let All = Walk(Root.path(), &NoteSelection::default(), false).unwrap();
        assert_eq!(
            All.keys().map(String::as_str).collect::<Vec<_>>(),
            ["a.md", "b/c.markdown", "f/g.md"]
        );
        let Selection = NoteSelection::Parse(&json!({"Folders":["b","gone"]})).unwrap();
        assert_eq!(
            Walk(Root.path(), &Selection, false)
                .unwrap()
                .into_keys()
                .collect::<Vec<_>>(),
            ["b/c.markdown"]
        );
        assert!(Walk(&Root.path().join("gone"), &Selection, false).is_err());
    }

    #[test]
    fn AReadStaysWithinTheFileAndItsBounds() {
        let Text: String = (1..=1000).map(|N| format!("line {N}\n")).collect();
        let Read = Window(&Text, None, None);
        assert_eq!((Read.First, Read.Last, Read.Total), (1, 400, 1000));
        assert!(!Read.Truncated);
        assert!(Read.Text.ends_with("line 400\n"));
        let Read = Window(&Text, Some(990), Some(2000));
        assert_eq!((Read.First, Read.Last), (990, 1000));
        assert!(Read.Truncated);
        let Read = Window(&Text, Some(5000), None);
        assert_eq!((Read.First, Read.Last), (1000, 1000));
        assert_eq!(Read.Text, "line 1000\n");
        let Read = Window(&Text, Some(10), Some(3));
        assert_eq!(
            (Read.First, Read.Last, Read.Text.as_str()),
            (10, 10, "line 10\n")
        );
        let Read = Window(&Text, Some(0), Some(2));
        assert_eq!((Read.First, Read.Last), (1, 2));
        let Read = Window(&Text, Some(1), Some(900));
        assert_eq!(Read.Last, 400);
        assert!(Read.Truncated);
        // Long lines end a read at its byte bound, on a whole line.
        let Wide: String = (0..20).map(|_| format!("{}\n", "x".repeat(4000))).collect();
        let Read = Window(&Wide, None, None);
        assert_eq!(Read.Last, 8);
        assert!(Read.Text.len() <= ReadBytes && Read.Truncated);
        assert_eq!(
            Window("", Some(3), None),
            Lines {
                First: 1,
                Last: 0,
                Total: 0,
                Text: String::new(),
                Truncated: false
            }
        );
        let Root = Path::new("/data/knowledge-repos/i");
        assert_eq!(
            Named(Root, "Armillary/src/a.rs:3-9").as_deref(),
            Some("Armillary/src/a.rs")
        );
        assert_eq!(
            Named(Root, "/data/knowledge-repos/i/Armillary/a.rs").as_deref(),
            Some("Armillary/a.rs")
        );
        for Outside in ["../i2/a.rs", "Armillary/../../x", "/etc/passwd", ""] {
            assert_eq!(Named(Root, Outside), None, "{Outside}");
        }
    }

    #[test]
    fn AnExactSearchStopsAtItsLimitWithTheLinesAroundEachPlace() {
        let Root = tempfile::tempdir().unwrap();
        let Text: String = (1..=40)
            .map(|N| {
                if N % 10 == 0 || N == 11 {
                    format!("needle {N}\n")
                } else {
                    format!("hay {N}\n")
                }
            })
            .collect();
        for Name in ["a.md", "b.md"] {
            std::fs::write(Root.path().join(Name), &Text).unwrap();
        }
        let Naming = Naming::New(Root.path(), Kind::Folder, "");
        let (All, Complete) =
            ExactPassages(&Naming, &NoteSelection::default(), "needle", 100).unwrap();
        assert!(Complete);
        // Lines 10 and 11 share one passage; each file gives four.
        assert_eq!(All.len(), 8);
        assert_eq!(All[0].Lines, Some((7, 13)));
        assert!(All[0].Text.starts_with("hay 7\n") && All[0].Text.ends_with("hay 13\n"));
        assert_eq!(All[3].Lines, Some((37, 40)));
        let (Few, _) = ExactPassages(&Naming, &NoteSelection::default(), "needle", 3).unwrap();
        assert_eq!(Few.len(), 3);
        assert!(Few.iter().all(|Passage| Passage.Title == "a.md"));
        let (None_, _) = ExactPassages(&Naming, &NoteSelection::default(), "absent", 3).unwrap();
        assert!(None_.is_empty());
    }
}
