//! Knowledge bases of notes kept in folders, or of pages the Host copies to
//! one. It reads the folders, keeps an index of each base as its notes change,
//! and answers searches from it.
use crate::CapabilityRouting::CapabilityInvocation;
use crate::MemoryEmbedding::embeddingBatch;
use crate::*;
use ArmillaryCore::{
    Gateway::Ledger::{DispatchAuthority, capabilityCallId},
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
    MemoryQuery::rerank,
    MemoryRetrieval::{FusedCandidate, FusionPlan, fuse},
};
use ArmillaryDrivers::Capabilities::{
    Markdown, NoteFolders, NotePassage, NoteSelection, NoteSource, Notion, noteRoot,
};
use ArmillaryMemoryIndex::{EmbeddedIndex, StructureChunker};
use std::collections::{BTreeSet, HashMap};
use std::sync::{OnceLock, RwLock, Weak};
use std::time::SystemTime;
use tokio::time::Instant;

/// Bytes of the largest note an index takes.
const NOTE_BYTES: u64 = 2_097_152;
/// Rows written to an index at a time.
const ROWS: usize = 64;
/// Candidates each search of an index contributes, and how many are ranked.
const CANDIDATES: usize = 50;
const RANKED: usize = 30;
/// How long a base whose upkeep failed waits before it is tried again.
const RETRY: Duration = Duration::from_secs(30);

fn readNote(path: &Path) -> std::io::Result<String> {
    Ok(String::from_utf8_lossy(&std::fs::read(path)?).into_owned())
}
fn isNote(name: &str) -> bool {
    Path::new(name)
        .extension()
        .is_some_and(|extension| extension == "md" || extension == "markdown")
}
type Stamp = (SystemTime, u64);
/// The notes below a root, by their path, with when each last changed. Links
/// and hidden names are passed over.
fn walk(root: &Path, selection: &NoteSelection) -> std::io::Result<BTreeMap<String, Stamp>> {
    let mut found = BTreeMap::new();
    let mut pending: Vec<String> = if selection.folders.is_empty() {
        vec![String::new()]
    } else {
        selection.folders.clone()
    };
    // A root that is gone leaves the index as it is.
    std::fs::read_dir(root)?;
    while let Some(folder) = pending.pop() {
        let entries = match std::fs::read_dir(root.join(&folder)) {
            Ok(entries) => entries,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let path = if folder.is_empty() {
                name.clone()
            } else {
                format!("{folder}/{name}")
            };
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file() && isNote(&name) {
                // A file removed since it was listed is no longer a note.
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                let changed = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                found.insert(path, (changed, metadata.len()));
            }
        }
    }
    Ok(found)
}
fn unreadable(error: impl std::fmt::Display) -> Fault {
    Fault::new("notes.unreadable", error.to_string())
}
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(unreadable)
}

/// What a note is found under: its path without the extension, one name after
/// another, or the title of a copied page.
fn names(path: &str, copied: bool) -> Vec<String> {
    if copied {
        let (_, title) = Pages::named(path);
        return (!title.is_empty())
            .then(|| title.to_owned())
            .into_iter()
            .collect();
    }
    let stem = path.rsplit_once('.').map_or(path, |(stem, _)| stem);
    stem.split('/').map(str::to_owned).collect()
}
fn sourceId(path: &str) -> String {
    ArmillaryCore::digest(path.as_bytes())
}
/// The index rows of one note, found under its path and its headings.
fn rows(
    target: &IndexTarget,
    path: &str,
    folders: &[String],
    content: String,
) -> Result<Vec<IndexRow>> {
    if content.trim().is_empty() {
        return Ok(vec![]);
    }
    let id = sourceId(path);
    let document: MemorySourceDocument = serde_json::from_value(json!({
        "version": {
            "source": {"space":target.space,"sourceId":id,"revision":1,"epoch":1,"digest":ArmillaryCore::digest(content.as_bytes())},
            "state": "active",
            "actor": "external",
            "provenance": {"kind":"document","recordId":id},
            "mediaType": "text/markdown",
            "bytes": content.len()
        },
        "content": content
    }))
    .map_err(invalid)?;
    let plan = StructureChunker.chunk(&document, &target.spec.chunking)?;
    Ok(plan
        .chunks
        .into_iter()
        .filter(|chunk| !chunk.text.trim().is_empty())
        .map(|mut chunk| {
            chunk.reference.headingPath = folders
                .iter()
                .cloned()
                .chain(chunk.reference.headingPath)
                .take(16)
                .collect();
            IndexRow {
                chunk: chunk.reference,
                text: chunk.text,
                actor: document.version.actor.clone(),
                kind: document.version.provenance.kind.clone(),
                vector: None,
            }
        })
        .collect())
}

/// What an index is built from.
#[derive(Clone)]
struct Plan {
    instance: String,
    root: PathBuf,
    /// Whether the root holds copied pages.
    copied: bool,
    selection: NoteSelection,
    target: IndexTarget,
    embedding: Option<(ResolvedCapability, EmbeddingSpec)>,
}
/// The index a base answers from.
struct Published {
    snapshot: IndexSnapshot,
    /// Note paths by source ID.
    paths: HashMap<String, String>,
}
/// What a base's upkeep knows of its folder and its index.
#[derive(Default)]
struct Upkeep {
    /// The rows the index holds, once they have been read.
    stored: Option<HashMap<String, String>>,
    notes: BTreeMap<String, Note>,
    /// Rows of current notes the index does not hold yet.
    pending: BTreeMap<String, IndexRow>,
    /// Whether the published index lacks a change already read.
    unpublished: bool,
    retry: Option<Instant>,
}
struct Note {
    stamp: Stamp,
    rows: Vec<String>,
}
#[derive(Clone, Default)]
struct Progress {
    waiting: usize,
    total: usize,
    error: Option<String>,
}
struct Base {
    plan: Plan,
    upkeep: Mutex<Upkeep>,
    published: RwLock<Option<Arc<Published>>>,
    progress: RwLock<Progress>,
}
impl Base {
    fn published(&self) -> Option<Arc<Published>> {
        self.published.read().expect("never poisoned").clone()
    }
    fn report(&self, progress: Progress) {
        *self.progress.write().expect("never poisoned") = progress;
    }
}

/// Why a revision of a base cannot be set up, and when it is tried again.
struct Refusal {
    instance: String,
    revision: u64,
    code: String,
    retry: Instant,
}

pub(crate) struct Notes {
    directory: PathBuf,
    pub pages: Pages::Pages,
    pub host: OnceLock<Weak<Host>>,
    index: tokio::sync::OnceCell<EmbeddedIndex>,
    bases: RwLock<BTreeMap<String, Arc<Base>>>,
    /// Bases that cannot be set up.
    refused: RwLock<BTreeMap<String, Refusal>>,
    /// Dimensions of the embedding capabilities in use, by fingerprint.
    dimensions: Mutex<BTreeMap<String, usize>>,
}
impl Notes {
    pub fn new(dataDir: &Path) -> Arc<Self> {
        Arc::new(Self {
            directory: dataDir.join("knowledge-index"),
            pages: Pages::Pages::new(dataDir),
            host: OnceLock::new(),
            index: tokio::sync::OnceCell::new(),
            bases: RwLock::default(),
            refused: RwLock::default(),
            dimensions: Mutex::default(),
        })
    }
    async fn index(&self) -> Result<&EmbeddedIndex> {
        self.index
            .get_or_try_init(|| EmbeddedIndex::open(&self.directory))
            .await
    }
    fn host(&self) -> Result<Arc<Host>> {
        self.host
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Fault::new("server.stopping", "The Host is stopping"))
    }
    /// The folder an instance's notes lie in.
    fn root(&self, instance: &BackendInstance) -> Result<PathBuf> {
        if instance.driver == Notion::ID {
            Ok(self.pages.root(instance))
        } else {
            noteRoot(&instance.endpoint)
        }
    }
    fn base(&self, id: &str) -> Option<Arc<Base>> {
        self.bases.read().expect("never poisoned").get(id).cloned()
    }
}

/// The authority and identity of one call the Host makes for a base.
fn owned() -> (DispatchAuthority, String) {
    let operation = ArmillaryCore::id();
    (
        DispatchAuthority {
            owner: GatewayCallOwner::Host(GatewayHostOwner {
                kind: "host".into(),
                operationId: operation.clone(),
            }),
            fence: None,
        },
        operation,
    )
}

impl Host {
    pub(crate) fn startNotes(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let mut timer =
            tokio::time::interval(crate::WakeTimers::period(self.config.intervals.noteScanMs));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        self.tasks.spawn(async move {
            let mut reported = String::new();
            loop {
                tokio::select! {biased; _=shutdown.cancelled()=>return, _=timer.tick()=>{}}
                let Some(host) = weak.upgrade() else { return };
                let result = tokio::select! {
                    biased;
                    _=shutdown.cancelled()=>return,
                    result=host.upkeepNotes()=>result,
                };
                let code = result.err().map(|error| error.code).unwrap_or_default();
                if code != reported && !code.is_empty() {
                    eprintln!("Note index upkeep: {code}");
                }
                reported = code;
            }
        });
    }
    /// Follows the configured bases and the notes of each. One base that fails
    /// does not hold up the others.
    async fn upkeepNotes(&self) -> Result<()> {
        let changed = self.planNotes().await?;
        let bases: Vec<Arc<Base>> = {
            let held = self.notes.bases.read().expect("never poisoned");
            held.values().cloned().collect()
        };
        let complete = self
            .notes
            .refused
            .read()
            .expect("never poisoned")
            .is_empty();
        if changed && complete && self.notes.directory.exists() {
            let targets: Vec<_> = bases.iter().map(|base| base.plan.target.clone()).collect();
            self.notes.index().await?.retain(&targets).await?;
        }
        let mut failure = None;
        for base in bases {
            if let Err(error) = self.followNotes(&base).await {
                failure = Some(error);
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
    /// Brings the bases in step with the newest configuration, and tells
    /// whether any changed.
    async fn planNotes(&self) -> Result<bool> {
        let mut newest: BTreeMap<String, CapabilityBinding> = BTreeMap::new();
        for body in self.store.configs("capabilityBindings").await? {
            let binding: CapabilityBinding = serde_json::from_value(body).map_err(invalid)?;
            if binding.capability.id == CapabilityRouting::RETRIEVAL
                && newest
                    .get(&binding.id)
                    .is_none_or(|held| held.revision < binding.revision)
            {
                newest.insert(binding.id.clone(), binding);
            }
        }
        let mut bases = BTreeMap::new();
        let mut refused = std::mem::take(&mut *self.notes.refused.write().expect("never poisoned"));
        refused.retain(|id, refusal| {
            refusal.retry > Instant::now()
                && newest
                    .get(id)
                    .is_some_and(|binding| binding.revision == refusal.revision)
        });
        for (id, binding) in newest {
            if refused.contains_key(&id) {
                if let Some(held) = self.notes.base(&id) {
                    bases.insert(id, held);
                }
                continue;
            }
            match self.planBase(&binding).await {
                Ok(None) => {}
                Ok(Some(plan)) => {
                    let base = match self.notes.base(&id) {
                        Some(held)
                            if held.plan.target == plan.target
                                && held.plan.root == plan.root
                                && held.plan.selection == plan.selection =>
                        {
                            held
                        }
                        _ => Arc::new(Base {
                            plan,
                            upkeep: Mutex::default(),
                            published: RwLock::default(),
                            progress: RwLock::default(),
                        }),
                    };
                    bases.insert(id, base);
                }
                Err(error) => {
                    // What a base already answers from stays while its setup fails.
                    if let Some(held) = self.notes.base(&id) {
                        bases.insert(id.clone(), held);
                    }
                    refused.insert(
                        id,
                        Refusal {
                            instance: binding.instance.id.clone(),
                            revision: binding.revision,
                            code: error.code,
                            retry: Instant::now() + RETRY,
                        },
                    );
                }
            }
        }
        *self.notes.refused.write().expect("never poisoned") = refused;
        let mut held = self.notes.bases.write().expect("never poisoned");
        let changed = held.len() != bases.len()
            || bases
                .iter()
                .any(|(id, base)| held.get(id).is_none_or(|prior| !Arc::ptr_eq(prior, base)));
        *held = bases;
        Ok(changed)
    }
    /// The plan of a base whose notes lie in a folder; none for any other base.
    async fn planBase(&self, binding: &CapabilityBinding) -> Result<Option<Plan>> {
        let instance: BackendInstance = serde_json::from_value(
            self.config("instances", &binding.instance.id, binding.instance.revision)
                .await?,
        )
        .map_err(invalid)?;
        let copied = instance.driver == Notion::ID;
        if !copied && instance.driver != Markdown::ID {
            return Ok(None);
        }
        // Pages are indexed once all of them were copied.
        if copied && !self.notes.pages.ready(&instance)? {
            return Ok(None);
        }
        let root = self.notes.root(&instance)?;
        let selection = NoteSelection::parse(&binding.parameters)?;
        let embedding = match &selection.embedding {
            Some(reference) => {
                let resolved = self.memoryCapabilityBinding(reference).await?;
                let dimensions = self.embeddingDimensions(&resolved).await?;
                let spec = EmbeddingSpec::fromResolved(&resolved, dimensions)?;
                Some((resolved, spec))
            }
            None => None,
        };
        let target = IndexTarget {
            space: MemorySpaceIdentity {
                authority: self.hostId.clone(),
                spaceId: format!("notes:{}", ArmillaryCore::digest(binding.id.as_bytes())),
            },
            generation: ArmillaryCore::digest(root.to_string_lossy().as_bytes()),
            lineage: None,
            spec: IndexSpec {
                chunking: Chunking::default(),
                embedding: embedding.as_ref().map(|(_, spec)| spec.clone()),
            },
        };
        target.validate()?;
        Ok(Some(Plan {
            instance: instance.id,
            root,
            copied,
            selection,
            target,
            embedding,
        }))
    }
    /// How long the vectors of an embedding capability are, which it tells with
    /// the first text it embeds.
    async fn embeddingDimensions(&self, resolved: &ResolvedCapability) -> Result<usize> {
        let fingerprint =
            ArmillaryCore::digest(&ArmillaryCore::StableJson::toVec(resolved).map_err(invalid)?);
        let mut known = self.notes.dimensions.lock().await;
        if let Some(dimensions) = known.get(&fingerprint) {
            return Ok(*dimensions);
        }
        let (authority, operation) = owned();
        let output = self
            .capabilities
            .callGoverned(
                CapabilityInvocation {
                    context: None,
                    authority: &authority,
                    consumer: "knowledge.embedding",
                    operation: &operation,
                    fingerprint: None,
                },
                resolved,
                &json!({"texts":["Armillary"]}),
                &self.shutdown,
            )
            .await?;
        let dimensions = output.data["dimensions"]
            .as_u64()
            .ok_or_else(|| invalid("Embedding result states no dimensions"))?
            as usize;
        known.insert(fingerprint, dimensions);
        Ok(dimensions)
    }
    async fn followNotes(&self, base: &Base) -> Result<()> {
        let mut upkeep = base.upkeep.lock().await;
        if upkeep.retry.is_some_and(|retry| retry > Instant::now()) {
            return Ok(());
        }
        upkeep.retry = None;
        let result = self.syncNotes(base, &mut upkeep).await;
        if let Err(error) = &result {
            if matches!(
                error.code.as_str(),
                "memory.indexStorage" | "memory.indexInvalid"
            ) {
                // The index is derived: it is built again from the notes.
                *upkeep = Upkeep::default();
                *base.published.write().expect("never poisoned") = None;
                self.notes.index().await?.remove(&base.plan.target).await?;
            }
            upkeep.retry = Some(Instant::now() + RETRY);
            let mut progress = base.progress.read().expect("never poisoned").clone();
            progress.error = Some(error.code.clone());
            base.report(progress);
        }
        result
    }
    /// Reads the notes that changed and brings the index in step with them.
    async fn syncNotes(&self, base: &Base, upkeep: &mut Upkeep) -> Result<()> {
        let plan = &base.plan;
        let index = self.notes.index().await?;
        if upkeep.stored.is_none() {
            index.create(&plan.target).await?;
            upkeep.stored = Some(index.stored(&plan.target).await?.into_iter().collect());
            upkeep.unpublished = true;
        }
        let found = {
            let (root, selection) = (plan.root.clone(), plan.selection.clone());
            blocking(move || walk(&root, &selection))
                .await?
                .map_err(unreadable)?
        };
        let before = upkeep.notes.len();
        upkeep.notes.retain(|path, _| found.contains_key(path));
        upkeep.unpublished |= upkeep.notes.len() != before;
        let changed: Vec<(String, Stamp)> = found
            .into_iter()
            .filter(|(path, stamp)| {
                upkeep
                    .notes
                    .get(path)
                    .is_none_or(|note| note.stamp != *stamp)
            })
            .collect();
        if !changed.is_empty() {
            let (root, target, copied) = (plan.root.clone(), plan.target.clone(), plan.copied);
            let read = blocking(move || {
                changed
                    .into_iter()
                    .map(|(path, stamp)| {
                        // A note that cannot be read or taken has no rows until it changes.
                        let rows = (stamp.1 <= NOTE_BYTES)
                            .then(|| readNote(&root.join(&path)).ok())
                            .flatten()
                            .and_then(|content| {
                                rows(&target, &path, &names(&path, copied), content).ok()
                            })
                            .unwrap_or_default();
                        (path, stamp, rows)
                    })
                    .collect::<Vec<_>>()
            })
            .await?;
            let stored = upkeep.stored.as_ref().expect("read above");
            upkeep.unpublished = true;
            for (path, stamp, rows) in read {
                let ids = rows.iter().map(|row| row.chunk.id.clone()).collect();
                upkeep.pending.extend(
                    rows.into_iter()
                        .filter(|row| !stored.contains_key(&row.chunk.id))
                        .map(|row| (row.chunk.id.clone(), row)),
                );
                upkeep.notes.insert(path, Note { stamp, rows: ids });
            }
        }
        if !upkeep.unpublished {
            return Ok(());
        }
        let wanted: BTreeSet<&String> = upkeep.notes.values().flat_map(|note| &note.rows).collect();
        let total = wanted.len();
        if total > ArmillaryCore::Limits::MEMORY_INDEX_ROWS {
            return Err(Fault::new(
                "memory.indexQuota",
                "The notes of this base exceed the rows of one index",
            ));
        }
        upkeep.pending.retain(|id, _| wanted.contains(id));
        let stored = upkeep.stored.as_mut().expect("read above");
        stored.retain(|id, _| wanted.contains(id));
        let kept: Vec<_> = stored.clone().into_iter().collect();
        let held: BTreeSet<String> = index
            .reconcile(&plan.target, &kept)
            .await?
            .into_iter()
            .collect();
        if held.len() != stored.len() {
            return Err(invalid("The index lost rows it held"));
        }
        while !upkeep.pending.is_empty() {
            base.report(Progress {
                waiting: upkeep.pending.len(),
                total,
                error: None,
            });
            let mut batch: Vec<_> = upkeep.pending.values().take(ROWS).cloned().collect();
            if let Some((binding, spec)) = &plan.embedding {
                let mut texts: Vec<_> = batch.iter().map(IndexRow::searchText).collect();
                texts.truncate(embeddingBatch(binding, spec, &texts));
                batch.truncate(texts.len());
                let vectors = self
                    .embedNotes(
                        binding,
                        spec,
                        "knowledge.index.embedding",
                        &texts,
                        &self.shutdown,
                    )
                    .await?;
                for (row, vector) in batch.iter_mut().zip(vectors) {
                    row.vector = Some(vector);
                }
            }
            index.upsert(&plan.target, &batch).await?;
            for row in batch {
                upkeep.pending.remove(&row.chunk.id);
                stored.insert(row.chunk.id.clone(), row.digest());
            }
        }
        let manifest: Vec<_> = stored.clone().into_iter().collect();
        let snapshot = index.snapshot(&plan.target, &manifest).await?;
        *base.published.write().expect("never poisoned") = Some(Arc::new(Published {
            snapshot,
            paths: upkeep
                .notes
                .keys()
                .map(|path| (sourceId(path), path.clone()))
                .collect(),
        }));
        upkeep.unpublished = false;
        base.report(Progress {
            waiting: 0,
            total,
            error: None,
        });
        Ok(())
    }
    /// Embeds texts of a base. The vectors stay in its index, not with the call.
    async fn embedNotes(
        &self,
        binding: &ResolvedCapability,
        spec: &EmbeddingSpec,
        consumer: &str,
        texts: &[String],
        cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        let (authority, operation) = owned();
        let vectors = self
            .embedMemoryOwned(
                binding,
                spec,
                CapabilityInvocation {
                    context: None,
                    authority: &authority,
                    consumer,
                    operation: &operation,
                    fingerprint: Some(&spec.fingerprint),
                },
                texts,
                cancel,
            )
            .await?;
        let attempt = format!("{}:1", capabilityCallId(&authority.owner, &operation));
        self.store.discardGatewayResult(&attempt).await?;
        Ok(vectors)
    }
    /// The candidates of both searches, best first.
    async fn findNotes(
        &self,
        base: &Base,
        published: &Published,
        query: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<FusedCandidate>> {
        let index = self.notes.index().await?;
        let filter = CandidateFilter::default();
        let lexical = index
            .candidates(
                &published.snapshot,
                &CandidateQuery::Lexical(query.into()),
                &filter,
                CANDIDATES,
            )
            .await?;
        let mut dense = vec![];
        if let Some((binding, spec)) = &base.plan.embedding {
            let texts = [query.to_owned()];
            let embedded = self
                .embedNotes(binding, spec, "knowledge.query.embedding", &texts, cancel)
                .await;
            match embedded {
                Ok(mut vectors) => {
                    let query = CandidateQuery::Dense {
                        vector: vectors.remove(0),
                        fingerprint: spec.fingerprint.clone(),
                    };
                    dense = index
                        .candidates(&published.snapshot, &query, &filter, CANDIDATES)
                        .await?;
                }
                Err(error) if cancel.is_cancelled() => return Err(error),
                // Words alone still find what they name.
                Err(error) => eprintln!("Note search embedding: {}", error.code),
            }
        }
        fuse(
            &FusionPlan {
                lexicalCandidates: CANDIDATES,
                denseCandidates: CANDIDATES,
                resultLimit: CANDIDATES,
                rankConstant: 60,
                lexicalWeight: 1.0,
                denseWeight: 1.0,
            },
            lexical,
            dense,
        )
    }
    /// The order a reranker gives passages, or the order they have when it does
    /// not answer.
    async fn rankNotes(
        &self,
        reference: &VersionRef,
        query: &str,
        found: &mut Vec<(FusedCandidate, NotePassage)>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let documents: Vec<_> = found
            .iter()
            .map(|(candidate, passage)| {
                searchText(
                    &candidate.chunk.headingPath,
                    &MemorySourceKind::Document,
                    &passage.text,
                )
            })
            .collect();
        let binding = self.memoryCapabilityBinding(reference).await?;
        let (authority, operation) = owned();
        let output = self
            .capabilities
            .callGoverned(
                CapabilityInvocation {
                    context: None,
                    authority: &authority,
                    consumer: "knowledge.query.rerank",
                    operation: &operation,
                    fingerprint: None,
                },
                &binding,
                &json!({"query":query,"documents":documents,"topN":documents.len()}),
                cancel,
            )
            .await?;
        let ranked = rerank(
            found
                .iter()
                .map(|(candidate, _)| candidate.clone())
                .collect(),
            &output.data,
        )?;
        let mut passages: HashMap<String, NotePassage> = found
            .drain(..)
            .map(|(candidate, passage)| (candidate.chunk.id, passage))
            .collect();
        for candidate in ranked {
            if let Some(mut passage) = passages.remove(&candidate.chunk.id) {
                passage.score = candidate.score;
                found.push((candidate, passage));
            }
        }
        Ok(())
    }
}

/// The passages of candidates, read from their notes. A note that changed
/// since it was indexed yields none until it is indexed again.
fn passages(
    root: &Path,
    copied: bool,
    paths: &HashMap<String, String>,
    selection: &NoteSelection,
    candidates: Vec<FusedCandidate>,
) -> Vec<(FusedCandidate, NotePassage)> {
    let mut notes: HashMap<String, Option<String>> = HashMap::new();
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    for candidate in candidates {
        let source = &candidate.chunk.source;
        let Some(path) = paths
            .get(&source.sourceId)
            .filter(|path| selection.holds(path))
        else {
            continue;
        };
        let file = root.join(path);
        let content = notes
            .entry(source.sourceId.clone())
            .or_insert_with(|| readNote(&file).ok());
        let Some(text) = content
            .as_ref()
            .filter(|content| ArmillaryCore::digest(content.as_bytes()) == source.digest)
            .and_then(|content| {
                let range = &candidate.chunk.range;
                content.get(range.start as usize..range.end as usize)
            })
        else {
            continue;
        };
        if !seen.insert(text.trim().to_owned()) {
            continue;
        }
        let names = names(path, copied);
        let place = (!copied).then(|| file.to_string_lossy().into_owned());
        let headings = candidate
            .chunk
            .headingPath
            .iter()
            .skip(names.len())
            .cloned();
        let location: Vec<String> = place.into_iter().chain(headings).collect();
        found.push((
            candidate.clone(),
            NotePassage {
                text: text.to_owned(),
                title: names.last().cloned().unwrap_or_default(),
                location: location.join(" > "),
                url: copied.then(|| Pages::address(Pages::named(path).0)),
                score: candidate.score,
            },
        ));
        if found.len() >= RANKED {
            break;
        }
    }
    found
}

#[async_trait::async_trait]
impl NoteFolders for Notes {
    async fn search(
        &self,
        resolved: &ResolvedCapability,
        query: &str,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<NotePassage>> {
        let host = self.host()?;
        let selection = NoteSelection::parse(&resolved.binding.parameters)?;
        let base = self.base(&resolved.binding.id).filter(|base| {
            self.root(&resolved.instance)
                .is_ok_and(|root| root == base.plan.root)
        });
        let Some((base, published)) =
            base.and_then(|base| base.published().map(|published| (base, published)))
        else {
            return Err(Fault::new(
                "capability.unavailable",
                "The index of this knowledge base is not built yet",
            ));
        };
        let candidates = host.findNotes(&base, &published, query, cancel).await?;
        let (root, copied) = (base.plan.root.clone(), base.plan.copied);
        let folders = selection.clone();
        let mut found =
            blocking(move || passages(&root, copied, &published.paths, &folders, candidates))
                .await?;
        if let Some(reference) = &selection.rerank
            && found.len() > 1
        {
            let ranked = host.rankNotes(reference, query, &mut found, cancel).await;
            if let Err(error) = ranked {
                if cancel.is_cancelled() {
                    return Err(error);
                }
                eprintln!("Note search rerank: {}", error.code);
            }
        }
        Ok(found
            .into_iter()
            .take(limit)
            .map(|(_, passage)| passage)
            .collect())
    }
    async fn observe(&self, instance: &BackendInstance) -> Result<Value> {
        let copied = instance.driver == Notion::ID;
        let root = self.root(instance)?;
        let (found, titles) = blocking(move || {
            if copied {
                // Pages not copied yet are none.
                let found = walk(&root, &NoteSelection::default()).unwrap_or_default();
                return Ok((found, Pages::Pages::tops(&root)));
            }
            walk(&root, &NoteSelection::default()).map(|found| (found, BTreeMap::new()))
        })
        .await?
        .map_err(unreadable)?;
        let mut folders: BTreeMap<&str, u64> = BTreeMap::new();
        for path in found.keys() {
            if let Some((folder, _)) = path.split_once('/') {
                *folders.entry(folder).or_default() += 1;
            }
        }
        let collections: Vec<_> = folders
            .iter()
            .map(|(id, notes)| {
                let name = titles.get(*id).map_or(*id, String::as_str);
                json!({"id":id,"name":name,"documents":notes})
            })
            .collect();
        let failure = self.pages.error(&instance.id);
        let bases = self.bases.read().expect("never poisoned");
        let refused = self.refused.read().expect("never poisoned");
        let mut indexes: Vec<_> = bases
            .iter()
            .filter(|(_, base)| base.plan.instance == instance.id)
            .map(|(id, base)| {
                let progress = base.progress.read().expect("never poisoned");
                let mut index =
                    json!({"base":id,"passages":progress.total,"waiting":progress.waiting});
                if let Some(published) = base.published() {
                    index["notes"] = json!(published.paths.len());
                }
                if let Some(error) = progress
                    .error
                    .as_ref()
                    .or(refused.get(id).map(|refusal| &refusal.code))
                    .or(failure.as_ref())
                {
                    index["error"] = json!(error);
                }
                index
            })
            .collect();
        // A base that cannot be set up has no index to tell of.
        indexes.extend(
            refused
                .iter()
                .filter(|(id, refusal)| {
                    refusal.instance == instance.id && !bases.contains_key(*id)
                })
                .map(|(id, refusal)| {
                    json!({"base":id,"passages":0,"waiting":0,"error":refusal.code})
                }),
        );
        Ok(json!({"documents":found.len(),"collections":collections,"indexes":indexes}))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn theNotesOfAFolderAreFoundWithoutHiddenNamesOrLinks() {
        let root = tempfile::tempdir().unwrap();
        for path in ["a.md", "b/c.markdown", "b/d.txt", ".git/e.md", "f/g.md"] {
            let path = root.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "text").unwrap();
        }
        std::os::unix::fs::symlink(root.path().join("f"), root.path().join("link")).unwrap();
        let all = walk(root.path(), &NoteSelection::default()).unwrap();
        assert_eq!(
            all.keys().map(String::as_str).collect::<Vec<_>>(),
            ["a.md", "b/c.markdown", "f/g.md"]
        );
        let selection = NoteSelection::parse(&json!({"folders":["b","gone"]})).unwrap();
        assert_eq!(
            walk(root.path(), &selection)
                .unwrap()
                .into_keys()
                .collect::<Vec<_>>(),
            ["b/c.markdown"]
        );
        assert!(walk(&root.path().join("gone"), &selection).is_err());
    }
}
