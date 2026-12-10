use crate::CapabilityRouting::CapabilityInvocation;
use crate::*;
use ArmillaryCore::Gateway::Ledger::DispatchAuthority;
use ArmillaryCore::{
    MemoryChunks::{Chunking, SourceChunker},
    MemoryGeneration::*,
    MemoryIndexContracts::*,
};
use ArmillaryMemoryIndex::{EmbeddedIndex, StructureChunker};

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; index timestamps only order events.
        .unwrap_or_default()
        .as_millis()
        .min(crate::Limits::EXACT_TIMESTAMP_MS) as u64
}
/// The wire form of chunk settings as the Runtime applies it.
pub(crate) fn chunking(chunking: &MemoryChunking) -> Chunking {
    Chunking {
        maxBytes: chunking.maxBytes as usize,
        overlapBytes: chunking.overlapBytes as usize,
        maxChunks: chunking.maxChunks as usize,
    }
}
impl Host {
    pub(crate) async fn memoryIndexEngine(&self) -> Result<&Arc<dyn MemoryIndexEngine>> {
        self.memoryIndex
            .get_or_try_init(|| async {
                Ok(match &self.providedMemoryIndex {
                    Some(engine) => engine.clone(),
                    None => Arc::new(
                        EmbeddedIndex::open(&self.config.dataDir.join("memory-index")).await?,
                    ),
                })
            })
            .await
    }
    pub async fn rebuildMemoryIndex(
        &self,
        archive: &VersionRef,
        workspace: &str,
        operation: &str,
        chunking: Option<Chunking>,
        embedding: Option<(&VersionRef, usize)>,
    ) -> Result<GenerationBuild> {
        if operation.starts_with("follow:") {
            return Err(Fault::new(
                "memory.operationReserved",
                "Operation identity belongs to automatic index maintenance",
            ));
        }
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        let (spec, embedding) = match (chunking, embedding) {
            (None, None) => {
                let (current, _) = self.configuredArchive(&archive).await?;
                self.configuredIndex(&current).await?
            }
            (chunking, embedding) => {
                self.indexSpec(chunking.unwrap_or_default(), embedding)
                    .await?
            }
        };
        self.store
            .requestMemoryGeneration(&archive, workspace, operation, &spec, embedding.as_ref())
            .await
    }
    /// The newest revision of an archive, and the Workspace its Host-owned work
    /// runs for: the first one it names that this Host serves.
    async fn configuredArchive(
        &self,
        archive: &MemoryArchiveDefinition,
    ) -> Result<(MemoryArchiveDefinition, Option<String>)> {
        Ok(self
            .configuredArchives()
            .await?
            .into_iter()
            .find(|(newest, _)| newest.id == archive.id)
            .unwrap_or_else(|| (archive.clone(), None)))
    }
    async fn configuredArchives(&self) -> Result<Vec<(MemoryArchiveDefinition, Option<String>)>> {
        let mut newest: BTreeMap<String, MemoryArchiveDefinition> = BTreeMap::new();
        for body in self.store.configs("memoryArchives").await? {
            let archive: MemoryArchiveDefinition = serde_json::from_value(body).map_err(invalid)?;
            if archive.identity.authority != self.hostId {
                continue;
            }
            match newest.get(&archive.id) {
                Some(held) if held.revision >= archive.revision => {}
                _ => {
                    newest.insert(archive.id.clone(), archive);
                }
            }
        }
        Ok(newest
            .into_values()
            .map(|archive| {
                let workspace = archive
                    .workspaceIds
                    .iter()
                    .find(|workspace| self.config.workspaces.contains_key(*workspace))
                    .cloned();
                (archive, workspace)
            })
            .collect())
    }
    async fn indexSpec(
        &self,
        chunking: Chunking,
        embedding: Option<(&VersionRef, usize)>,
    ) -> Result<(IndexSpec, Option<ResolvedCapability>)> {
        let (resolved, embedding) = match embedding {
            Some((binding, dimensions)) => {
                let (resolved, spec) = self.memoryEmbeddingBinding(binding, dimensions).await?;
                (Some(resolved), Some(spec))
            }
            None => (None, None),
        };
        Ok((
            IndexSpec {
                chunking,
                embedding,
            },
            resolved,
        ))
    }
    /// The index an archive's configuration asks for.
    pub(crate) async fn configuredIndex(
        &self,
        archive: &MemoryArchiveDefinition,
    ) -> Result<(IndexSpec, Option<ResolvedCapability>)> {
        let index = archive.index.as_ref();
        let chunking = index
            .and_then(|index| index.chunking.as_ref())
            .map(chunking)
            .unwrap_or_default();
        let embedding = index.and_then(|index| index.embedding.as_ref());
        self.indexSpec(
            chunking,
            embedding.map(|embedding| (&embedding.binding, embedding.dimensions as usize)),
        )
        .await
    }
    /// Keeps the index of every archive built as configured and following its
    /// sources. One archive that cannot be indexed does not hold up the others.
    async fn upkeepMemoryIndexes(&self) -> Result<()> {
        let mut failure = None;
        for (archive, workspace) in self.configuredArchives().await? {
            let Some(workspace) = workspace else {
                continue;
            };
            let ensured = async {
                let (spec, embedding) = self.configuredIndex(&archive).await?;
                self.store
                    .ensureMemoryIndex(&archive, &workspace, &spec, embedding.as_ref())
                    .await
            }
            .await;
            if let Err(error) = ensured {
                failure = Some(error);
            }
        }
        self.store.followMemorySourceChanges().await?;
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
    pub async fn memoryIndexBuilds(
        &self,
        archive: &VersionRef,
        workspace: &str,
    ) -> Result<Vec<GenerationBuild>> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store.memoryGenerations(&archive, workspace).await
    }
    pub(crate) fn startMemoryIndex(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        let store = self.store.clone();
        self.tasks.spawn(async move {
            // New work arrives as a change; an expired lease or a due retry of
            // other work arrives only with the clock.
            let mut work = match store.subscribe(Topic::MemoryWork).await {
                Ok(work) => work,
                Err(error) => {
                    eprintln!("Memory index dispatcher: {}", error.code);
                    return;
                }
            };
            let mut timer =
                tokio::time::interval(crate::WakeTimers::period(intervals.memoryLeaseScanMs));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Changes arrive many at a time: one generation takes in all of
            // them that a while has brought.
            let upkeep = crate::WakeTimers::period(intervals.memoryIndexUpkeepMs);
            let mut maintained: Option<tokio::time::Instant> = None;
            let mut reported = String::new();
            let mut idle = true;
            loop {
                if idle {
                    tokio::select! {biased; _=shutdown.cancelled()=>break, _=timer.tick()=>{}, _=work.changed()=>{}}
                }
                let Some(host) = weak.upgrade() else { break };
                idle = false;
                let lease = match host.store.claimMemoryGeneration(now(), crate::Limits::MEMORY_LEASE_MS).await {
                    Ok(Some(lease)) => lease,
                    Ok(None) => {
                        idle = true;
                        if maintained.is_none_or(|at| at.elapsed() >= upkeep) {
                            maintained = Some(tokio::time::Instant::now());
                            let code = match host.upkeepMemoryIndexes().await {
                                Ok(()) => String::new(),
                                Err(error) => error.code,
                            };
                            if code != reported && !code.is_empty() {
                                eprintln!("Memory index upkeep: {code}");
                            }
                            reported = code;
                        }
                        continue;
                    }
                    Err(error) => {
                        idle = true;
                        eprintln!("Memory index dispatcher: {}", error.code);
                        continue;
                    }
                };
                let result = {
                    let task = host.buildMemoryGeneration(&lease);
                    tokio::pin!(task);
                    let mut heartbeat =
                        tokio::time::interval(crate::WakeTimers::period(intervals.leaseRenewalMs));
                    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    // Renewal must be polled concurrently with the work itself.
                    // Awaiting renewal inside a selected tick can deadlock if the
                    // suspended worker currently owns the Store write mutex.
                    let renew = async {
                        loop {
                            heartbeat.tick().await;
                            if let Err(error) = host
                                .store
                                .renewMemoryGeneration(&lease, now(), crate::Limits::MEMORY_LEASE_MS)
                                .await
                            {
                                break Err(error);
                            }
                        }
                    };
                    tokio::select! {
                        biased;
                        // Leave accepted work durable when the Host exits.
                        _=shutdown.cancelled()=>return,
                        result=renew=>result,
                        result=&mut task=>result,
                    }
                };
                if let Err(error) = result {
                    if let Err(mark) = host
                        .store
                        .failMemoryGeneration(&lease, &error.code, now())
                        .await
                    {
                        eprintln!("Memory index failure receipt: {}", mark.code);
                    }
                    eprintln!("Memory index {}: {}", lease.id, error.code);
                }
            }
        });
    }
    async fn buildMemoryGeneration(&self, lease: &GenerationLease) -> Result<()> {
        let build = self
            .store
            .renewMemoryGeneration(lease, now(), crate::Limits::MEMORY_LEASE_MS)
            .await?;
        let authority = DispatchAuthority {
            owner: GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
                kind: "spaceJob".into(),
                authority: build.target.space.authority.clone(),
                spaceId: build.target.space.spaceId.clone(),
                jobId: lease.id.clone(),
            }),
            fence: Some(GatewayExecutionFence {
                kind: "memoryGeneration".into(),
                epoch: lease.epoch,
            }),
        };
        let engine = self.memoryIndexEngine().await?;
        let chunker = StructureChunker;
        engine.create(&build.target).await?;
        while let Some(document) = self.store.nextGenerationSource(lease, now()).await? {
            let plan = chunker.chunk(&document, &build.target.spec.chunking)?;
            if let Some(spec) = &build.target.spec.embedding
                && plan
                    .chunks
                    .len()
                    .saturating_mul(spec.dimensions)
                    .saturating_mul(4)
                    > 64 * 1024 * 1024
            {
                return Err(Fault::new(
                    "memory.indexQuota",
                    "Source vectors exceed preparation memory limit",
                ));
            }
            let mut rows: Vec<_> = plan
                .chunks
                .into_iter()
                .map(|chunk| IndexRow {
                    chunk: chunk.reference,
                    text: chunk.text,
                    actor: document.version.actor.clone(),
                    kind: document.version.provenance.kind.clone(),
                    vector: None,
                })
                .collect();
            if let (Some(spec), Some(binding)) = (&build.target.spec.embedding, &build.embedding) {
                let texts: Vec<_> = rows.iter().map(IndexRow::searchText).collect();
                let mut start = 0;
                while start < rows.len() {
                    let end = start
                        + crate::MemoryEmbedding::embeddingBatch(binding, spec, &texts[start..]);
                    // An embedding has no effect to repeat, so each claim of the
                    // build asks anew: an earlier one that failed, or whose
                    // answer was lost, does not stand in the way.
                    let work = ArmillaryCore::StableJson::digest(&json!([
                        lease.id,
                        lease.epoch,
                        document.version.source,
                        start,
                        end
                    ]));
                    let vectors = self
                        .embedMemoryOwned(
                            binding,
                            spec,
                            CapabilityInvocation {
                                context: None,
                                authority: &authority,
                                consumer: "memory.index.embedding",
                                operation: &work,
                                fingerprint: Some(&spec.fingerprint),
                            },
                            &texts[start..end],
                            &self.shutdown,
                        )
                        .await?;
                    for (row, vector) in rows[start..end].iter_mut().zip(vectors) {
                        row.vector = Some(vector);
                    }
                    start = end;
                }
            }
            self.store
                .prepareGenerationSource(lease, now(), &document, &rows, &chunker)
                .await?;
        }
        // Rows earlier generations of the lineage wrote stay as they are.
        let planned = self.store.plannedManifest(lease, now()).await?;
        let stored = engine.reconcile(&build.target, &planned).await?;
        self.store
            .markGenerationStored(lease, now(), &stored)
            .await?;
        loop {
            let rows = self.store.generationBatch(lease, now()).await?;
            if rows.is_empty() {
                break;
            }
            engine.upsert(&build.target, &rows).await?;
            self.store
                .acknowledgeGenerationBatch(lease, now(), &rows)
                .await?;
        }
        let manifest = self.store.generationManifest(lease, now()).await?;
        let snapshot = engine.snapshot(&build.target, &manifest).await?;
        self.store
            .publishMemoryGeneration(lease, now(), &snapshot)
            .await
    }
}
