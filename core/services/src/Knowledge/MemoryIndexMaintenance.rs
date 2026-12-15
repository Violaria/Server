use super::*;
use crate::CapabilityRouting::CapabilityInvocation;
use ArmillaryMemoryIndex::{EmbeddedIndex, StructureChunker};
use ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority;
use ArmillaryServerPorts::{
    MemoryChunks::{Chunking, SourceChunker},
    MemoryGeneration::*,
    MemoryIndexContracts::*,
};

pub(crate) fn Now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero; index timestamps only order events.
        .unwrap_or_default()
        .as_millis()
        .min(crate::Limits::ExactTimestampMs) as u64
}
/// The wire form of chunk settings as the Runtime applies it.
pub(crate) fn Chunking(Chunking: &MemoryChunking) -> Chunking {
    Chunking {
        MaxBytes: Chunking.MaxBytes as usize,
        OverlapBytes: Chunking.OverlapBytes as usize,
        MaxChunks: Chunking.MaxChunks as usize,
    }
}
impl MemoryService {
    pub(crate) async fn MemoryIndexEngine(&self) -> Result<&Arc<dyn MemoryIndexEngine>> {
        self.MemoryIndex
            .get_or_try_init(|| async {
                Ok(match &self.ProvidedMemoryIndex {
                    Some(Engine) => Engine.clone(),
                    None => Arc::new(
                        EmbeddedIndex::Open(&self.Config.DataDir.join("memory-index")).await?,
                    ),
                })
            })
            .await
    }
    pub async fn RebuildMemoryIndex(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Operation: &str,
        Chunking: Option<Chunking>,
        Embedding: Option<(&ConfigRef, usize)>,
    ) -> Result<GenerationBuild> {
        if Operation.starts_with("follow:") {
            return Err(Fault::New(
                "Memory.OperationReserved",
                "Operation identity belongs to automatic index maintenance",
            ));
        }
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        let (Spec, Embedding) = match (Chunking, Embedding) {
            (None, None) => {
                let (Current, _) = self.ConfiguredArchive(&Archive).await?;
                self.Configuration.ConfiguredIndex(&Current).await?
            }
            (Chunking, Embedding) => {
                self.Configuration
                    .IndexSpec(
                        match Chunking {
                            Some(Explicit) => Explicit,
                            // An archive without overrides uses the standard chunking policy.
                            None => Default::default(),
                        },
                        Embedding,
                    )
                    .await?
            }
        };
        self.Store
            .RequestMemoryGeneration(&Archive, Workspace, Operation, &Spec, Embedding.as_ref())
            .await
    }
    /// The newest revision of an archive, and the Workspace its Host-owned work
    /// runs for: the first one it names that this Host serves.
    async fn ConfiguredArchive(
        &self,
        Archive: &MemoryArchiveDefinition,
    ) -> Result<(MemoryArchiveDefinition, Option<String>)> {
        Ok(self
            .ConfiguredArchives()
            .await?
            .into_iter()
            .find(|(Newest, _)| Newest.Id == Archive.Id)
            .unwrap_or_else(|| (Archive.clone(), None)))
    }
    async fn ConfiguredArchives(&self) -> Result<Vec<(MemoryArchiveDefinition, Option<String>)>> {
        let mut Newest: BTreeMap<String, MemoryArchiveDefinition> = BTreeMap::new();
        for Body in self.Store.Configs("MemoryArchives").await? {
            let Archive: MemoryArchiveDefinition = serde_json::from_value(Body).map_err(Invalid)?;
            if Archive.Identity.Authority != self.HostId {
                continue;
            }
            match Newest.get(&Archive.Id) {
                Some(Held) if Held.Revision >= Archive.Revision => {}
                _ => {
                    Newest.insert(Archive.Id.clone(), Archive);
                }
            }
        }
        Ok(Newest
            .into_values()
            .map(|Archive| {
                let Workspace = Archive
                    .WorkspaceIds
                    .iter()
                    .find(|Workspace| self.Config.Workspaces.contains_key(*Workspace))
                    .cloned();
                (Archive, Workspace)
            })
            .collect())
    }
    /// Keeps the index of every archive built as configured and following its
    /// sources. One archive that cannot be indexed does not hold up the others.
    pub(super) async fn UpkeepMemoryIndexes(&self) -> Result<()> {
        let mut Failure = None;
        for (Archive, Workspace) in self.ConfiguredArchives().await? {
            let Some(Workspace) = Workspace else {
                continue;
            };
            let Ensured = async {
                let (Spec, Embedding) = self.Configuration.ConfiguredIndex(&Archive).await?;
                self.Store
                    .EnsureMemoryIndex(&Archive, &Workspace, &Spec, Embedding.as_ref())
                    .await
            }
            .await;
            if let Err(Error) = Ensured {
                Failure = Some(Error);
            }
        }
        self.Store.FollowMemorySourceChanges().await?;
        match Failure {
            Some(Error) => Err(Error),
            None => Ok(()),
        }
    }
    pub async fn MemoryIndexBuilds(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
    ) -> Result<Vec<GenerationBuild>> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store.MemoryGenerations(&Archive, Workspace).await
    }
    pub(super) async fn GenerateIndex(&self, Shutdown: &CancellationToken) -> Result<bool> {
        let Intervals = self.Config.Intervals;
        let Some(Lease) = self
            .Store
            .ClaimMemoryGeneration(Now(), crate::Limits::MemoryLeaseMs)
            .await?
        else {
            return Ok(false);
        };
        let Result = {
            let Task = self.BuildMemoryGeneration(&Lease);
            tokio::pin!(Task);
            let mut Heartbeat =
                tokio::time::interval(crate::WakeTimers::Period(Intervals.LeaseRenewalMs));
            Heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Renewal must be polled concurrently with the work itself.
            // Awaiting renewal inside a selected tick can deadlock if the
            // suspended worker currently owns the Store write mutex.
            let Renew = async {
                loop {
                    Heartbeat.tick().await;
                    if let Err(Error) = self
                        .Store
                        .RenewMemoryGeneration(&Lease, Now(), crate::Limits::MemoryLeaseMs)
                        .await
                    {
                        break Err(Error);
                    }
                }
            };
            tokio::select! {
                biased;
                // Leave accepted work durable when the Host exits.
                _=Shutdown.cancelled()=>return Ok(false),
                Result=Renew=>Result,
                Result=&mut Task=>Result,
            }
        };
        if let Err(Error) = Result {
            if let Err(Mark) = self
                .Store
                .FailMemoryGeneration(&Lease, &Error.Code, Now())
                .await
            {
                eprintln!("Memory index failure receipt: {}", Mark.Code);
            }
            eprintln!("Memory index {}: {}", Lease.Id, Error.Code);
        }
        Ok(true)
    }
    async fn BuildMemoryGeneration(&self, Lease: &GenerationLease) -> Result<()> {
        let Build = self
            .Store
            .RenewMemoryGeneration(Lease, Now(), crate::Limits::MemoryLeaseMs)
            .await?;
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
                Kind: "SpaceJob".into(),
                Authority: Build.Target.Space.Authority.clone(),
                SpaceId: Build.Target.Space.SpaceId.clone(),
                JobId: Lease.Id.clone(),
            }),
            Fence: Some(GatewayExecutionFence {
                Kind: "MemoryGeneration".into(),
                Epoch: Lease.Epoch,
            }),
        };
        let Engine = self.MemoryIndexEngine().await?;
        let Chunker = StructureChunker;
        Engine.Create(&Build.Target).await?;
        while let Some(Document) = self.Store.NextGenerationSource(Lease, Now()).await? {
            let Plan = Chunker.Chunk(&Document, &Build.Target.Spec.Chunking)?;
            if let Some(Spec) = &Build.Target.Spec.Embedding
                && Plan
                    .Chunks
                    .len()
                    .saturating_mul(Spec.Dimensions)
                    .saturating_mul(4)
                    > 64 * 1024 * 1024
            {
                return Err(Fault::New(
                    "Memory.IndexQuota",
                    "Source vectors exceed preparation memory limit",
                ));
            }
            let mut Rows: Vec<_> = Plan
                .Chunks
                .into_iter()
                .map(|Chunk| IndexRow {
                    Chunk: Chunk.Reference,
                    Text: Chunk.Text,
                    Actor: Document.Version.Actor.clone(),
                    Kind: Document.Version.Provenance.Kind.clone(),
                    Vector: None,
                    Terms: None,
                })
                .collect();
            if let (Some(Spec), Some(Binding)) = (&Build.Target.Spec.Embedding, &Build.Embedding) {
                let Texts: Vec<_> = Rows.iter().map(IndexRow::SearchText).collect();
                let mut Start = 0;
                while Start < Rows.len() {
                    let End = Start
                        + crate::Knowledge::MemoryEmbedding::EmbeddingBatch(
                            Binding,
                            Spec,
                            &Texts[Start..],
                        );
                    // An embedding has no effect to repeat, so each claim of the
                    // build asks anew: an earlier one that failed, or whose
                    // answer was lost, does not stand in the way.
                    let Work = ArmillaryServerPorts::StableJson::Digest(&json!([
                        Lease.Id,
                        Lease.Epoch,
                        Document.Version.Source,
                        Start,
                        End
                    ]));
                    let Vectors = self
                        .EmbedMemoryOwned(
                            Binding,
                            Spec,
                            CapabilityInvocation {
                                Context: None,
                                Authority: &Authority,
                                Consumer: "Memory.Index.Embedding",
                                Operation: &Work,
                                Fingerprint: Some(&Spec.Fingerprint),
                            },
                            &Texts[Start..End],
                            &self.Shutdown,
                        )
                        .await?;
                    for (Row, Vector) in Rows[Start..End].iter_mut().zip(Vectors) {
                        Row.Vector = Some(Vector);
                    }
                    Start = End;
                }
            }
            self.Store
                .PrepareGenerationSource(Lease, Now(), &Document, &Rows, &Chunker)
                .await?;
        }
        // Rows earlier generations of the lineage wrote stay as they are.
        let Planned = self.Store.PlannedManifest(Lease, Now()).await?;
        let Stored = Engine.Reconcile(&Build.Target, &Planned).await?;
        self.Store
            .MarkGenerationStored(Lease, Now(), &Stored)
            .await?;
        loop {
            let Rows = self.Store.GenerationBatch(Lease, Now()).await?;
            if Rows.is_empty() {
                break;
            }
            Engine.Upsert(&Build.Target, &Rows).await?;
            self.Store
                .AcknowledgeGenerationBatch(Lease, Now(), &Rows)
                .await?;
        }
        let Manifest = self.Store.GenerationManifest(Lease, Now()).await?;
        let Snapshot = Engine.Snapshot(&Build.Target, &Manifest).await?;
        self.Store
            .PublishMemoryGeneration(Lease, Now(), &Snapshot)
            .await
    }
}
