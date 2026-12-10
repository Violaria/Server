use crate::CapabilityRouting::CapabilityInvocation;
use crate::MemoryIndexMaintenance::now;
use crate::*;
use ArmillaryCore::Gateway::Ledger::DispatchAuthority;
use ArmillaryCore::{MemoryIndexContracts::*, MemoryQuery::*, MemoryRetrieval::fuse};

/// Queries one Host runs at the same time.
const CONCURRENT_QUERIES: usize = 4;
/// Generations remembered as read in full since this Host started.
const VERIFIED_GENERATIONS: usize = 64;

impl Host {
    pub async fn recallMemory(
        &self,
        archive: &VersionRef,
        workspace: &str,
        request: MemoryRecallRequest,
    ) -> Result<MemoryQueryView> {
        if request.operationId.starts_with("context:") {
            return Err(Fault::new(
                "memory.operationReserved",
                "Operation identity belongs to Run context selection",
            ));
        }
        self.recallMemoryOwned(archive, workspace, request).await
    }
    pub(crate) async fn recallMemoryOwned(
        &self,
        archive: &VersionRef,
        workspace: &str,
        request: MemoryRecallRequest,
    ) -> Result<MemoryQueryView> {
        validateRequest(&request)?;
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        let reranker = match &request.plan.rerank {
            Some(rerank) => Some(self.memoryCapabilityBinding(rerank).await?),
            None => None,
        };
        self.store
            .requestMemoryQuery(&archive, workspace, &request, reranker.as_ref())
            .await
    }
    pub async fn memoryQuery(
        &self,
        archive: &VersionRef,
        workspace: &str,
        id: &str,
    ) -> Result<MemoryQueryView> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store.memoryQuery(&archive, workspace, id).await
    }
    pub async fn memoryQueryPage(
        &self,
        archive: &VersionRef,
        workspace: &str,
        page: MemoryQueryPageRequest,
    ) -> Result<MemoryQueryPage> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store.memoryQueryPage(&archive, workspace, &page).await
    }
    pub async fn readMemoryCitation(
        &self,
        archive: &VersionRef,
        workspace: &str,
        input: MemoryCitationRead,
    ) -> Result<Option<MemoryEvidenceSnippet>> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store
            .readMemoryCitation(&archive, workspace, &input)
            .await
    }
    pub async fn retryMemoryQuery(
        &self,
        archive: &VersionRef,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryQueryView> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store
            .mutateMemoryQuery(&archive, workspace, id, epoch, true)
            .await
    }
    pub async fn cancelMemoryQuery(
        &self,
        archive: &VersionRef,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryQueryView> {
        let archive = self.memoryArchiveConfig(archive, workspace).await?;
        self.store
            .mutateMemoryQuery(&archive, workspace, id, epoch, false)
            .await
    }
    pub(crate) fn startMemoryQueries(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        let store = self.store.clone();
        self.tasks.spawn(async move {
            // New work arrives as a change; an expired lease or a due retry of
            // other work arrives only with the clock.
            let mut work = match store.subscribe(Topic::MemoryQueries).await {
                Ok(work) => work,
                Err(error) => {
                    eprintln!("Memory query dispatcher: {}", error.code);
                    return;
                }
            };
            let mut timer=tokio::time::interval(crate::WakeTimers::period(intervals.memoryLeaseScanMs));timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Queries wait mostly on models, so several run at once; one slow
            // query does not hold up the recall of another Session.
            let slots = Arc::new(tokio::sync::Semaphore::new(CONCURRENT_QUERIES));
            loop {
                tokio::select! {biased; _=shutdown.cancelled()=>return, _=timer.tick()=>{}, _=work.changed()=>{}}
                loop {
                    let slot = tokio::select! {
                        biased;
                        _=shutdown.cancelled()=>return,
                        slot=slots.clone().acquire_owned()=>slot.expect("the slots stay open"),
                    };
                    let Some(host) = weak.upgrade() else { return };
                    let lease = match host
                        .store
                        .claimMemoryQuery(now(), crate::Limits::MEMORY_LEASE_MS)
                        .await
                    {
                        Ok(Some(lease)) => lease,
                        Ok(None) => break,
                        Err(error) => {
                            eprintln!("Memory query dispatcher: {}", error.code);
                            break;
                        }
                    };
                    let tasks = host.tasks.clone();
                    tasks.spawn(async move {
                        host.serveMemoryQuery(lease).await;
                        drop(slot);
                    });
                }
            }
        });
    }
    /// Runs one claimed query to its end while its lease is renewed.
    async fn serveMemoryQuery(&self, lease: QueryLease) {
        let renew = async {
            let mut timer = tokio::time::interval(crate::WakeTimers::period(
                self.config.intervals.leaseRenewalMs,
            ));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                timer.tick().await;
                if let Err(error) = self
                    .store
                    .renewMemoryQuery(&lease, now(), crate::Limits::MEMORY_LEASE_MS)
                    .await
                {
                    break Err(error);
                }
            }
        };
        let result = tokio::select! {
            biased;
            // Leave accepted work durable when the Host exits.
            _=self.shutdown.cancelled()=>return,
            result=renew=>result,
            result=self.runMemoryQuery(&lease)=>result,
        };
        if let Err(error) = result {
            if let Err(mark) = self.store.failMemoryQuery(&lease, &error.code).await {
                eprintln!("Memory query failure receipt: {}", mark.code);
            }
            eprintln!("Memory query {}: {}", lease.id, error.code);
        }
    }
    /// Reads the whole frozen index once for each generation this Host serves.
    /// A damaged one is withdrawn, and the Host builds it again.
    async fn checkMemoryIndex(&self, snapshot: &IndexSnapshot) -> Result<()> {
        if let Err(error) = self.memoryIndexEngine().await?.verify(snapshot).await {
            self.memoryVerified
                .lock()
                .await
                .remove(&snapshot.target.generation);
            self.store.invalidateMemoryIndex(snapshot).await?;
            return Err(Fault::new(
                "memory.indexCorrupt",
                "Frozen derived index failed verification",
            )
            .param("cause", error.code));
        }
        let mut verified = self.memoryVerified.lock().await;
        if verified.len() >= VERIFIED_GENERATIONS {
            verified.clear();
        }
        verified.insert(snapshot.target.generation.clone());
        Ok(())
    }
    async fn runMemoryQuery(&self, lease: &QueryLease) -> Result<()> {
        let work = self
            .store
            .renewMemoryQuery(lease, now(), crate::Limits::MEMORY_LEASE_MS)
            .await?;
        let authority = DispatchAuthority {
            owner: GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
                kind: "spaceJob".into(),
                authority: work.view.space.authority.clone(),
                spaceId: work.view.space.spaceId.clone(),
                jobId: lease.id.clone(),
            }),
            fence: Some(GatewayExecutionFence {
                kind: "memoryQuery".into(),
                epoch: lease.epoch,
            }),
        };
        if work.checkpoints.contains_key("ranked") {
            return self.store.publishMemoryQuery(lease, now()).await;
        }
        let snapshot = work
            .generation
            .snapshot
            .as_ref()
            .ok_or_else(|| invalid("Query has no fixed index snapshot"))?;
        if !work.checkpoints.contains_key("candidates")
            && !self
                .memoryVerified
                .lock()
                .await
                .contains(&snapshot.target.generation)
        {
            self.checkMemoryIndex(snapshot).await?;
        }
        let plan = &work.request.plan;
        let mut candidates = match work.checkpoint::<QueryCandidates>("candidates")? {
            Some(saved) => saved,
            None => match self.collectQueryCandidates(lease, &work, &authority).await {
                Ok(candidates) => candidates,
                // An index that fails to read may have been damaged since it
                // was verified.
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "memory.indexStorage" | "memory.indexInvalid"
                    ) =>
                {
                    self.checkMemoryIndex(snapshot).await?;
                    return Err(error);
                }
                Err(error) => return Err(error),
            },
        };
        if let Some(minimum) = plan.minSimilarity {
            candidates
                .dense
                .retain(|candidate| candidate.score >= minimum);
        }
        let fused = fuse(
            &fusionPlan(plan),
            candidates.lexical.clone(),
            candidates.dense.clone(),
        )?;
        let fullCount = fused.len();
        let mut valid = self
            .store
            .memoryQueryCandidates(lease, now(), &fused)
            .await?;
        // What the caller already has, and repetitions of one text, would take
        // the place of other evidence.
        let excluded = work.request.excludeDigests.as_deref().unwrap_or_default();
        let mut texts = std::collections::BTreeSet::new();
        valid.retain(|(candidate, snippet)| {
            !excluded.contains(&candidate.chunk.source.digest)
                && texts.insert(ArmillaryCore::digest(snippet.content.as_bytes()))
        });
        let discarded = (fullCount - valid.len()) as u64;
        let mut ranking = QueryRanking {
            candidates: valid
                .iter()
                .map(|(candidate, _)| candidate.clone())
                .collect(),
            discarded,
            truncated: false,
            stages: vec![
                stage(
                    "lexical",
                    candidates.lexical.len(),
                    (plan.lexicalCandidates == 0).then_some("disabled"),
                ),
                stage(
                    "vector",
                    candidates.dense.len(),
                    candidates.vectorReason.as_deref(),
                ),
                stage("fusion", fullCount, None),
            ],
        };
        if let Some(binding) = &work.reranker {
            self.rerankQueryCandidates(lease, &work, &authority, binding, &valid, &mut ranking)
                .await?;
        } else {
            ranking.stages.push(stage("rerank", 0, Some("disabled")));
        }
        ranking.stages.push(stage(
            "expansion",
            0,
            Some(if plan.expandParent || plan.neighborChunks > 0 {
                "onAuthorizedPageRead"
            } else {
                "disabled"
            }),
        ));
        self.store
            .checkpointMemoryQuery(lease, now(), "ranked", &ranking)
            .await?;
        self.store.publishMemoryQuery(lease, now()).await
    }
    /// Embeds the query text, or records why this query has no vector, and checkpoints the outcome.
    async fn embedQueryVector(
        &self,
        lease: &QueryLease,
        work: &QueryWork,
        authority: &DispatchAuthority,
    ) -> Result<QueryVector> {
        let plan = &work.request.plan;
        let saved = if plan.denseCandidates == 0 {
            QueryVector {
                vector: None,
                reason: Some("disabled".into()),
            }
        } else if let (Some(binding), Some(spec)) = (
            &work.generation.embedding,
            &work.generation.target.spec.embedding,
        ) {
            self.store
                .beginMemoryQueryModel(lease, now(), "vector")
                .await?;
            let result = self
                .embedMemoryOwned(
                    binding,
                    spec,
                    CapabilityInvocation {
                        context: None,
                        authority,
                        consumer: "memory.query.embedding",
                        operation: &format!("query:{}:vector", lease.id),
                        fingerprint: Some(&spec.fingerprint),
                    },
                    std::slice::from_ref(&work.request.query),
                    &self.shutdown,
                )
                .await;
            match result {
                Ok(mut value) => QueryVector {
                    vector: Some(value.remove(0)),
                    reason: None,
                },
                Err(error) if plan.vectorFailure == "lexical" => QueryVector {
                    vector: None,
                    reason: Some(error.code),
                },
                Err(error) => return Err(error),
            }
        } else if plan.vectorFailure == "lexical" {
            QueryVector {
                vector: None,
                reason: Some("memory.vectorUnavailable".into()),
            }
        } else {
            return Err(Fault::new(
                "memory.vectorUnavailable",
                "Published generation has no dense index",
            ));
        };
        self.store
            .checkpointMemoryQuery(lease, now(), "vector", &saved)
            .await?;
        Ok(saved)
    }
    /// Reads the lexical and dense candidates from the fixed index snapshot and checkpoints them.
    async fn collectQueryCandidates(
        &self,
        lease: &QueryLease,
        work: &QueryWork,
        authority: &DispatchAuthority,
    ) -> Result<QueryCandidates> {
        let plan = &work.request.plan;
        let vector = match work.checkpoint::<QueryVector>("vector")? {
            Some(saved) => saved,
            None => self.embedQueryVector(lease, work, authority).await?,
        };
        let engine = self.memoryIndexEngine().await?;
        let snapshot = work
            .generation
            .snapshot
            .as_ref()
            .ok_or_else(|| invalid("Query has no fixed index snapshot"))?;
        let filter = candidateFilter(&work.request);
        let lexical = if plan.lexicalCandidates > 0 {
            engine
                .candidates(
                    snapshot,
                    &CandidateQuery::Lexical(work.request.query.clone()),
                    &filter,
                    plan.lexicalCandidates as usize,
                )
                .await?
        } else {
            vec![]
        };
        let mut vectorReason = vector.reason;
        let dense = if let Some(vector) = vector.vector {
            let fingerprint = work
                .generation
                .target
                .spec
                .embedding
                .as_ref()
                .ok_or_else(|| invalid("Query vector has no pinned model"))?
                .fingerprint
                .clone();
            match engine
                .candidates(
                    snapshot,
                    &CandidateQuery::Dense {
                        vector,
                        fingerprint,
                    },
                    &filter,
                    plan.denseCandidates as usize,
                )
                .await
            {
                Ok(rows) => rows,
                Err(error) if plan.vectorFailure == "lexical" => {
                    vectorReason = Some(error.code);
                    vec![]
                }
                Err(error) => return Err(error),
            }
        } else {
            vec![]
        };
        let saved = QueryCandidates {
            lexical,
            dense,
            vectorReason,
        };
        // Validate bounds and identities before making this checkpoint durable.
        fuse(
            &fusionPlan(plan),
            saved.lexical.clone(),
            saved.dense.clone(),
        )?;
        self.store
            .checkpointMemoryQuery(lease, now(), "candidates", &saved)
            .await?;
        Ok(saved)
    }
    /// Reorders the leading candidates with the reranker, or records why the fused order stands.
    async fn rerankQueryCandidates(
        &self,
        lease: &QueryLease,
        work: &QueryWork,
        authority: &DispatchAuthority,
        binding: &ResolvedCapability,
        valid: &[(
            ArmillaryCore::MemoryRetrieval::FusedCandidate,
            MemoryEvidenceSnippet,
        )],
        ranking: &mut QueryRanking,
    ) -> Result<()> {
        let plan = &work.request.plan;
        let count = valid.len().min(plan.rerankCandidates as usize);
        let prefix: Vec<_> = valid
            .iter()
            .take(count)
            .map(|(candidate, _)| candidate.clone())
            .collect();
        let documents: Vec<_> = valid
            .iter()
            .take(count)
            .map(|(_, document)| {
                searchText(
                    document.headingPath.as_deref().unwrap_or_default(),
                    &document.kind,
                    &document.content,
                )
            })
            .collect();
        let input = json!({"query":work.request.query,"documents":documents,"topN":count});
        let result = if count == 0 {
            Ok(vec![])
        } else if documents
            .iter()
            .any(|document| document.chars().count() > 8192)
            || ArmillaryCore::StableJson::toVec(&input)
                .map_err(invalid)?
                .len()
                > crate::Limits::RERANK_INPUT_BYTES
        {
            Err(Fault::new(
                "memory.rerankBudget",
                "Ranking prefix exceeds capability input bounds",
            ))
        } else {
            self.store
                .beginMemoryQueryModel(lease, now(), "ranked")
                .await?;
            self.capabilities
                .callGoverned(
                    CapabilityInvocation {
                        context: None,
                        authority,
                        consumer: "memory.query.rerank",
                        operation: &format!("query:{}:ranked", lease.id),
                        fingerprint: None,
                    },
                    binding,
                    &input,
                    &self.shutdown,
                )
                .await
                .and_then(|output| rerank(prefix, &output.data))
        };
        match result {
            Ok(rows) => {
                ranking.truncated = ranking.candidates.len() > rows.len();
                ranking.candidates = rows;
                if let Some(minimum) = plan.minRerankScore {
                    ranking
                        .candidates
                        .retain(|candidate| candidate.score >= minimum);
                }
                ranking.stages.push(stage("rerank", count, None));
            }
            Err(error) if plan.rerankFailure == "fused" => {
                ranking.stages.push(stage("rerank", 0, Some(&error.code)))
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}
