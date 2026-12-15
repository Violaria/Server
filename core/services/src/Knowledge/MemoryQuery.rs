use super::*;
use crate::CapabilityRouting::CapabilityInvocation;
use crate::MemoryIndexMaintenance::Now;
use ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority;
use ArmillaryServerPorts::{MemoryIndexContracts::*, MemoryQuery::*, MemoryRetrieval::Fuse};

/// Queries one Host runs at the same time.
const ConcurrentQueries: usize = 4;
/// Generations remembered as read in full since this Host started.
const VerifiedGenerations: usize = 64;

impl MemoryService {
    pub async fn RecallMemory(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Request: MemoryRecallRequest,
    ) -> Result<MemoryQueryView> {
        if Request.OperationId.starts_with("context:") {
            return Err(Fault::New(
                "Memory.OperationReserved",
                "Operation identity belongs to Run context selection",
            ));
        }
        // A recall outside a Session reranks with the newest binding revision.
        let Rerank = match &Request.Plan.Rerank {
            Some(Rerank) => Some(self.Store.Exact("CapabilityBindings", Rerank).await?),
            None => None,
        };
        self.RecallMemoryOwned(Archive, Workspace, Request, Rerank.as_ref())
            .await
    }
    /// A recall of `Archive`, reranked with the binding revision `Rerank`
    /// when its plan names a reranker.
    pub(crate) async fn RecallMemoryOwned(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Request: MemoryRecallRequest,
        Rerank: Option<&VersionRef>,
    ) -> Result<MemoryQueryView> {
        ValidateRequest(&Request)?;
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        let Reranker = match Rerank {
            Some(Rerank) => Some(self.Configuration.ExactCapabilityBinding(Rerank).await?),
            None => None,
        };
        self.Store
            .RequestMemoryQuery(&Archive, Workspace, &Request, Reranker.as_ref())
            .await
    }
    pub async fn MemoryQuery(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Id: &str,
    ) -> Result<MemoryQueryView> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store.MemoryQuery(&Archive, Workspace, Id).await
    }
    pub async fn MemoryQueryPage(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Page: MemoryQueryPageRequest,
    ) -> Result<MemoryQueryPage> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store.MemoryQueryPage(&Archive, Workspace, &Page).await
    }
    pub async fn ReadMemoryCitation(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Input: MemoryCitationRead,
    ) -> Result<Option<MemoryEvidenceSnippet>> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store
            .ReadMemoryCitation(&Archive, Workspace, &Input)
            .await
    }
    pub async fn RetryMemoryQuery(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryQueryView> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store
            .MutateMemoryQuery(&Archive, Workspace, Id, Epoch, true)
            .await
    }
    pub async fn CancelMemoryQuery(
        &self,
        Archive: &VersionRef,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryQueryView> {
        let Archive = self.MemoryArchiveConfig(Archive, Workspace).await?;
        self.Store
            .MutateMemoryQuery(&Archive, Workspace, Id, Epoch, false)
            .await
    }
    pub(crate) fn StartMemoryQueries(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Intervals = self.Config.Intervals;
        let Store = self.Store.clone();
        self.Tasks.spawn(async move {
            // New work arrives as a change; an expired lease or a due retry of
            // other work arrives only with the clock.
            let mut Work = match Store.Subscribe(Topic::MemoryQueries).await {
                Ok(Work) => Work,
                Err(Error) => {
                    eprintln!("Memory query dispatcher: {}", Error.Code);
                    return;
                }
            };
            let mut Timer=tokio::time::interval(crate::WakeTimers::Period(Intervals.MemoryLeaseScanMs));Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Queries wait mostly on models, so several run at once; one slow
            // query does not hold up the recall of another Session.
            let Slots = Arc::new(tokio::sync::Semaphore::new(ConcurrentQueries));
            loop {
                tokio::select! {biased; _=Shutdown.cancelled()=>return, _=Timer.tick()=>{}, _=Work.Changed()=>{}}
                loop {
                    let Slot = tokio::select! {
                        biased;
                        _=Shutdown.cancelled()=>return,
                        Slot=Slots.clone().acquire_owned()=>Slot.expect("the slots stay open"),
                    };
                    let Some(Memory) = Weak.upgrade() else { return };
                    let Lease = match Memory
                        .Store
                        .ClaimMemoryQuery(Now(), crate::Limits::MemoryLeaseMs)
                        .await
                    {
                        Ok(Some(Lease)) => Lease,
                        Ok(None) => break,
                        Err(Error) => {
                            eprintln!("Memory query dispatcher: {}", Error.Code);
                            break;
                        }
                    };
                    let Tasks = Memory.Tasks.clone();
                    Tasks.spawn(async move {
                        Memory.ServeMemoryQuery(Lease).await;
                        drop(Slot);
                    });
                }
            }
        });
    }
    /// Runs one claimed query to its end while its lease is renewed.
    async fn ServeMemoryQuery(&self, Lease: QueryLease) {
        let Renew = async {
            let mut Timer = tokio::time::interval(crate::WakeTimers::Period(
                self.Config.Intervals.LeaseRenewalMs,
            ));
            Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                Timer.tick().await;
                if let Err(Error) = self
                    .Store
                    .RenewMemoryQuery(&Lease, Now(), crate::Limits::MemoryLeaseMs)
                    .await
                {
                    break Err(Error);
                }
            }
        };
        let Result = tokio::select! {
            biased;
            // Leave accepted work durable when the Host exits.
            _=self.Shutdown.cancelled()=>return,
            Result=Renew=>Result,
            Result=self.RunMemoryQuery(&Lease)=>Result,
        };
        if let Err(Error) = Result {
            if let Err(Mark) = self.Store.FailMemoryQuery(&Lease, &Error.Code).await {
                eprintln!("Memory query failure receipt: {}", Mark.Code);
            }
            eprintln!("Memory query {}: {}", Lease.Id, Error.Code);
        }
    }
    /// Reads the whole frozen index once for each generation this Host serves.
    /// A damaged one is withdrawn, and the Host builds it again.
    async fn CheckMemoryIndex(&self, Snapshot: &IndexSnapshot) -> Result<()> {
        if let Err(Error) = self.MemoryIndexEngine().await?.Verify(Snapshot).await {
            self.MemoryVerified
                .lock()
                .await
                .remove(&Snapshot.Target.Generation);
            self.Store.InvalidateMemoryIndex(Snapshot).await?;
            return Err(Fault::New(
                "Memory.IndexCorrupt",
                "Frozen derived index failed verification",
            )
            .Param("Cause", Error.Code));
        }
        let mut Verified = self.MemoryVerified.lock().await;
        if Verified.len() >= VerifiedGenerations {
            Verified.clear();
        }
        Verified.insert(Snapshot.Target.Generation.clone());
        Ok(())
    }
    async fn RunMemoryQuery(&self, Lease: &QueryLease) -> Result<()> {
        let Work = self
            .Store
            .RenewMemoryQuery(Lease, Now(), crate::Limits::MemoryLeaseMs)
            .await?;
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
                Kind: "SpaceJob".into(),
                Authority: Work.View.Space.Authority.clone(),
                SpaceId: Work.View.Space.SpaceId.clone(),
                JobId: Lease.Id.clone(),
            }),
            Fence: Some(GatewayExecutionFence {
                Kind: "MemoryQuery".into(),
                Epoch: Lease.Epoch,
            }),
        };
        if Work.Checkpoints.contains_key("Ranked") {
            return self.Store.PublishMemoryQuery(Lease, Now()).await;
        }
        let Snapshot = Work
            .Generation
            .Snapshot
            .as_ref()
            .ok_or_else(|| Invalid("Query has no fixed index snapshot"))?;
        if !Work.Checkpoints.contains_key("Candidates")
            && !self
                .MemoryVerified
                .lock()
                .await
                .contains(&Snapshot.Target.Generation)
        {
            self.CheckMemoryIndex(Snapshot).await?;
        }
        let Plan = &Work.Request.Plan;
        let mut Candidates = match Work.Checkpoint::<QueryCandidates>("Candidates")? {
            Some(Saved) => Saved,
            None => match self.CollectQueryCandidates(Lease, &Work, &Authority).await {
                Ok(Candidates) => Candidates,
                // An index that fails to read may have been damaged since it
                // was verified.
                Err(Error)
                    if matches!(
                        Error.Code.as_str(),
                        "Memory.IndexStorage" | "Memory.IndexInvalid"
                    ) =>
                {
                    self.CheckMemoryIndex(Snapshot).await?;
                    return Err(Error);
                }
                Err(Error) => return Err(Error),
            },
        };
        if let Some(Minimum) = Plan.MinSimilarity {
            Candidates
                .Dense
                .retain(|Candidate| Candidate.Score >= Minimum);
        }
        let Fused = Fuse(
            &FusionPlan(Plan),
            Candidates.Lexical.clone(),
            Candidates.Dense.clone(),
        )?;
        let FullCount = Fused.len();
        let mut Valid = self
            .Store
            .MemoryQueryCandidates(Lease, Now(), &Fused)
            .await?;
        // What the caller already has, and repetitions of one text, would take
        // the place of other evidence.
        let Excluded = Work
            .Request
            .ExcludeDigests
            .as_ref()
            .map_or(&[][..], Vec::as_slice);
        let mut Texts = std::collections::BTreeSet::new();
        Valid.retain(|(Candidate, Snippet)| {
            !Excluded.contains(&Candidate.Chunk.Source.Digest)
                && Texts.insert(ArmillaryServerPorts::Digest(Snippet.Content.as_bytes()))
        });
        let Discarded = (FullCount - Valid.len()) as u64;
        let mut Ranking = QueryRanking {
            Candidates: Valid
                .iter()
                .map(|(Candidate, _)| Candidate.clone())
                .collect(),
            Discarded,
            Truncated: false,
            Stages: vec![
                Stage(
                    "Lexical",
                    Candidates.Lexical.len(),
                    (Plan.LexicalCandidates == 0).then_some("Disabled"),
                ),
                Stage(
                    "Vector",
                    Candidates.Dense.len(),
                    Candidates.VectorReason.as_deref(),
                ),
                Stage("Fusion", FullCount, None),
            ],
        };
        if let Some(Binding) = &Work.Reranker {
            self.RerankQueryCandidates(Lease, &Work, &Authority, Binding, &Valid, &mut Ranking)
                .await?;
        } else {
            Ranking.Stages.push(Stage("Rerank", 0, Some("Disabled")));
        }
        Ranking.Stages.push(Stage(
            "Expansion",
            0,
            Some(if Plan.ExpandParent || Plan.NeighborChunks > 0 {
                "OnAuthorizedPageRead"
            } else {
                "Disabled"
            }),
        ));
        self.Store
            .CheckpointMemoryQuery(Lease, Now(), "Ranked", &Ranking)
            .await?;
        self.Store.PublishMemoryQuery(Lease, Now()).await
    }
    /// Embeds the query text, or records why this query has no vector, and checkpoints the outcome.
    async fn EmbedQueryVector(
        &self,
        Lease: &QueryLease,
        Work: &QueryWork,
        Authority: &DispatchAuthority,
    ) -> Result<QueryVector> {
        let Plan = &Work.Request.Plan;
        let Saved = if Plan.DenseCandidates == 0 {
            QueryVector {
                Vector: None,
                Reason: Some("Disabled".into()),
            }
        } else if let (Some(Binding), Some(Spec)) = (
            &Work.Generation.Embedding,
            &Work.Generation.Target.Spec.Embedding,
        ) {
            self.Store
                .BeginMemoryQueryModel(Lease, Now(), "Vector")
                .await?;
            let Result = self
                .EmbedMemoryOwned(
                    Binding,
                    Spec,
                    CapabilityInvocation {
                        Context: None,
                        Authority,
                        Consumer: "Memory.Query.Embedding",
                        Operation: &format!("query:{}:vector", Lease.Id),
                        Fingerprint: Some(&Spec.Fingerprint),
                    },
                    std::slice::from_ref(&Work.Request.Query),
                    &self.Shutdown,
                )
                .await;
            match Result {
                Ok(mut Value) => QueryVector {
                    Vector: Some(Value.remove(0)),
                    Reason: None,
                },
                Err(Error) if Plan.VectorFailure == "Lexical" => QueryVector {
                    Vector: None,
                    Reason: Some(Error.Code),
                },
                Err(Error) => return Err(Error),
            }
        } else if Plan.VectorFailure == "Lexical" {
            QueryVector {
                Vector: None,
                Reason: Some("Memory.VectorUnavailable".into()),
            }
        } else {
            return Err(Fault::New(
                "Memory.VectorUnavailable",
                "Published generation has no dense index",
            ));
        };
        self.Store
            .CheckpointMemoryQuery(Lease, Now(), "Vector", &Saved)
            .await?;
        Ok(Saved)
    }
    /// Reads the lexical and dense candidates from the fixed index snapshot and checkpoints them.
    async fn CollectQueryCandidates(
        &self,
        Lease: &QueryLease,
        Work: &QueryWork,
        Authority: &DispatchAuthority,
    ) -> Result<QueryCandidates> {
        let Plan = &Work.Request.Plan;
        let Vector = match Work.Checkpoint::<QueryVector>("Vector")? {
            Some(Saved) => Saved,
            None => self.EmbedQueryVector(Lease, Work, Authority).await?,
        };
        let Engine = self.MemoryIndexEngine().await?;
        let Snapshot = Work
            .Generation
            .Snapshot
            .as_ref()
            .ok_or_else(|| Invalid("Query has no fixed index snapshot"))?;
        let Filter = CandidateFilter(&Work.Request);
        let Lexical = if Plan.LexicalCandidates > 0 {
            Engine
                .Candidates(
                    Snapshot,
                    &CandidateQuery::Lexical(Work.Request.Query.clone()),
                    &Filter,
                    Plan.LexicalCandidates as usize,
                )
                .await?
        } else {
            vec![]
        };
        let mut VectorReason = Vector.Reason;
        let Dense = if let Some(Vector) = Vector.Vector {
            let Fingerprint = Work
                .Generation
                .Target
                .Spec
                .Embedding
                .as_ref()
                .ok_or_else(|| Invalid("Query vector has no pinned model"))?
                .Fingerprint
                .clone();
            match Engine
                .Candidates(
                    Snapshot,
                    &CandidateQuery::Dense {
                        Vector,
                        Fingerprint,
                    },
                    &Filter,
                    Plan.DenseCandidates as usize,
                )
                .await
            {
                Ok(Rows) => Rows,
                Err(Error) if Plan.VectorFailure == "Lexical" => {
                    VectorReason = Some(Error.Code);
                    vec![]
                }
                Err(Error) => return Err(Error),
            }
        } else {
            vec![]
        };
        let Saved = QueryCandidates {
            Lexical,
            Dense,
            VectorReason,
        };
        // Validate bounds and identities before making this checkpoint durable.
        Fuse(
            &FusionPlan(Plan),
            Saved.Lexical.clone(),
            Saved.Dense.clone(),
        )?;
        self.Store
            .CheckpointMemoryQuery(Lease, Now(), "Candidates", &Saved)
            .await?;
        Ok(Saved)
    }
    /// Reorders the leading candidates with the reranker, or records why the fused order stands.
    async fn RerankQueryCandidates(
        &self,
        Lease: &QueryLease,
        Work: &QueryWork,
        Authority: &DispatchAuthority,
        Binding: &ResolvedCapability,
        Valid: &[(
            ArmillaryServerPorts::MemoryRetrieval::FusedCandidate,
            MemoryEvidenceSnippet,
        )],
        Ranking: &mut QueryRanking,
    ) -> Result<()> {
        let Plan = &Work.Request.Plan;
        let Count = Valid.len().min(Plan.RerankCandidates as usize);
        let Prefix: Vec<_> = Valid
            .iter()
            .take(Count)
            .map(|(Candidate, _)| Candidate.clone())
            .collect();
        let Documents: Vec<_> = Valid
            .iter()
            .take(Count)
            .map(|(_, Document)| {
                SearchText(
                    Document.HeadingPath.as_ref().map_or(&[][..], Vec::as_slice),
                    &Document.Kind,
                    &Document.Content,
                )
            })
            .collect();
        let Input = json!({"Query":Work.Request.Query,"Documents":Documents,"TopN":Count});
        let Result = if Count == 0 {
            Ok(vec![])
        } else if Documents
            .iter()
            .any(|Document| Document.chars().count() > 8192)
            || ArmillaryServerPorts::StableJson::ToVec(&Input)
                .map_err(Invalid)?
                .len()
                > crate::Limits::RerankInputBytes
        {
            Err(Fault::New(
                "Memory.RerankBudget",
                "Ranking prefix exceeds capability input bounds",
            ))
        } else {
            self.Store
                .BeginMemoryQueryModel(Lease, Now(), "Ranked")
                .await?;
            self.Capabilities
                .CallGoverned(
                    CapabilityInvocation {
                        Context: None,
                        Authority,
                        Consumer: "Memory.Query.Rerank",
                        Operation: &format!("query:{}:ranked", Lease.Id),
                        Fingerprint: None,
                    },
                    Binding,
                    &Input,
                    &self.Shutdown,
                )
                .await
                .and_then(|Output| Rerank(Prefix, &Output.Data))
        };
        match Result {
            Ok(Rows) => {
                Ranking.Truncated = Ranking.Candidates.len() > Rows.len();
                Ranking.Candidates = Rows;
                if let Some(Minimum) = Plan.MinRerankScore {
                    Ranking
                        .Candidates
                        .retain(|Candidate| Candidate.Score >= Minimum);
                }
                Ranking.Stages.push(Stage("Rerank", Count, None));
            }
            Err(Error) if Plan.RerankFailure == "Fused" => {
                Ranking.Stages.push(Stage("Rerank", 0, Some(&Error.Code)))
            }
            Err(Error) => return Err(Error),
        }
        Ok(())
    }
}
