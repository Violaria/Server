use super::*;
use ArmillaryServerPorts::SourceContext;

fn FrameBytes(
    Context: &SourceMemoryContext,
    Items: &[SourceMemoryContextItem],
    Contributions: &Option<Vec<MemoryContributionEvidence>>,
    Reader: &str,
) -> usize {
    SourceContext::Rendered(
        &SourceMemoryEvidence {
            Context: Context.clone(),
            Items: Items.to_vec(),
            Contributions: Contributions.clone(),
            Withheld: Context.Recalls.iter().map(SourceContext::Withheld).sum(),
        },
        Reader,
    )
    .expect("typed source frame")
    .len()
}
/// How long a Run waits for its knowledge bases.
const KnowledgeTimeout: Duration = Duration::from_secs(10);

impl MemoryService {
    /// A recall a Run makes of `Archive`, the archive revision its Session
    /// froze, reranked with the binding revision the Session froze.
    pub(crate) async fn ContextQuery(
        &self,
        Context: &SessionContext,
        Archive: &VersionRef,
        Request: MemoryRecallRequest,
    ) -> Result<MemoryQueryReceipt> {
        let Rerank = match &Request.Plan.Rerank {
            Some(Rerank) => Some(ArmillaryServerPorts::Configuration::FrozenRevision(
                &Context.Snapshot,
                "CapabilityBindings",
                Rerank,
            )?),
            None => None,
        };
        let Accepted = self
            .RecallMemoryOwned(Archive, &Context.WorkspaceId, Request, Rerank.as_ref())
            .await?;
        // Subscribed before the first read: a change in between completes the wait.
        let mut Queries = self.Store.Subscribe(Topic::MemoryQueries).await?;
        loop {
            let Query = self
                .MemoryQuery(Archive, &Context.WorkspaceId, &Accepted.Id)
                .await?;
            match Query.State {
                MemoryQueryState::Ready => {
                    return Query.Receipt.ok_or_else(|| {
                        Fault::New("Memory.QueryInvalid", "Ready context query has no receipt")
                    });
                }
                MemoryQueryState::Failed | MemoryQueryState::Cancelled => {
                    return Err(Fault::New(
                        // A cancelled query stores no code of its own; its waiter reports the generic failure.
                        Query
                            .ErrorCode
                            .as_ref()
                            .map_or("Memory.QueryFailed", String::as_str),
                        "Source context query did not complete",
                    ));
                }
                _ => {}
            }
            tokio::select! {biased;_=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()),_=self.Shutdown.cancelled()=>return Err(Fault::Cancelled()),_=Queries.Changed()=>{}}
        }
    }
    /// Searches the knowledge bases a Recipe recalls from. One that does not
    /// answer is named with the reason; the Run goes on without it.
    async fn RecallKnowledge(
        &self,
        Context: &SessionContext,
        Query: &str,
    ) -> Result<Option<Vec<KnowledgeRecall>>> {
        let Some(Policy) = Context
            .Snapshot
            .Recipe
            .SourceMemory
            .as_ref()
            .and_then(|Policy| Policy.Knowledge.as_ref())
        else {
            return Ok(None);
        };
        let Authority = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Run(GatewayRunOwner {
                Kind: "Run".into(),
                SessionId: Context.SessionId.clone(),
                RunId: Context.RunId.clone(),
                AgentExecutionId: None,
            }),
            Fence: None,
        };
        let Input = json!({"Query":Query,"Limit":Policy.Limit});
        let (Authority, Input) = (&Authority, &Input);
        let Searches = Policy.Bases.iter().map(|Base| async move {
            let Resolved = Context
                .Snapshot
                .CapabilityBindings
                .as_ref()
                .and_then(|Bindings| Bindings.get(Base))
                .ok_or_else(|| {
                    Fault::New(
                        "Capability.NotBound",
                        "Knowledge base is not bound in this Session",
                    )
                })?;
            let Output = tokio::time::timeout(
                KnowledgeTimeout,
                self.Capabilities.CallGoverned(
                    CapabilityRouting::CapabilityInvocation {
                        Context: Some(Context),
                        Consumer: CapabilityRouting::Consumer(&Authority.Owner)?,
                        Authority,
                        Operation: &format!("knowledge:{Base}"),
                        Fingerprint: None,
                    },
                    Resolved,
                    Input,
                    &Context.Control.Cancel,
                ),
            )
            .await
            .map_err(|_| {
                Fault::New(
                    "Capability.Timeout",
                    "Knowledge base did not answer in time",
                )
            })??;
            serde_json::from_value::<Vec<KnowledgePassage>>(Output.Data["Passages"].clone())
                .map_err(|Error| Fault::New("Capability.Output", Error.to_string()))
        });
        let Found = futures_util::future::join_all(Searches).await;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let mut Remaining = Policy.MaxBytes as usize;
        let mut Recalls = Vec::new();
        for (Base, Found) in Policy.Bases.iter().zip(Found) {
            let (State, Reason, mut Passages) = match Found {
                Ok(Passages) => ("Ready", None, Passages),
                Err(Error) => ("Unavailable", Some(Error.Code), vec![]),
            };
            let mut Kept = Vec::new();
            for Passage in Passages.drain(..) {
                let Bytes = ArmillaryServerPorts::StableJson::ToVec(&Passage)
                    .expect("passage")
                    .len();
                if Bytes > Remaining {
                    break;
                }
                Remaining -= Bytes;
                Kept.push(Passage);
            }
            Recalls.push(KnowledgeRecall {
                Base: Base.clone(),
                State: State.into(),
                Reason,
                Passages: Kept,
            });
        }
        Ok(Some(Recalls))
    }
    pub(crate) async fn LoadSourceContext(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        let Some(Policy) = SourceContext::Policy(&Context.Snapshot)? else {
            return Ok(None);
        };
        if let Some(Frozen) = &Context.Snapshot.SourceMemoryContext {
            return Ok(Some(Frozen.clone()));
        }
        let (Message, Query, Truncated) = SourceContext::Query(Messages)?;
        let Visible = SourceContext::Visible(Messages, &Message);
        let Configured = Context
            .Snapshot
            .Recipe
            .SourceMemory
            .as_ref()
            .expect("policy");
        let mut Loaded = SourceMemoryContext {
            Contributions: Context.Snapshot.SourceMemoryContributions.clone(),
            Execution: Context.Snapshot.SourceMemoryExecution.clone(),
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            QueryMessageId: Message,
            QueryDigest: ArmillaryServerPorts::Digest(Query.as_bytes()),
            QueryTruncated: Truncated,
            Recalls: vec![],
            Knowledge: self.RecallKnowledge(Context, &Query).await?,
        };
        // Resolve all status metadata first so later aliases cannot displace an
        // earlier selection by unexpectedly increasing the frame's fixed overhead.
        for (Alias, Binding) in &Configured.Bindings {
            let Some(Recall) = &Binding.Recall else {
                continue;
            };
            let Request = MemoryRecallRequest {
                OperationId: SourceContext::ScopedOperation(
                    &Context.SessionId,
                    &Context.RunId,
                    Alias,
                    Context.Snapshot.SourceMemoryExecution.as_ref(),
                ),
                Query: Query.clone(),
                Plan: Recall.Plan.clone(),
                Filter: None,
                ExcludeDigests: Some(Visible.clone()),
            };
            let Archive = SourceContext::FrozenArchive(&Context.Snapshot, Alias)?;
            let Result = self.ContextQuery(Context, &Archive, Request).await;
            let Value = match Result {
                Ok(Receipt) => SourceMemoryRecall {
                    Memory: Alias.clone(),
                    Archive: Archive.clone(),
                    QueryId: Some(Receipt.Id),
                    State: "Ready".into(),
                    Reason: None,
                    Stages: Receipt.Stages,
                    Selections: vec![],
                    Truncated: Receipt.Truncated,
                    SourceWatermark: Some(Receipt.SourceWatermark),
                    IndexWatermark: Some(Receipt.IndexWatermark),
                    Withheld: Some(0),
                },
                Err(Error) if Error.Code != "Run.Cancelled" && Recall.OnUnavailable == "Omit" => {
                    SourceMemoryRecall {
                        Memory: Alias.clone(),
                        Archive,
                        QueryId: None,
                        State: "Unavailable".into(),
                        Reason: Some(Error.Code),
                        Stages: vec![],
                        Selections: vec![],
                        Truncated: false,
                        SourceWatermark: None,
                        IndexWatermark: None,
                        Withheld: None,
                    }
                }
                Err(Error) => return Err(Error),
            };
            Loaded.Recalls.push(Value);
        }
        let Contributions = if let Some(References) = &Loaded.Contributions {
            Some(self.ContributionEvidence(Context, References).await?)
        } else {
            None
        };
        let Reader = &Context.Snapshot.Recipe.Id;
        let mut Items = Vec::new();
        for Index in 0..Loaded.Recalls.len() {
            if Loaded.Recalls[Index].State != "Ready" {
                continue;
            }
            let Archive = Loaded.Recalls[Index].Archive.clone();
            let Alias = Loaded.Recalls[Index].Memory.clone();
            let QueryId = Loaded.Recalls[Index].QueryId.clone().expect("ready");
            let mut Offset = 0;
            'pages: loop {
                if Context.Control.Cancel.is_cancelled() {
                    return Err(Fault::Cancelled());
                }
                let Page = match self
                    .MemoryQueryPage(
                        &Archive,
                        &Context.WorkspaceId,
                        MemoryQueryPageRequest {
                            QueryId: QueryId.clone(),
                            Offset,
                            Limit: 100,
                        },
                    )
                    .await
                {
                    Ok(Page) => Page,
                    Err(Error)
                        if Configured.Bindings[&Alias]
                            .Recall
                            .as_ref()
                            .expect("recall")
                            .OnUnavailable
                            == "Omit" =>
                    {
                        let Recall = &mut Loaded.Recalls[Index];
                        Recall.State = "Unavailable".into();
                        Recall.Reason = Some(Error.Code);
                        Recall.Selections.clear();
                        Items.retain(|Item: &SourceMemoryContextItem| Item.Memory != Alias);
                        break;
                    }
                    Err(Error) => return Err(Error),
                };
                Loaded.Recalls[Index].Withheld =
                    Some(SourceContext::Withheld(&Loaded.Recalls[Index]) + Page.Withheld);
                for Evidence in Page.Items {
                    let Selection = SourceMemorySelection {
                        Citation: Evidence.Citation.clone(),
                        Expansion: Evidence.Expansion.clone(),
                    };
                    if Loaded.Recalls[Index].Selections.contains(&Selection) {
                        continue;
                    }
                    Loaded.Recalls[Index].Selections.push(Selection);
                    Items.push(SourceMemoryContextItem {
                        Memory: Alias.clone(),
                        Evidence,
                    });
                    if FrameBytes(&Loaded, &Items, &Contributions, Reader)
                        > Policy.MaxBytes as usize
                    {
                        Loaded.Recalls[Index].Selections.pop();
                        Items.pop();
                        Loaded.Recalls[Index].Truncated = true;
                        if Items.is_empty() && Loaded.Knowledge.is_none() {
                            return Err(Fault::New(
                                "Memory.ContextBudget",
                                "Source context cannot hold its first selected evidence item",
                            ));
                        }
                        break 'pages;
                    }
                }
                match Page.NextOffset {
                    Some(Next) if Next > Offset => Offset = Next,
                    None => break,
                    Some(_) => {
                        return Err(Fault::New(
                            "Memory.QueryInvalid",
                            "Context pagination failed to advance",
                        ));
                    }
                }
            }
        }
        // A late availability error can add metadata. Retain a deterministic
        // bounded prefix and record any removed items as truncation.
        while FrameBytes(&Loaded, &Items, &Contributions, Reader) > Policy.MaxBytes as usize {
            let Item = Items.pop().ok_or_else(|| {
                Fault::New(
                    "Memory.ContextBudget",
                    "Source context metadata exceeds configured budget",
                )
            })?;
            let Recall = Loaded
                .Recalls
                .iter_mut()
                .find(|Recall| Recall.Memory == Item.Memory)
                .expect("selected alias");
            Recall.Selections.retain(|Selection| {
                Selection.Citation != Item.Evidence.Citation
                    || Selection.Expansion != Item.Evidence.Expansion
            });
            Recall.Truncated = true;
        }
        SourceContext::ValidateContext(
            &Loaded,
            &Context.Snapshot,
            &Context.SessionId,
            &Context.RunId,
        )?;
        Ok(Some(Loaded))
    }
    pub(crate) async fn SourceContextEvidence(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        let Some(Frozen) = &Context.Snapshot.SourceMemoryContext else {
            return Ok(None);
        };
        SourceContext::ValidateContext(
            Frozen,
            &Context.Snapshot,
            &Context.SessionId,
            &Context.RunId,
        )?;
        let mut Output = SourceMemoryEvidence {
            Contributions: if let Some(References) = &Frozen.Contributions {
                Some(self.ContributionEvidence(Context, References).await?)
            } else {
                None
            },
            Context: Frozen.clone(),
            Items: vec![],
            Withheld: Frozen.Recalls.iter().map(SourceContext::Withheld).sum(),
        };
        for (Index, Recall) in Frozen.Recalls.iter().enumerate() {
            if Recall.State != "Ready" {
                continue;
            }
            let WithheldBefore = Output.Withheld;
            Output.Context.Recalls[Index].Selections.clear();
            let Authorization = async {
                let Archive = self
                    .MemoryArchiveConfig(&Recall.Archive, &Context.WorkspaceId)
                    .await?;
                self.Store
                    .AuthorizeMemoryArchive(&Archive, &Context.WorkspaceId)
                    .await
            }
            .await;
            if let Err(Error) = Authorization {
                let Policy = Context
                    .Snapshot
                    .Recipe
                    .SourceMemory
                    .as_ref()
                    .expect("validated")
                    .Bindings[&Recall.Memory]
                    .Recall
                    .as_ref()
                    .expect("validated");
                if Policy.OnUnavailable != "Omit" {
                    return Err(Error);
                }
                Output.Withheld += Recall.Selections.len() as u64;
                let Visible = &mut Output.Context.Recalls[Index];
                Visible.State = "Unavailable".into();
                Visible.Reason = Some(Error.Code);
                continue;
            }
            for Selection in &Recall.Selections {
                if Context.Control.Cancel.is_cancelled() {
                    return Err(Fault::Cancelled());
                }
                match self
                    .ReadMemoryCitation(
                        &Recall.Archive,
                        &Context.WorkspaceId,
                        MemoryCitationRead {
                            Citation: Selection.Citation.clone(),
                            MaxBytes: crate::Limits::CitationBytes,
                        },
                    )
                    .await
                {
                    Ok(Some(mut Evidence)) => {
                        Evidence.Expansion = Selection.Expansion.clone();
                        Output.Context.Recalls[Index]
                            .Selections
                            .push(Selection.clone());
                        Output.Items.push(SourceMemoryContextItem {
                            Memory: Recall.Memory.clone(),
                            Evidence,
                        });
                    }
                    Ok(None) => Output.Withheld += 1,
                    Err(Error) => {
                        let Policy = Context
                            .Snapshot
                            .Recipe
                            .SourceMemory
                            .as_ref()
                            .expect("validated")
                            .Bindings[&Recall.Memory]
                            .Recall
                            .as_ref()
                            .expect("validated");
                        if Policy.OnUnavailable != "Omit" {
                            return Err(Error);
                        }
                        // Discard every item from a revoked alias, including any
                        // read immediately before that ACL change.
                        Output.Items.retain(|Items| Items.Memory != Recall.Memory);

                        let Visible = &mut Output.Context.Recalls[Index];
                        Visible.Selections.clear();
                        Visible.State = "Unavailable".into();
                        Visible.Reason = Some(Error.Code);
                        Output.Withheld = WithheldBefore + Recall.Selections.len() as u64;
                        break;
                    }
                }
            }
        }
        // Validate both the reference-only projection and actual serialized size.
        SourceContext::Frame(&Output, &Context.Snapshot)?;
        Ok(Some(Output))
    }
}
