use crate::*;
use ArmillaryCore::SourceContext;

fn frameBytes(
    context: &SourceMemoryContext,
    items: &[SourceMemoryContextItem],
    contributions: &Option<Vec<MemoryContributionEvidence>>,
) -> usize {
    ArmillaryCore::StableJson::toVec(&json!({"sourceMemory":SourceMemoryEvidence {
        context: context.clone(), items: items.to_vec(), contributions: contributions.clone(),
        withheld: context.recalls.iter().map(SourceContext::withheld).sum(),
    }}))
    .expect("typed source frame")
    .len()
}
/// How long a Run waits for its knowledge bases.
const KNOWLEDGE_TIMEOUT: Duration = Duration::from_secs(10);

impl Host {
    pub(crate) async fn contextQuery(
        &self,
        context: &SessionContext,
        archive: &VersionRef,
        request: MemoryRecallRequest,
    ) -> Result<MemoryQueryReceipt> {
        let accepted = self
            .recallMemoryOwned(archive, &context.workspaceId, request)
            .await?;
        // Subscribed before the first read: a change in between completes the wait.
        let mut queries = self.store.subscribe(Topic::MemoryQueries).await?;
        loop {
            let query = self
                .memoryQuery(archive, &context.workspaceId, &accepted.id)
                .await?;
            match query.state {
                MemoryQueryState::Ready => {
                    return query.receipt.ok_or_else(|| {
                        Fault::new("memory.queryInvalid", "Ready context query has no receipt")
                    });
                }
                MemoryQueryState::Failed | MemoryQueryState::Cancelled => {
                    return Err(Fault::new(
                        // A cancelled query stores no code of its own; its waiter reports the generic failure.
                        query.errorCode.as_deref().unwrap_or("memory.queryFailed"),
                        "Source context query did not complete",
                    ));
                }
                _ => {}
            }
            tokio::select! {biased;_=context.control.cancel.cancelled()=>return Err(Fault::cancelled()),_=self.shutdown.cancelled()=>return Err(Fault::cancelled()),_=queries.changed()=>{}}
        }
    }
    /// Searches the knowledge bases a Recipe recalls from. One that does not
    /// answer is named with the reason; the Run goes on without it.
    async fn recallKnowledge(
        &self,
        context: &SessionContext,
        query: &str,
    ) -> Result<Option<Vec<KnowledgeRecall>>> {
        let Some(policy) = context
            .snapshot
            .recipe
            .sourceMemory
            .as_ref()
            .and_then(|policy| policy.knowledge.as_ref())
        else {
            return Ok(None);
        };
        let authority = ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Run(GatewayRunOwner {
                kind: "run".into(),
                sessionId: context.sessionId.clone(),
                runId: context.runId.clone(),
                agentExecutionId: None,
            }),
            fence: None,
        };
        let input = json!({"query":query,"limit":policy.limit});
        let (authority, input) = (&authority, &input);
        let searches = policy.bases.iter().map(|base| async move {
            let resolved = context
                .snapshot
                .capabilityBindings
                .as_ref()
                .and_then(|bindings| bindings.get(base))
                .ok_or_else(|| {
                    Fault::new(
                        "capability.notBound",
                        "Knowledge base is not bound in this Session",
                    )
                })?;
            let output = tokio::time::timeout(
                KNOWLEDGE_TIMEOUT,
                self.capabilities.callGoverned(
                    CapabilityRouting::CapabilityInvocation {
                        context: Some(context),
                        consumer: CapabilityRouting::consumer(&authority.owner)?,
                        authority,
                        operation: &format!("knowledge:{base}"),
                        fingerprint: None,
                    },
                    resolved,
                    input,
                    &context.control.cancel,
                ),
            )
            .await
            .map_err(|_| {
                Fault::new(
                    "capability.timeout",
                    "Knowledge base did not answer in time",
                )
            })??;
            serde_json::from_value::<Vec<KnowledgePassage>>(output.data["passages"].clone())
                .map_err(|error| Fault::new("capability.output", error.to_string()))
        });
        let found = futures_util::future::join_all(searches).await;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let mut remaining = policy.maxBytes as usize;
        let mut recalls = Vec::new();
        for (base, found) in policy.bases.iter().zip(found) {
            let (state, reason, mut passages) = match found {
                Ok(passages) => ("ready", None, passages),
                Err(error) => ("unavailable", Some(error.code), vec![]),
            };
            let mut kept = Vec::new();
            for passage in passages.drain(..) {
                let bytes = ArmillaryCore::StableJson::toVec(&passage)
                    .expect("passage")
                    .len();
                if bytes > remaining {
                    break;
                }
                remaining -= bytes;
                kept.push(passage);
            }
            recalls.push(KnowledgeRecall {
                base: base.clone(),
                state: state.into(),
                reason,
                passages: kept,
            });
        }
        Ok(Some(recalls))
    }
    pub(crate) async fn loadSourceContext(
        &self,
        context: &SessionContext,
        messages: &[Message],
    ) -> Result<Option<SourceMemoryContext>> {
        let Some(policy) = SourceContext::policy(&context.snapshot)? else {
            return Ok(None);
        };
        if let Some(frozen) = &context.snapshot.sourceMemoryContext {
            return Ok(Some(frozen.clone()));
        }
        let (message, query, truncated) = SourceContext::query(messages)?;
        let visible = SourceContext::visible(messages, &message);
        let configured = context
            .snapshot
            .recipe
            .sourceMemory
            .as_ref()
            .expect("policy");
        let mut loaded = SourceMemoryContext {
            contributions: context.snapshot.sourceMemoryContributions.clone(),
            execution: context.snapshot.sourceMemoryExecution.clone(),
            sessionId: context.sessionId.clone(),
            runId: context.runId.clone(),
            queryMessageId: message,
            queryDigest: ArmillaryCore::digest(query.as_bytes()),
            queryTruncated: truncated,
            recalls: vec![],
            knowledge: self.recallKnowledge(context, &query).await?,
        };
        // Resolve all status metadata first so later aliases cannot displace an
        // earlier selection by unexpectedly increasing the frame's fixed overhead.
        for (alias, binding) in &configured.bindings {
            let Some(recall) = &binding.recall else {
                continue;
            };
            let request = MemoryRecallRequest {
                operationId: SourceContext::scopedOperation(
                    &context.sessionId,
                    &context.runId,
                    alias,
                    context.snapshot.sourceMemoryExecution.as_ref(),
                ),
                query: query.clone(),
                plan: recall.plan.clone(),
                filter: None,
                excludeDigests: Some(visible.clone()),
            };
            let result = self.contextQuery(context, &binding.archive, request).await;
            let value = match result {
                Ok(receipt) => SourceMemoryRecall {
                    memory: alias.clone(),
                    archive: binding.archive.clone(),
                    queryId: Some(receipt.id),
                    state: "ready".into(),
                    reason: None,
                    stages: receipt.stages,
                    selections: vec![],
                    truncated: receipt.truncated,
                    sourceWatermark: Some(receipt.sourceWatermark),
                    indexWatermark: Some(receipt.indexWatermark),
                    withheld: Some(0),
                },
                Err(error) if error.code != "run.cancelled" && recall.onUnavailable == "omit" => {
                    SourceMemoryRecall {
                        memory: alias.clone(),
                        archive: binding.archive.clone(),
                        queryId: None,
                        state: "unavailable".into(),
                        reason: Some(error.code),
                        stages: vec![],
                        selections: vec![],
                        truncated: false,
                        sourceWatermark: None,
                        indexWatermark: None,
                        withheld: None,
                    }
                }
                Err(error) => return Err(error),
            };
            loaded.recalls.push(value);
        }
        let contributions = if let Some(references) = &loaded.contributions {
            Some(self.contributionEvidence(context, references).await?)
        } else {
            None
        };
        let mut items = Vec::new();
        for index in 0..loaded.recalls.len() {
            if loaded.recalls[index].state != "ready" {
                continue;
            }
            let archive = loaded.recalls[index].archive.clone();
            let alias = loaded.recalls[index].memory.clone();
            let queryId = loaded.recalls[index].queryId.clone().expect("ready");
            let mut offset = 0;
            'pages: loop {
                if context.control.cancel.is_cancelled() {
                    return Err(Fault::cancelled());
                }
                let page = match self
                    .memoryQueryPage(
                        &archive,
                        &context.workspaceId,
                        MemoryQueryPageRequest {
                            queryId: queryId.clone(),
                            offset,
                            limit: 100,
                        },
                    )
                    .await
                {
                    Ok(page) => page,
                    Err(error)
                        if configured.bindings[&alias]
                            .recall
                            .as_ref()
                            .expect("recall")
                            .onUnavailable
                            == "omit" =>
                    {
                        let recall = &mut loaded.recalls[index];
                        recall.state = "unavailable".into();
                        recall.reason = Some(error.code);
                        recall.selections.clear();
                        items.retain(|item: &SourceMemoryContextItem| item.memory != alias);
                        break;
                    }
                    Err(error) => return Err(error),
                };
                loaded.recalls[index].withheld =
                    Some(SourceContext::withheld(&loaded.recalls[index]) + page.withheld);
                for evidence in page.items {
                    let selection = SourceMemorySelection {
                        citation: evidence.citation.clone(),
                        expansion: evidence.expansion.clone(),
                    };
                    if loaded.recalls[index].selections.contains(&selection) {
                        continue;
                    }
                    loaded.recalls[index].selections.push(selection);
                    items.push(SourceMemoryContextItem {
                        memory: alias.clone(),
                        evidence,
                    });
                    if frameBytes(&loaded, &items, &contributions) > policy.maxBytes as usize {
                        loaded.recalls[index].selections.pop();
                        items.pop();
                        loaded.recalls[index].truncated = true;
                        if items.is_empty() && loaded.knowledge.is_none() {
                            return Err(Fault::new(
                                "memory.contextBudget",
                                "Source context cannot hold its first selected evidence item",
                            ));
                        }
                        break 'pages;
                    }
                }
                match page.nextOffset {
                    Some(next) if next > offset => offset = next,
                    None => break,
                    Some(_) => {
                        return Err(Fault::new(
                            "memory.queryInvalid",
                            "Context pagination failed to advance",
                        ));
                    }
                }
            }
        }
        // A late availability error can add metadata. Retain a deterministic
        // bounded prefix and record any removed items as truncation.
        while frameBytes(&loaded, &items, &contributions) > policy.maxBytes as usize {
            let item = items.pop().ok_or_else(|| {
                Fault::new(
                    "memory.contextBudget",
                    "Source context metadata exceeds configured budget",
                )
            })?;
            let recall = loaded
                .recalls
                .iter_mut()
                .find(|recall| recall.memory == item.memory)
                .expect("selected alias");
            recall.selections.retain(|selection| {
                selection.citation != item.evidence.citation
                    || selection.expansion != item.evidence.expansion
            });
            recall.truncated = true;
        }
        SourceContext::validateContext(
            &loaded,
            &context.snapshot,
            &context.sessionId,
            &context.runId,
        )?;
        Ok(Some(loaded))
    }
    pub(crate) async fn sourceContextEvidence(
        &self,
        context: &SessionContext,
    ) -> Result<Option<SourceMemoryEvidence>> {
        let Some(frozen) = &context.snapshot.sourceMemoryContext else {
            return Ok(None);
        };
        SourceContext::validateContext(
            frozen,
            &context.snapshot,
            &context.sessionId,
            &context.runId,
        )?;
        let mut output = SourceMemoryEvidence {
            contributions: if let Some(references) = &frozen.contributions {
                Some(self.contributionEvidence(context, references).await?)
            } else {
                None
            },
            context: frozen.clone(),
            items: vec![],
            withheld: frozen.recalls.iter().map(SourceContext::withheld).sum(),
        };
        for (index, recall) in frozen.recalls.iter().enumerate() {
            if recall.state != "ready" {
                continue;
            }
            let withheldBefore = output.withheld;
            output.context.recalls[index].selections.clear();
            let authorization = async {
                let archive = self
                    .memoryArchiveConfig(&recall.archive, &context.workspaceId)
                    .await?;
                self.store
                    .authorizeMemoryArchive(&archive, &context.workspaceId)
                    .await
            }
            .await;
            if let Err(error) = authorization {
                let policy = context
                    .snapshot
                    .recipe
                    .sourceMemory
                    .as_ref()
                    .expect("validated")
                    .bindings[&recall.memory]
                    .recall
                    .as_ref()
                    .expect("validated");
                if policy.onUnavailable != "omit" {
                    return Err(error);
                }
                output.withheld += recall.selections.len() as u64;
                let visible = &mut output.context.recalls[index];
                visible.state = "unavailable".into();
                visible.reason = Some(error.code);
                continue;
            }
            for selection in &recall.selections {
                if context.control.cancel.is_cancelled() {
                    return Err(Fault::cancelled());
                }
                match self
                    .readMemoryCitation(
                        &recall.archive,
                        &context.workspaceId,
                        MemoryCitationRead {
                            citation: selection.citation.clone(),
                            maxBytes: crate::Limits::CITATION_BYTES,
                        },
                    )
                    .await
                {
                    Ok(Some(mut evidence)) => {
                        evidence.expansion = selection.expansion.clone();
                        output.context.recalls[index]
                            .selections
                            .push(selection.clone());
                        output.items.push(SourceMemoryContextItem {
                            memory: recall.memory.clone(),
                            evidence,
                        });
                    }
                    Ok(None) => output.withheld += 1,
                    Err(error) => {
                        let policy = context
                            .snapshot
                            .recipe
                            .sourceMemory
                            .as_ref()
                            .expect("validated")
                            .bindings[&recall.memory]
                            .recall
                            .as_ref()
                            .expect("validated");
                        if policy.onUnavailable != "omit" {
                            return Err(error);
                        }
                        // Discard every item from a revoked alias, including any
                        // read immediately before that ACL change.
                        output.items.retain(|items| items.memory != recall.memory);

                        let visible = &mut output.context.recalls[index];
                        visible.selections.clear();
                        visible.state = "unavailable".into();
                        visible.reason = Some(error.code);
                        output.withheld = withheldBefore + recall.selections.len() as u64;
                        break;
                    }
                }
            }
        }
        // Validate both the reference-only projection and actual serialized size.
        SourceContext::frame(&output, &context.snapshot)?;
        Ok(Some(output))
    }
}
