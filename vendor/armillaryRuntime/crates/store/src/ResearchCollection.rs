//! Selected web evidence enters an archive only through a confirmed tool receipt.
use crate::*;

impl Store {
    pub async fn collectResearchPage(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        request: &ResearchCollectRequest,
    ) -> Result<ResearchCollectReceipt> {
        ValidateDocument("ResearchCollectRequest", &json!(request))
            .map_err(|error| Fault::new("research.collection", error))?;
        if archive.id != request.archive.id || archive.revision != request.archive.revision {
            return Err(Fault::new(
                "research.collection",
                "Archive does not match the selected revision",
            ));
        }
        // Artifact metadata can be supplied by an ordinary tool. It does not
        // establish that a network request or an accepted page ever existed.
        let record = sqlx::query("SELECT Result,Owner FROM ResearchRequests WHERE SessionId=? AND State='settled' AND json_extract(Result,'$.receipt.research.evidence.id')=?")
            .bind(&request.sessionId).bind(&request.evidenceArtifactId)
            .fetch_optional(&self.pool).await.map_err(database)?
            .ok_or_else(|| Fault::new("research.evidenceMissing", "No confirmed research receipt owns this evidence"))?;
        let result: ToolResult = decode(record.get("Result"))?;
        let Some(EffectReceipt::Research(receipt)) = &result.receipt else {
            return Err(Fault::new(
                "research.evidenceInvalid",
                "Evidence has no research receipt",
            ));
        };
        let ToolPreview::Research(preview) = &receipt.research.preview else {
            return Err(Fault::new(
                "research.evidenceInvalid",
                "Evidence has no research preview",
            ));
        };
        if result.isError || !matches!(preview.research.action, ResearchAction::Fetch(_)) {
            return Err(Fault::new(
                "research.notCollectable",
                "Only a successful fetched page can be collected",
            ));
        }
        let (reference, bytes) = self
            .artifact(&request.sessionId, &request.evidenceArtifactId)
            .await?;
        if reference != receipt.research.evidence {
            return Err(Fault::new(
                "research.evidenceInvalid",
                "Evidence differs from the accepted receipt",
            ));
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(database)?;
        ValidateDocument("ResearchPageEvidence", &value)
            .map_err(|error| Fault::new("research.evidenceInvalid", error))?;
        let evidence: ResearchPageEvidence = serde_json::from_value(value).map_err(database)?;
        let owner: ResearchCallOwner = decode(record.get("Owner"))?;
        if evidence.sessionId != request.sessionId
            || evidence.callId != result.callId
            || evidence.id != receipt.research.requestId
            || evidence.owner.as_ref() != Some(&owner)
        {
            return Err(Fault::new(
                "research.evidenceInvalid",
                "Page ownership differs from its journal",
            ));
        }
        if !(200..300).contains(&evidence.status) || evidence.unsupportedReason.is_some() {
            return Err(Fault::new(
                "research.notCollectable",
                "Page does not contain supported source text",
            ));
        }
        let textRef = evidence.textArtifact.as_ref().ok_or_else(|| {
            Fault::new(
                "research.notCollectable",
                "Page has no extracted text artifact",
            )
        })?;
        let (actualText, text) = self.artifact(&request.sessionId, &textRef.id).await?;
        if &actualText != textRef
            || evidence.text.start != 0
            || evidence.text.end != text.len() as u64
            || evidence.text.text.as_bytes() != text
            || text.is_empty()
        {
            return Err(Fault::new(
                "research.evidenceInvalid",
                "Full page text differs from its accepted artifact",
            ));
        }
        let input = MemorySourceWrite {
            operationId: format!(
                "research:{}",
                digest(encode(&json!([request.sessionId, request.operationId]))?.as_bytes())
            ),
            sourceId: format!(
                "research:{}",
                digest(encode(&json!([request.sessionId, request.evidenceArtifactId]))?.as_bytes())
            ),
            expectedRevision: 0,
            actor: MemorySourceActor::External,
            provenance: MemorySourceProvenance {
                kind: MemorySourceKind::Document,
                recordId: evidence.id.clone(),
                sessionId: Some(request.sessionId.clone()),
                runId: match &owner {
                    ResearchCallOwner::Run(owner) => Some(owner.runId.clone()),
                    _ => None,
                },
                callId: Some(result.callId),
                origin: None,
                blockIndex: None,
                execution: match &owner {
                    ResearchCallOwner::Run(_) => None,
                    ResearchCallOwner::Agent(owner) => {
                        Some(MemoryExecutionScope::Agent(AgentMemoryExecution {
                            kind: "agent".into(),
                            agentId: owner.agentId.clone(),
                            executionId: owner.executionId.clone(),
                        }))
                    }
                    ResearchCallOwner::Workflow(owner) => {
                        Some(MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                            kind: "workflow".into(),
                            jobId: owner.jobId.clone(),
                            stepPath: owner.stepId.clone(),
                        }))
                    }
                },
                web: Some(ResearchPageProvenance {
                    evidenceArtifactId: request.evidenceArtifactId.clone(),
                    originalUrl: evidence.originalUrl,
                    finalUrl: evidence.finalUrl,
                    retrievedAt: evidence.retrievedAt,
                    mediaType: evidence.mediaType,
                    parser: evidence.parser,
                    rawSha256: evidence.raw.sha256,
                    textSha256: textRef.sha256.clone(),
                    truncated: evidence.truncated,
                    contentEncoding: evidence.contentEncoding,
                }),
            },
            mediaType: "text/plain".into(),
            content: evidence.text.text,
        };
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=? AND WorkspaceId=?)",
        )
        .bind(&request.sessionId)
        .bind(workspace)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if !belongs {
            return Err(Fault::new(
                "research.workspace",
                "Research Session belongs to another workspace",
            ));
        }
        // Collection keys belong to the Session operation, not to a chosen
        // archive. The archive writer's own receipts are space-scoped, so also
        // reject moving an accepted operation to another archive space.
        let moved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM MemorySourceReceipts WHERE Authority=? AND OperationId=? AND SpaceId!=?)",
        )
        .bind(&archive.identity.authority)
        .bind(&input.operationId)
        .bind(&archive.identity.spaceId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if moved {
            return Err(Fault::new(
                "memory.receiptConflict",
                "Research collection key already selected another archive",
            ));
        }
        // Existing archive writes recheck current ACL/quotas and atomically
        // persist content, immutable provenance, index work and idempotency.
        let version =
            MemoryArchive::writeTransaction(&mut transaction, archive, workspace, &input).await?;
        transaction.commit().await.map_err(database)?;
        Ok(ResearchCollectReceipt {
            operationId: request.operationId.clone(),
            sessionId: request.sessionId.clone(),
            evidenceArtifactId: request.evidenceArtifactId.clone(),
            source: version.source,
        })
    }
}
