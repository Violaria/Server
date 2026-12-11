//! Selected web evidence enters an archive only through a confirmed tool receipt.
use crate::*;

impl Store {
    pub async fn CollectResearchPage(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Request: &ResearchCollectRequest,
    ) -> Result<ResearchCollectReceipt> {
        ValidateDocument("ResearchCollectRequest", &json!(Request))
            .map_err(|Error| Fault::New("Research.Collection", Error))?;
        if Archive.Id != Request.Archive.Id || Archive.Revision != Request.Archive.Revision {
            return Err(Fault::New(
                "Research.Collection",
                "Archive does not match the selected revision",
            ));
        }
        // Artifact metadata can be supplied by an ordinary tool. It does not
        // establish that a network request or an accepted page ever existed.
        let Record = sqlx::query("SELECT Result,Owner FROM ResearchRequests WHERE SessionId=? AND State='Settled' AND json_extract(Result,'$.Receipt.Research.Evidence.Id')=?")
            .bind(&Request.SessionId).bind(&Request.EvidenceArtifactId)
            .fetch_optional(&self.Pool).await.map_err(Database)?
            .ok_or_else(|| Fault::New("Research.EvidenceMissing", "No confirmed research receipt owns this evidence"))?;
        let Result: ToolResult = Decode(Record.get("Result"))?;
        let Some(EffectReceipt::Research(Receipt)) = &Result.Receipt else {
            return Err(Fault::New(
                "Research.EvidenceInvalid",
                "Evidence has no research receipt",
            ));
        };
        let ToolPreview::Research(Preview) = &Receipt.Research.Preview else {
            return Err(Fault::New(
                "Research.EvidenceInvalid",
                "Evidence has no research preview",
            ));
        };
        if Result.IsError || !matches!(Preview.Research.Action, ResearchAction::Fetch(_)) {
            return Err(Fault::New(
                "Research.NotCollectable",
                "Only a successful fetched page can be collected",
            ));
        }
        let (Reference, Bytes) = self
            .Artifact(&Request.SessionId, &Request.EvidenceArtifactId)
            .await?;
        if Reference != Receipt.Research.Evidence {
            return Err(Fault::New(
                "Research.EvidenceInvalid",
                "Evidence differs from the accepted receipt",
            ));
        }
        let Value: Value = serde_json::from_slice(&Bytes).map_err(Database)?;
        ValidateDocument("ResearchPageEvidence", &Value)
            .map_err(|Error| Fault::New("Research.EvidenceInvalid", Error))?;
        let Evidence: ResearchPageEvidence = serde_json::from_value(Value).map_err(Database)?;
        let Owner: ResearchCallOwner = Decode(Record.get("Owner"))?;
        if Evidence.SessionId != Request.SessionId
            || Evidence.CallId != Result.CallId
            || Evidence.Id != Receipt.Research.RequestId
            || Evidence.Owner.as_ref() != Some(&Owner)
        {
            return Err(Fault::New(
                "Research.EvidenceInvalid",
                "Page ownership differs from its journal",
            ));
        }
        if !(200..300).contains(&Evidence.Status) || Evidence.UnsupportedReason.is_some() {
            return Err(Fault::New(
                "Research.NotCollectable",
                "Page does not contain supported source text",
            ));
        }
        let TextRef = Evidence.TextArtifact.as_ref().ok_or_else(|| {
            Fault::New(
                "Research.NotCollectable",
                "Page has no extracted text artifact",
            )
        })?;
        let (ActualText, Text) = self.Artifact(&Request.SessionId, &TextRef.Id).await?;
        if &ActualText != TextRef
            || Evidence.Text.Start != 0
            || Evidence.Text.End != Text.len() as u64
            || Evidence.Text.Text.as_bytes() != Text
            || Text.is_empty()
        {
            return Err(Fault::New(
                "Research.EvidenceInvalid",
                "Full page text differs from its accepted artifact",
            ));
        }
        let Input = MemorySourceWrite {
            OperationId: format!(
                "research:{}",
                Digest(Encode(&json!([Request.SessionId, Request.OperationId]))?.as_bytes())
            ),
            SourceId: format!(
                "research:{}",
                Digest(Encode(&json!([Request.SessionId, Request.EvidenceArtifactId]))?.as_bytes())
            ),
            ExpectedRevision: 0,
            Actor: MemorySourceActor::External,
            Provenance: MemorySourceProvenance {
                Agent: None,
                Kind: MemorySourceKind::Document,
                RecordId: Evidence.Id.clone(),
                SessionId: Some(Request.SessionId.clone()),
                RunId: match &Owner {
                    ResearchCallOwner::Run(Owner) => Some(Owner.RunId.clone()),
                    _ => None,
                },
                CallId: Some(Result.CallId),
                Origin: None,
                BlockIndex: None,
                Execution: match &Owner {
                    ResearchCallOwner::Run(_) => None,
                    ResearchCallOwner::Agent(Owner) => {
                        Some(MemoryExecutionScope::Agent(AgentMemoryExecution {
                            Kind: "Agent".into(),
                            AgentId: Owner.AgentId.clone(),
                            ExecutionId: Owner.ExecutionId.clone(),
                        }))
                    }
                    ResearchCallOwner::Workflow(Owner) => {
                        Some(MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                            Kind: "Workflow".into(),
                            JobId: Owner.JobId.clone(),
                            StepPath: Owner.StepId.clone(),
                        }))
                    }
                },
                Web: Some(ResearchPageProvenance {
                    EvidenceArtifactId: Request.EvidenceArtifactId.clone(),
                    OriginalUrl: Evidence.OriginalUrl,
                    FinalUrl: Evidence.FinalUrl,
                    RetrievedAt: Evidence.RetrievedAt,
                    MediaType: Evidence.MediaType,
                    Parser: Evidence.Parser,
                    RawSha256: Evidence.Raw.Sha256,
                    TextSha256: TextRef.Sha256.clone(),
                    Truncated: Evidence.Truncated,
                    ContentEncoding: Evidence.ContentEncoding,
                }),
            },
            MediaType: "text/plain".into(),
            Content: Evidence.Text.Text,
        };
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=? AND WorkspaceId=?)",
        )
        .bind(&Request.SessionId)
        .bind(Workspace)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if !Belongs {
            return Err(Fault::New(
                "Research.Workspace",
                "Research Session belongs to another workspace",
            ));
        }
        // Collection keys belong to the Session operation, not to a chosen
        // archive. The archive writer's own receipts are space-scoped, so also
        // reject moving an accepted operation to another archive space.
        let Moved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM MemorySourceReceipts WHERE Authority=? AND OperationId=? AND SpaceId!=?)",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Input.OperationId)
        .bind(&Archive.Identity.SpaceId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Moved {
            return Err(Fault::New(
                "Memory.ReceiptConflict",
                "Research collection key already selected another archive",
            ));
        }
        // Existing archive writes recheck current ACL/quotas and atomically
        // persist content, immutable provenance, index work and idempotency.
        let Version =
            MemoryArchive::WriteTransaction(&mut Transaction, Archive, Workspace, &Input).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(ResearchCollectReceipt {
            OperationId: Request.OperationId.clone(),
            SessionId: Request.SessionId.clone(),
            EvidenceArtifactId: Request.EvidenceArtifactId.clone(),
            Source: Version.Source,
        })
    }
}
