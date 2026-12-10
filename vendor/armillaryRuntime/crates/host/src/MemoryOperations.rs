//! Shared management boundary. HTTP and embedded clients use exactly this path;
//! only the outer transport authenticates a remote Host token.
use crate::*;

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|error| Fault::new("request.invalid", error.to_string()))
}

impl Host {
    /// One memory operation of an archive in a workspace the caller holds a
    /// grant for; another workspace reads as absent.
    pub async fn memoryOperation(
        &self,
        caller: &Caller,
        operation: &str,
        input: Value,
    ) -> Result<Value> {
        let (_, requestSchema, responseSchema, _) = MemoryOperations
            .iter()
            .find(|(path, ..)| *path == operation)
            .ok_or_else(|| Fault::new("memory.operationNotFound", "Unknown memory operation"))?;
        if ArmillaryCore::StableJson::toVec(&input)
            .map_err(|error| Fault::new("request.invalid", error.to_string()))?
            .len()
            > crate::Limits::MEMORY_REQUEST_BYTES
        {
            return Err(Fault::new(
                "request.tooLarge",
                format!(
                    "Memory request exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::MEMORY_REQUEST_BYTES)
                ),
            ));
        }
        ValidateDocument(requestSchema, &input).map_err(|error| Fault::new("request.invalid", error))?;
        let access: MemoryArchiveAccess = decode(input.clone())?;
        caller.require(
            ArmillaryCore::Principals::Resource::Workspaces,
            &access.workspaceId,
            || Fault::new("workspace.notFound", "Workspace does not exist"),
        )?;
        let archive = self
            .memoryArchiveConfig(&access.archive, &access.workspaceId)
            .await?;
        // Revocations can only remove copies; an old authorized archive scope
        // must still be usable for withdrawal after its current ACL was removed.
        if !matches!(
            operation,
            "federation/export" | "federation/receive" | "federation/grants/revoke"
        ) {
            self.store
                .authorizeMemoryArchive(&archive, &access.workspaceId)
                .await?;
        }
        let result = match operation.split('/').next() {
            Some("federation") => {
                self.federationOperation(operation, input, archive, &access)
                    .await?
            }
            Some("sources" | "backfill" | "captures") => {
                self.sourceOperation(operation, input, archive, &access)
                    .await?
            }
            Some("indexes") => {
                self.indexOperation(operation, input, archive, &access)
                    .await?
            }
            Some("queries" | "citations") => {
                self.queryOperation(operation, input, archive, &access)
                    .await?
            }
            _ => {
                return Err(Fault::new(
                    "memory.operationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        };
        ValidateDocument(responseSchema, &result)
            .map_err(|error| Fault::new("memory.responseInvalid", error))?;
        Ok(result)
    }
    /// Grants, exports and receipts of the federation of one archive.
    async fn federationOperation(
        &self,
        operation: &str,
        input: Value,
        archive: MemoryArchiveDefinition,
        access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let workspace = &access.workspaceId;
        Ok(match operation {
            "federation/identity" => {
                json!(self.store.memoryFederationIdentity(&self.hostId).await?)
            }
            "federation/grants/create" => {
                let request: MemoryGrantCreateOperation = decode(input)?;
                let _buffers = self.memoryContributions.lock().await;
                json!(
                    self.store
                        .createMemoryGrant(
                            &archive,
                            workspace,
                            &request.grant,
                            crate::MemoryFederation::nowMs()
                        )
                        .await?
                )
            }
            "federation/grants/list" => json!(self.store.memoryGrants(&archive, workspace).await?),
            "federation/grants/status" => {
                let request: MemoryGrantOperation = decode(input)?;
                json!(
                    self.store
                        .memoryGrant(&archive, workspace, &request.grantId)
                        .await?
                )
            }
            "federation/grants/revoke" => {
                let request: MemoryGrantControlOperation = decode(input)?;
                let mut buffers = self.memoryContributions.lock().await;
                let grant = self
                    .store
                    .revokeMemoryGrant(
                        &archive,
                        workspace,
                        &request.grantId,
                        request.expectedRevision,
                    )
                    .await?;
                buffers.remove(&request.grantId);
                json!(grant)
            }
            "federation/export" => {
                let request: MemoryExportOperation = decode(input)?;
                json!(
                    self.store
                        .exportMemoryPacket(
                            &archive,
                            workspace,
                            &request.grantId,
                            &request.operationId,
                            crate::MemoryFederation::nowMs()
                        )
                        .await?
                )
            }
            "federation/receive" => {
                let request: MemoryReceiveOperation = decode(input)?;
                json!(
                    self.receiveMemoryTransfer(&archive, workspace, request.packet)
                        .await?
                )
            }
            _ => {
                return Err(Fault::new(
                    "memory.operationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Sources, backfill and captures of one archive.
    async fn sourceOperation(
        &self,
        operation: &str,
        input: Value,
        archive: MemoryArchiveDefinition,
        access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let archiveRef = &access.archive;
        let workspace = &access.workspaceId;
        Ok(match operation {
            "sources/list" => {
                let request: MemorySourceListOperation = decode(input)?;
                json!(
                    self.store
                        .memorySourceList(&archive, workspace, &request.page)
                        .await?
                )
            }
            "sources/import" => {
                let request: MemoryImportOperation = decode(input)?;
                json!(
                    self.importMemorySource(archiveRef, workspace, request.source)
                        .await?
                )
            }
            "sources/read" => {
                let request: MemorySourceReadOperation = decode(input)?;
                json!(MemorySourceReadResult {
                    space: archive.identity,
                    document: self
                        .readMemorySource(archiveRef, workspace, &request.source)
                        .await?
                })
            }
            "sources/delete" => {
                let request: MemoryDeleteOperation = decode(input)?;
                json!(
                    self.deleteMemorySource(archiveRef, workspace, request.source)
                        .await?
                )
            }
            "backfill" => {
                let request: MemoryBackfillOperation = decode(input)?;
                json!(
                    self.backfillMemory(archiveRef, workspace, request.backfill)
                        .await?
                )
            }
            "captures/list" => json!(self.memoryCaptures(archiveRef, workspace).await?),
            "captures/retry" | "captures/cancel" => {
                let request: MemoryLeaseOperation = decode(input)?;
                json!(if operation == "captures/retry" {
                    self.retryMemoryCapture(
                        archiveRef,
                        workspace,
                        &request.lease.id,
                        request.lease.leaseEpoch,
                    )
                    .await?
                } else {
                    self.cancelMemoryCapture(
                        archiveRef,
                        workspace,
                        &request.lease.id,
                        request.lease.leaseEpoch,
                    )
                    .await?
                })
            }
            _ => {
                return Err(Fault::new(
                    "memory.operationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Index generations of one archive.
    async fn indexOperation(
        &self,
        operation: &str,
        input: Value,
        archive: MemoryArchiveDefinition,
        access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let archiveRef = &access.archive;
        let workspace = &access.workspaceId;
        Ok(match operation {
            "indexes/list" | "indexes/inspect" => {
                if operation == "indexes/inspect" {
                    self.inspectMemoryIndex(archiveRef, workspace).await?;
                }
                let engine = self.memoryIndexEngine().await?.identity();
                json!(
                    self.store
                        .memoryGenerationViews(&archive, workspace, None, &engine)
                        .await?
                )
            }
            "indexes/rebuild" => {
                let request: MemoryRebuildOperation = decode(input)?;
                let build = self
                    .rebuildMemoryIndex(
                        archiveRef,
                        workspace,
                        &request.rebuild.operationId,
                        request
                            .rebuild
                            .chunking
                            .as_ref()
                            .map(crate::MemoryIndexMaintenance::chunking),
                        request
                            .rebuild
                            .embedding
                            .as_ref()
                            .map(|embedding| (&embedding.binding, embedding.dimensions as usize)),
                    )
                    .await?;
                json!(
                    self.publicMemoryGeneration(&archive, workspace, &build.target.generation)
                        .await?
                )
            }
            "indexes/retry" | "indexes/cancel" => {
                let request: MemoryLeaseOperation = decode(input)?;
                let build = if operation == "indexes/retry" {
                    self.store
                        .retryMemoryGeneration(
                            &archive,
                            workspace,
                            &request.lease.id,
                            request.lease.leaseEpoch,
                        )
                        .await?
                } else {
                    self.store
                        .cancelMemoryGeneration(
                            &archive,
                            workspace,
                            &request.lease.id,
                            request.lease.leaseEpoch,
                        )
                        .await?
                };
                json!(
                    self.publicMemoryGeneration(&archive, workspace, &build.target.generation)
                        .await?
                )
            }
            "indexes/cleanup" => json!(MemoryCleanupResult {
                space: archive.identity,
                scheduled: self.cleanupMemoryIndexes(archiveRef, workspace).await?
            }),
            _ => {
                return Err(Fault::new(
                    "memory.operationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Recall queries and citations of one archive.
    async fn queryOperation(
        &self,
        operation: &str,
        input: Value,
        archive: MemoryArchiveDefinition,
        access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let archiveRef = &access.archive;
        let workspace = &access.workspaceId;
        Ok(match operation {
            "queries/recall" => {
                let request: MemoryRecallOperation = decode(input)?;
                json!(
                    self.recallMemory(archiveRef, workspace, request.recall)
                        .await?
                )
            }
            "queries/status" => {
                let request: MemoryQueryStatusOperation = decode(input)?;
                json!(
                    self.memoryQuery(archiveRef, workspace, &request.queryId)
                        .await?
                )
            }
            "queries/page" => {
                let request: MemoryPageOperation = decode(input)?;
                json!(
                    self.memoryQueryPage(archiveRef, workspace, request.page)
                        .await?
                )
            }
            "queries/retry" | "queries/cancel" => {
                let request: MemoryLeaseOperation = decode(input)?;
                json!(if operation == "queries/retry" {
                    self.retryMemoryQuery(
                        archiveRef,
                        workspace,
                        &request.lease.id,
                        request.lease.leaseEpoch,
                    )
                    .await?
                } else {
                    self.cancelMemoryQuery(
                        archiveRef,
                        workspace,
                        &request.lease.id,
                        request.lease.leaseEpoch,
                    )
                    .await?
                })
            }
            "citations/read" => {
                let request: MemoryReadOperation = decode(input)?;
                json!(MemoryCitationResult {
                    space: archive.identity,
                    evidence: self
                        .readMemoryCitation(archiveRef, workspace, request.read)
                        .await?
                })
            }
            _ => {
                return Err(Fault::new(
                    "memory.operationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    async fn publicMemoryGeneration(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
    ) -> Result<MemoryGenerationView> {
        let engine = self.memoryIndexEngine().await?.identity();
        self.store
            .memoryGenerationViews(archive, workspace, Some(id), &engine)
            .await?
            .items
            .into_iter()
            .next()
            .ok_or_else(|| {
                Fault::new(
                    "memory.generationNotFound",
                    "Index generation is unavailable",
                )
            })
    }
}
