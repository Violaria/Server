//! Shared management boundary. HTTP and embedded clients use exactly this path;
//! only the outer transport authenticates a remote Host token.
use super::*;

fn Decode<T: serde::de::DeserializeOwned>(Value: Value) -> Result<T> {
    serde_json::from_value(Value).map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))
}

impl MemoryService {
    /// One memory operation of an archive in a workspace the caller holds a
    /// grant for; another workspace reads as absent.
    pub async fn MemoryOperation(
        &self,
        Caller: &Caller,
        Operation: &str,
        Input: Value,
    ) -> Result<Value> {
        let (_, RequestSchema, ResponseSchema, _) = MemoryOperations
            .iter()
            .find(|(Path, ..)| *Path == Operation)
            .ok_or_else(|| Fault::New("Memory.OperationNotFound", "Unknown memory operation"))?;
        if ArmillaryServerPorts::StableJson::ToVec(&Input)
            .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?
            .len()
            > crate::Limits::MemoryRequestBytes
        {
            return Err(Fault::New(
                "Request.TooLarge",
                format!(
                    "Memory request exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::MemoryRequestBytes)
                ),
            ));
        }
        ValidateDocument(RequestSchema, &Input)
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Access: MemoryArchiveAccess = Decode(Input.clone())?;
        Caller.Require(
            ArmillaryServerPorts::Principals::Resource::Workspaces,
            &Access.WorkspaceId,
            || Fault::New("Workspace.NotFound", "Workspace does not exist"),
        )?;
        let Archive = self
            .MemoryArchiveConfig(&Access.Archive, &Access.WorkspaceId)
            .await?;
        // Revocations can only remove copies; an old authorized archive scope
        // must still be usable for withdrawal after its current ACL was removed.
        if !matches!(
            Operation,
            "Federation/Export" | "Federation/Receive" | "Federation/Grants/Revoke"
        ) {
            self.Store
                .AuthorizeMemoryArchive(&Archive, &Access.WorkspaceId)
                .await?;
        }
        let Result = match Operation.split('/').next() {
            Some("Federation") => {
                self.FederationOperation(Operation, Input, Archive, &Access)
                    .await?
            }
            Some("Sources" | "Entries" | "Backfill" | "Captures") => {
                self.SourceOperation(Operation, Input, Archive, &Access)
                    .await?
            }
            Some("Indexes") => {
                self.IndexOperation(Operation, Input, Archive, &Access)
                    .await?
            }
            Some("Queries" | "Citations") => {
                self.QueryOperation(Operation, Input, Archive, &Access)
                    .await?
            }
            _ => {
                return Err(Fault::New(
                    "Memory.OperationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        };
        ValidateDocument(ResponseSchema, &Result)
            .map_err(|Error| Fault::New("Memory.ResponseInvalid", Error))?;
        Ok(Result)
    }
    /// Grants, exports and receipts of the federation of one archive.
    async fn FederationOperation(
        &self,
        Operation: &str,
        Input: Value,
        Archive: MemoryArchiveDefinition,
        Access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let Workspace = &Access.WorkspaceId;
        Ok(match Operation {
            "Federation/Identity" => {
                json!(self.Store.MemoryFederationIdentity(&self.HostId).await?)
            }
            "Federation/Grants/Create" => {
                let Request: MemoryGrantCreateOperation = Decode(Input)?;
                let _Buffers = self.MemoryContributions.lock().await;
                json!(
                    self.Store
                        .CreateMemoryGrant(
                            &Archive,
                            Workspace,
                            &Request.Grant,
                            crate::MemoryFederation::NowMs()
                        )
                        .await?
                )
            }
            "Federation/Grants/List" => json!(self.Store.MemoryGrants(&Archive, Workspace).await?),
            "Federation/Grants/Status" => {
                let Request: MemoryGrantOperation = Decode(Input)?;
                json!(
                    self.Store
                        .MemoryGrant(&Archive, Workspace, &Request.GrantId)
                        .await?
                )
            }
            "Federation/Grants/Revoke" => {
                let Request: MemoryGrantControlOperation = Decode(Input)?;
                let mut Buffers = self.MemoryContributions.lock().await;
                let Grant = self
                    .Store
                    .RevokeMemoryGrant(
                        &Archive,
                        Workspace,
                        &Request.GrantId,
                        Request.ExpectedRevision,
                    )
                    .await?;
                Buffers.remove(&Request.GrantId);
                json!(Grant)
            }
            "Federation/Export" => {
                let Request: MemoryExportOperation = Decode(Input)?;
                json!(
                    self.Store
                        .ExportMemoryPacket(
                            &Archive,
                            Workspace,
                            &Request.GrantId,
                            &Request.OperationId,
                            crate::MemoryFederation::NowMs()
                        )
                        .await?
                )
            }
            "Federation/Receive" => {
                let Request: MemoryReceiveOperation = Decode(Input)?;
                json!(
                    self.ReceiveMemoryTransfer(&Archive, Workspace, Request.Packet)
                        .await?
                )
            }
            _ => {
                return Err(Fault::New(
                    "Memory.OperationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Sources, backfill and captures of one archive.
    async fn SourceOperation(
        &self,
        Operation: &str,
        Input: Value,
        Archive: MemoryArchiveDefinition,
        Access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let ArchiveRef = &Access.Archive;
        let Workspace = &Access.WorkspaceId;
        Ok(match Operation {
            "Sources/List" => {
                let Request: MemorySourceListOperation = Decode(Input)?;
                json!(
                    self.Store
                        .MemorySourceList(&Archive, Workspace, &Request.Page)
                        .await?
                )
            }
            "Sources/Import" => {
                let Request: MemoryImportOperation = Decode(Input)?;
                json!(
                    self.ImportMemorySource(ArchiveRef, Workspace, Request.Source)
                        .await?
                )
            }
            "Sources/Read" => {
                let Request: MemorySourceReadOperation = Decode(Input)?;
                json!(MemorySourceReadResult {
                    Space: Archive.Identity,
                    Document: self
                        .ReadMemorySource(ArchiveRef, Workspace, &Request.Source)
                        .await?
                })
            }
            "Entries/Write" => {
                let Request: MemoryEntryWriteOperation = Decode(Input)?;
                json!(
                    self.Store
                        .WriteMemoryEntry(
                            &Archive,
                            Workspace,
                            &Request.OperationId,
                            &Request.Entry,
                            None,
                        )
                        .await?
                )
            }
            "Sources/Delete" => {
                let Request: MemoryDeleteOperation = Decode(Input)?;
                json!(
                    self.DeleteMemorySource(ArchiveRef, Workspace, Request.Source)
                        .await?
                )
            }
            "Backfill" => {
                let Request: MemoryBackfillOperation = Decode(Input)?;
                json!(
                    self.BackfillMemory(ArchiveRef, Workspace, Request.Backfill)
                        .await?
                )
            }
            "Captures/List" => json!(self.MemoryCaptures(ArchiveRef, Workspace).await?),
            "Captures/Retry" | "Captures/Cancel" => {
                let Request: MemoryLeaseOperation = Decode(Input)?;
                json!(if Operation == "Captures/Retry" {
                    self.RetryMemoryCapture(
                        ArchiveRef,
                        Workspace,
                        &Request.Lease.Id,
                        Request.Lease.LeaseEpoch,
                    )
                    .await?
                } else {
                    self.CancelMemoryCapture(
                        ArchiveRef,
                        Workspace,
                        &Request.Lease.Id,
                        Request.Lease.LeaseEpoch,
                    )
                    .await?
                })
            }
            _ => {
                return Err(Fault::New(
                    "Memory.OperationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Index generations of one archive.
    async fn IndexOperation(
        &self,
        Operation: &str,
        Input: Value,
        Archive: MemoryArchiveDefinition,
        Access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let ArchiveRef = &Access.Archive;
        let Workspace = &Access.WorkspaceId;
        Ok(match Operation {
            "Indexes/List" | "Indexes/Inspect" => {
                if Operation == "Indexes/Inspect" {
                    self.InspectMemoryIndex(ArchiveRef, Workspace).await?;
                }
                let Engine = self.MemoryIndexEngine().await?.Identity();
                json!(
                    self.Store
                        .MemoryGenerationViews(&Archive, Workspace, None, &Engine)
                        .await?
                )
            }
            "Indexes/Rebuild" => {
                let Request: MemoryRebuildOperation = Decode(Input)?;
                let Build = self
                    .RebuildMemoryIndex(
                        ArchiveRef,
                        Workspace,
                        &Request.Rebuild.OperationId,
                        Request
                            .Rebuild
                            .Chunking
                            .as_ref()
                            .map(crate::MemoryIndexMaintenance::Chunking),
                        Request
                            .Rebuild
                            .Embedding
                            .as_ref()
                            .map(|Embedding| (&Embedding.Binding, Embedding.Dimensions as usize)),
                    )
                    .await?;
                json!(
                    self.PublicMemoryGeneration(&Archive, Workspace, &Build.Target.Generation)
                        .await?
                )
            }
            "Indexes/Retry" | "Indexes/Cancel" => {
                let Request: MemoryLeaseOperation = Decode(Input)?;
                let Build = if Operation == "Indexes/Retry" {
                    self.Store
                        .RetryMemoryGeneration(
                            &Archive,
                            Workspace,
                            &Request.Lease.Id,
                            Request.Lease.LeaseEpoch,
                        )
                        .await?
                } else {
                    self.Store
                        .CancelMemoryGeneration(
                            &Archive,
                            Workspace,
                            &Request.Lease.Id,
                            Request.Lease.LeaseEpoch,
                        )
                        .await?
                };
                json!(
                    self.PublicMemoryGeneration(&Archive, Workspace, &Build.Target.Generation)
                        .await?
                )
            }
            "Indexes/Cleanup" => json!(MemoryCleanupResult {
                Space: Archive.Identity,
                Scheduled: self.CleanupMemoryIndexes(ArchiveRef, Workspace).await?
            }),
            _ => {
                return Err(Fault::New(
                    "Memory.OperationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    /// Recall queries and citations of one archive.
    async fn QueryOperation(
        &self,
        Operation: &str,
        Input: Value,
        Archive: MemoryArchiveDefinition,
        Access: &MemoryArchiveAccess,
    ) -> Result<Value> {
        let ArchiveRef = &Access.Archive;
        let Workspace = &Access.WorkspaceId;
        Ok(match Operation {
            "Queries/Recall" => {
                let Request: MemoryRecallOperation = Decode(Input)?;
                json!(
                    self.RecallMemory(ArchiveRef, Workspace, Request.Recall)
                        .await?
                )
            }
            "Queries/Status" => {
                let Request: MemoryQueryStatusOperation = Decode(Input)?;
                json!(
                    self.MemoryQuery(ArchiveRef, Workspace, &Request.QueryId)
                        .await?
                )
            }
            "Queries/Page" => {
                let Request: MemoryPageOperation = Decode(Input)?;
                json!(
                    self.MemoryQueryPage(ArchiveRef, Workspace, Request.Page)
                        .await?
                )
            }
            "Queries/Retry" | "Queries/Cancel" => {
                let Request: MemoryLeaseOperation = Decode(Input)?;
                json!(if Operation == "Queries/Retry" {
                    self.RetryMemoryQuery(
                        ArchiveRef,
                        Workspace,
                        &Request.Lease.Id,
                        Request.Lease.LeaseEpoch,
                    )
                    .await?
                } else {
                    self.CancelMemoryQuery(
                        ArchiveRef,
                        Workspace,
                        &Request.Lease.Id,
                        Request.Lease.LeaseEpoch,
                    )
                    .await?
                })
            }
            "Citations/Read" => {
                let Request: MemoryReadOperation = Decode(Input)?;
                json!(MemoryCitationResult {
                    Space: Archive.Identity,
                    Evidence: self
                        .ReadMemoryCitation(ArchiveRef, Workspace, Request.Read)
                        .await?
                })
            }
            _ => {
                return Err(Fault::New(
                    "Memory.OperationNotFound",
                    "Unimplemented memory operation",
                ));
            }
        })
    }
    async fn PublicMemoryGeneration(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
    ) -> Result<MemoryGenerationView> {
        let Engine = self.MemoryIndexEngine().await?.Identity();
        self.Store
            .MemoryGenerationViews(Archive, Workspace, Some(Id), &Engine)
            .await?
            .Items
            .into_iter()
            .next()
            .ok_or_else(|| {
                Fault::New(
                    "Memory.GenerationNotFound",
                    "Index generation is unavailable",
                )
            })
    }
}
