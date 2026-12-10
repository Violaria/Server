use crate::*;
use ArmillaryCore::MemoryArchiveAccess::{self, MemoryArchive};

impl Host {
    pub(crate) async fn memoryArchiveConfig(
        &self,
        reference: &VersionRef,
        workspace: &str,
    ) -> Result<MemoryArchiveDefinition> {
        if !self.config.workspaces.contains_key(workspace) {
            return Err(Fault::new(
                "workspace.notAuthorized",
                "Workspace is not authorized by this Host",
            ));
        }
        let archive: MemoryArchiveDefinition = serde_json::from_value(
            self.config("memoryArchives", &reference.id, reference.revision)
                .await?,
        )
        .map_err(MemoryArchiveAccess::invalid)?;
        if archive.identity.authority != self.hostId {
            return Err(Fault::new(
                "memory.authority",
                "Archive belongs to a different Host",
            ));
        }
        MemoryArchiveAccess::authorize(&archive, workspace)?;
        Ok(archive)
    }

    pub async fn importMemorySource(
        &self,
        reference: &VersionRef,
        workspace: &str,
        input: MemorySourceWrite,
    ) -> Result<MemorySourceVersion> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        if input.provenance.web.is_some()
            || input.operationId.starts_with("research:")
            || input.sourceId.starts_with("research:")
            || input.operationId.starts_with("capture:")
            || ArmillaryCore::MemoryCapture::captured(&input.sourceId)
            || input.sourceId.starts_with("transfer:")
            || input.operationId.starts_with("transfer:")
        {
            return Err(Fault::new(
                "memory.sourceReserved",
                "Source identity belongs to automatic journal capture",
            ));
        }
        if !matches!(
            input.provenance.kind,
            MemorySourceKind::Document | MemorySourceKind::CuratedNote
        ) || !matches!(
            input.actor,
            MemorySourceActor::User | MemorySourceActor::External | MemorySourceActor::Derived
        ) || input.provenance.sessionId.is_some()
            || input.provenance.runId.is_some()
            || input.provenance.callId.is_some()
            || input.provenance.blockIndex.is_some()
            || input.provenance.origin.is_some()
            || input.provenance.execution.is_some()
        {
            return Err(Fault::new(
                "memory.sourceProvenance",
                "Imports cannot impersonate committed local or transferred records",
            ));
        }
        self.store.writeSource(&archive, workspace, &input).await
    }

    pub async fn readMemorySource(
        &self,
        reference: &VersionRef,
        workspace: &str,
        source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store.readSource(&archive, workspace, source).await
    }

    pub async fn deleteMemorySource(
        &self,
        reference: &VersionRef,
        workspace: &str,
        input: MemorySourceDelete,
    ) -> Result<MemorySourceVersion> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store.deleteSource(&archive, workspace, &input).await
    }

    pub async fn backfillMemory(
        &self,
        reference: &VersionRef,
        workspace: &str,
        input: MemoryBackfillRequest,
    ) -> Result<MemoryBackfillReceipt> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store.backfillMemory(&archive, workspace, &input).await
    }

    pub async fn memoryCaptures(
        &self,
        reference: &VersionRef,
        workspace: &str,
    ) -> Result<MemoryCaptureList> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store.memoryCaptures(&archive, workspace).await
    }

    pub async fn retryMemoryCapture(
        &self,
        reference: &VersionRef,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store
            .retryMemoryCapture(&archive, workspace, id, epoch)
            .await
    }

    pub async fn cancelMemoryCapture(
        &self,
        reference: &VersionRef,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let archive = self.memoryArchiveConfig(reference, workspace).await?;
        self.store
            .cancelMemoryCapture(&archive, workspace, id, epoch)
            .await
    }
}
