use super::*;
use ArmillaryServerPorts::MemoryArchiveAccess::{self, MemoryArchive};

impl MemoryService {
    pub(crate) async fn MemoryArchiveConfig(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
    ) -> Result<MemoryArchiveDefinition> {
        if !self.Config.Workspaces.contains_key(Workspace) {
            return Err(Fault::New(
                "Workspace.NotAuthorized",
                "Workspace is not authorized by this Host",
            ));
        }
        let Archive: MemoryArchiveDefinition = serde_json::from_value(
            self.Configuration
                .Config("MemoryArchives", &Reference.Id, Reference.Revision)
                .await?,
        )
        .map_err(MemoryArchiveAccess::Invalid)?;
        if Archive.Identity.Authority != self.HostId {
            return Err(Fault::New(
                "Memory.Authority",
                "Archive belongs to a different Host",
            ));
        }
        MemoryArchiveAccess::Authorize(&Archive, Workspace)?;
        Ok(Archive)
    }

    pub async fn ImportMemorySource(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Input: MemorySourceWrite,
    ) -> Result<MemorySourceVersion> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        if Input.Provenance.Web.is_some()
            || Input.OperationId.starts_with("research:")
            || Input.SourceId.starts_with("research:")
            || Input.OperationId.starts_with("capture:")
            || ArmillaryServerPorts::MemoryCapture::Captured(&Input.SourceId)
            || ArmillaryServerPorts::Memory::IsEntry(&Input.SourceId)
            || Input.SourceId.starts_with("transfer:")
            || Input.OperationId.starts_with("transfer:")
        {
            return Err(Fault::New(
                "Memory.SourceReserved",
                "Source identity belongs to automatic journal capture",
            ));
        }
        if !matches!(
            Input.Provenance.Kind,
            MemorySourceKind::Document | MemorySourceKind::CuratedNote
        ) || !matches!(
            Input.Actor,
            MemorySourceActor::User | MemorySourceActor::External | MemorySourceActor::Derived
        ) || Input.Provenance.SessionId.is_some()
            || Input.Provenance.RunId.is_some()
            || Input.Provenance.CallId.is_some()
            || Input.Provenance.BlockIndex.is_some()
            || Input.Provenance.Origin.is_some()
            || Input.Provenance.Execution.is_some()
        {
            return Err(Fault::New(
                "Memory.SourceProvenance",
                "Imports cannot impersonate committed local or transferred records",
            ));
        }
        self.Store.WriteSource(&Archive, Workspace, &Input).await
    }

    pub async fn ReadMemorySource(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store.ReadSource(&Archive, Workspace, Source).await
    }

    pub async fn DeleteMemorySource(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Input: MemorySourceDelete,
    ) -> Result<MemorySourceVersion> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store.DeleteSource(&Archive, Workspace, &Input).await
    }

    pub async fn BackfillMemory(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Input: MemoryBackfillRequest,
    ) -> Result<MemoryBackfillReceipt> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store.BackfillMemory(&Archive, Workspace, &Input).await
    }

    pub async fn MemoryCaptures(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
    ) -> Result<MemoryCaptureList> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store.MemoryCaptures(&Archive, Workspace).await
    }

    pub async fn RetryMemoryCapture(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store
            .RetryMemoryCapture(&Archive, Workspace, Id, Epoch)
            .await
    }

    pub async fn CancelMemoryCapture(
        &self,
        Reference: &VersionRef,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let Archive = self.MemoryArchiveConfig(Reference, Workspace).await?;
        self.Store
            .CancelMemoryCapture(&Archive, Workspace, Id, Epoch)
            .await
    }
}
