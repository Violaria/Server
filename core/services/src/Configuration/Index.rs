//! Frozen index and embedding configuration, shared by validation and rebuilding.
use super::*;
use crate::MemoryIndexMaintenance::Chunking as ParseChunking;
use ArmillaryServerPorts::{MemoryChunks::Chunking, MemoryIndexContracts::*};
impl ConfigurationService {
    pub(crate) async fn IndexSpec(
        &self,
        Chunking: Chunking,
        Embedding: Option<(&ConfigRef, usize)>,
    ) -> Result<(IndexSpec, Option<ResolvedCapability>)> {
        let (Resolved, Embedding) = match Embedding {
            Some((Binding, Dimensions)) => {
                let (Resolved, Spec) = self.MemoryEmbeddingBinding(Binding, Dimensions).await?;
                (Some(Resolved), Some(Spec))
            }
            None => (None, None),
        };
        Ok((
            IndexSpec {
                Chunking,
                Embedding,
            },
            Resolved,
        ))
    }
    /// The index an archive's configuration asks for.
    pub(crate) async fn ConfiguredIndex(
        &self,
        Archive: &MemoryArchiveDefinition,
    ) -> Result<(IndexSpec, Option<ResolvedCapability>)> {
        let Index = Archive.Index.as_ref();
        let Chunking = Index
            .and_then(|Index| Index.Chunking.as_ref())
            .map(ParseChunking)
            .unwrap_or_default();
        let Embedding = Index.and_then(|Index| Index.Embedding.as_ref());
        self.IndexSpec(
            Chunking,
            Embedding.map(|Embedding| (&Embedding.Binding, Embedding.Dimensions as usize)),
        )
        .await
    }
    /// Resolve space-owned work without creating a Session. Secrets stay indirect.
    pub async fn MemoryEmbeddingBinding(
        &self,
        Reference: &ConfigRef,
        Dimensions: usize,
    ) -> Result<(ResolvedCapability, EmbeddingSpec)> {
        let Resolved = self.MemoryCapabilityBinding(Reference).await?;
        let Spec = EmbeddingSpec::FromResolved(&Resolved, Dimensions)?;
        Ok((Resolved, Spec))
    }
    /// The capability binding `Reference` names, at the revision it resolves to.
    pub(crate) async fn MemoryCapabilityBinding(
        &self,
        Reference: &ConfigRef,
    ) -> Result<ResolvedCapability> {
        let Exact = self.Store.Exact("CapabilityBindings", Reference).await?;
        self.ExactCapabilityBinding(&Exact).await
    }
    /// The capability binding revision `Reference`, with the capability and
    /// instance it names by ID. The index fingerprint covers the revisions
    /// they resolve to.
    pub(crate) async fn ExactCapabilityBinding(
        &self,
        Reference: &VersionRef,
    ) -> Result<ResolvedCapability> {
        let Binding: CapabilityBinding = serde_json::from_value(
            self.Config("CapabilityBindings", &Reference.Id, Reference.Revision)
                .await?,
        )
        .map_err(Invalid)?;
        let Capability: CapabilityDefinition = serde_json::from_value(
            self.Store
                .ResolvedConfig("Capabilities", &Binding.Capability)
                .await?,
        )
        .map_err(Invalid)?;
        let Instance: BackendInstance = serde_json::from_value(
            self.Store
                .ResolvedConfig("Instances", &Binding.Instance)
                .await?,
        )
        .map_err(Invalid)?;
        let Instance = ArmillaryServerPorts::Configuration::BindingInstance(
            Instance,
            Some(&Binding.Capability.Id),
        );
        self.Capabilities.PinService(Binding, Capability, Instance)
    }
}
