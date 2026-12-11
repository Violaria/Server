use crate::CapabilityRouting::CapabilityInvocation;
use crate::*;
use ArmillaryCore::Gateway::Ledger::DispatchAuthority;
use ArmillaryCore::MemoryIndexContracts::{EmbeddingSpec, Invalid};

/// Texts and bytes of one embedding request.
const TextCount: usize = 64;
const ByteCount: usize = 120_000;
/// The most bytes one number of a vector takes in an answer.
const NumberBytes: usize = 26;

/// How many of the texts, from the first, one embedding request takes: no more
/// than its answer, as long as the binding lets it be, holds the vectors of.
pub(crate) fn EmbeddingBatch<'a>(
    Binding: &ResolvedCapability,
    Spec: &EmbeddingSpec,
    Texts: impl IntoIterator<Item = &'a String>,
) -> usize {
    let Answer = Binding.Binding.MaxOutputBytes as usize / (Spec.Dimensions * NumberBytes).max(1);
    let mut Bytes = 0;
    Texts
        .into_iter()
        .take(Answer.clamp(1, TextCount))
        .take_while(|Text| {
            Bytes += Text.len();
            Bytes <= ByteCount
        })
        .count()
        .max(1)
}

impl Host {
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
        let Instance =
            ArmillaryCore::Configuration::BindingInstance(Instance, Some(&Binding.Capability.Id));
        self.Capabilities.PinService(Binding, Capability, Instance)
    }
    pub async fn EmbedMemoryTexts(
        &self,
        Binding: &ResolvedCapability,
        Spec: &EmbeddingSpec,
        WorkId: &str,
        Texts: &[String],
        Cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                Kind: "Host".into(),
                OperationId: ArmillaryCore::Digest(WorkId.as_bytes()),
            }),
            Fence: None,
        };
        self.EmbedMemoryOwned(
            Binding,
            Spec,
            CapabilityInvocation {
                Context: None,
                Authority: &Authority,
                Consumer: "Host.Embedding",
                Operation: WorkId,
                Fingerprint: Some(&Spec.Fingerprint),
            },
            Texts,
            Cancel,
        )
        .await
    }
    pub(crate) async fn EmbedMemoryOwned(
        &self,
        Binding: &ResolvedCapability,
        Spec: &EmbeddingSpec,
        Call: CapabilityInvocation<'_>,
        Texts: &[String],
        Cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        Spec.ValidateResolved(Binding)?;
        if Texts.is_empty()
            || Texts.len() > TextCount
            || Texts.iter().map(String::len).sum::<usize>() > ByteCount
        {
            return Err(Invalid("Embedding batch exceeds supported input bounds"));
        }
        let Output = self
            .Capabilities
            .CallGoverned(Call, Binding, &json!({"Texts":Texts}), Cancel)
            .await?;
        Spec.Vectors(&Output.Data, Texts.len())
    }
}
