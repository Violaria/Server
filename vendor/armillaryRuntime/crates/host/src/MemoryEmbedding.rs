use crate::CapabilityRouting::CapabilityInvocation;
use crate::*;
use ArmillaryCore::Gateway::Ledger::DispatchAuthority;
use ArmillaryCore::MemoryIndexContracts::{EmbeddingSpec, invalid};

/// Texts and bytes of one embedding request.
const TEXTS: usize = 64;
const BYTES: usize = 120_000;
/// The most bytes one number of a vector takes in an answer.
const NUMBER_BYTES: usize = 26;

/// How many of the texts, from the first, one embedding request takes: no more
/// than its answer, as long as the binding lets it be, holds the vectors of.
pub(crate) fn embeddingBatch<'a>(
    binding: &ResolvedCapability,
    spec: &EmbeddingSpec,
    texts: impl IntoIterator<Item = &'a String>,
) -> usize {
    let answer = binding.binding.maxOutputBytes as usize / (spec.dimensions * NUMBER_BYTES).max(1);
    let mut bytes = 0;
    texts
        .into_iter()
        .take(answer.clamp(1, TEXTS))
        .take_while(|text| {
            bytes += text.len();
            bytes <= BYTES
        })
        .count()
        .max(1)
}

impl Host {
    /// Resolve space-owned work without creating a Session. Secrets stay indirect.
    pub async fn memoryEmbeddingBinding(
        &self,
        reference: &VersionRef,
        dimensions: usize,
    ) -> Result<(ResolvedCapability, EmbeddingSpec)> {
        let resolved = self.memoryCapabilityBinding(reference).await?;
        let spec = EmbeddingSpec::fromResolved(&resolved, dimensions)?;
        Ok((resolved, spec))
    }
    pub(crate) async fn memoryCapabilityBinding(
        &self,
        reference: &VersionRef,
    ) -> Result<ResolvedCapability> {
        let binding: CapabilityBinding = serde_json::from_value(
            self.config("capabilityBindings", &reference.id, reference.revision)
                .await?,
        )
        .map_err(invalid)?;
        let capability: CapabilityDefinition = serde_json::from_value(
            self.config(
                "capabilities",
                &binding.capability.id,
                binding.capability.revision,
            )
            .await?,
        )
        .map_err(invalid)?;
        let instance: BackendInstance = serde_json::from_value(
            self.config("instances", &binding.instance.id, binding.instance.revision)
                .await?,
        )
        .map_err(invalid)?;
        let instance =
            ArmillaryCore::Configuration::bindingInstance(instance, binding.driver.as_ref());
        self.capabilities.pinService(binding, capability, instance)
    }
    pub async fn embedMemoryTexts(
        &self,
        binding: &ResolvedCapability,
        spec: &EmbeddingSpec,
        workId: &str,
        texts: &[String],
        cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        let authority = DispatchAuthority {
            owner: GatewayCallOwner::Host(GatewayHostOwner {
                kind: "host".into(),
                operationId: ArmillaryCore::digest(workId.as_bytes()),
            }),
            fence: None,
        };
        self.embedMemoryOwned(
            binding,
            spec,
            CapabilityInvocation {
                context: None,
                authority: &authority,
                consumer: "host.embedding",
                operation: workId,
                fingerprint: Some(&spec.fingerprint),
            },
            texts,
            cancel,
        )
        .await
    }
    pub(crate) async fn embedMemoryOwned(
        &self,
        binding: &ResolvedCapability,
        spec: &EmbeddingSpec,
        call: CapabilityInvocation<'_>,
        texts: &[String],
        cancel: &CancellationToken,
    ) -> Result<Vec<Vec<f32>>> {
        spec.validateResolved(binding)?;
        if texts.is_empty()
            || texts.len() > TEXTS
            || texts.iter().map(String::len).sum::<usize>() > BYTES
        {
            return Err(invalid("Embedding batch exceeds supported input bounds"));
        }
        let output = self
            .capabilities
            .callGoverned(call, binding, &json!({"texts":texts}), cancel)
            .await?;
        spec.vectors(&output.data, texts.len())
    }
}
