use super::*;
use crate::CapabilityRouting::CapabilityInvocation;
use ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority;
use ArmillaryServerPorts::MemoryIndexContracts::{EmbeddingSpec, Invalid};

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

impl MemoryService {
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
                SessionId: None,
                Kind: "Host".into(),
                OperationId: ArmillaryServerPorts::Digest(WorkId.as_bytes()),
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
