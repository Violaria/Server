//! OpenAI-compatible `/v1/embeddings`.
use super::*;

pub struct OpenAiEmbeddings {
    pub Transport: Arc<HttpTransport>,
}
impl Provider for OpenAiEmbeddings {
    const Id: &'static str = "OpenAI-Embeddings";
    const Capability: &'static str = "Text.Embedding";
    const Refusals: &'static [u16] = crate::Transport::OpenaiRefusals;
    const BindingParameters: &'static [&'static str] = &["Dimensions"];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Request(
        &self,
        Resolved: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        let mut Body =
            json!({"model":Model,"input":EmbeddingTexts(Input)?,"encoding_format":"float"});
        if let Some(Dimensions) = Resolved.Binding.Parameters.get("Dimensions") {
            Body["dimensions"] = Dimensions.clone();
        }
        Ok((
            crate::ApiUrl(&Resolved.Instance.Endpoint, "embeddings"),
            Body,
        ))
    }
    fn Usage(&self, Body: &Value) -> Value {
        // A response without a usage object reports no counters.
        Body.get("usage").map_or_else(|| json!({}), Clone::clone)
    }
    /// Rows carry their own input index and may arrive in any order.
    fn Output(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let Count = EmbeddingTexts(Input)?.len();
        let Rows = Body["data"]
            .as_array()
            .filter(|Items| Items.len() == Count)
            .ok_or_else(|| InvalidOutput("Embedding count differs from input"))?;
        let mut Vectors = vec![Value::Null; Count];
        for Row in Rows {
            let Index = Row["index"]
                .as_u64()
                .filter(|Index| *Index < Count as u64)
                .ok_or_else(|| InvalidOutput("Embedding index is out of bounds"))?
                as usize;
            if !Vectors[Index].is_null() {
                return Err(InvalidOutput("Duplicate embedding index"));
            }
            Vectors[Index] = Row["embedding"].clone();
        }
        EmbeddingOutput(Resolved, Vectors)
    }
}
ImplementCapabilityDriver!(
    OpenAiEmbeddings,
    SpecializedInference,
    crate::Usage::Embedding
);
