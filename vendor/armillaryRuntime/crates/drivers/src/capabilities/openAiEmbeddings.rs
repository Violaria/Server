//! OpenAI-compatible `/v1/embeddings`.
use super::*;

pub struct OpenAiEmbeddings {
    pub transport: Arc<HttpTransport>,
}
impl Provider for OpenAiEmbeddings {
    const ID: &'static str = "OpenAI-Embeddings";
    const CAPABILITY: &'static str = "text.embedding";
    const REFUSALS: &'static [u16] = crate::transport::OPENAI_REFUSALS;
    const BINDING_PARAMETERS: &'static [&'static str] = &["dimensions"];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn request(
        &self,
        resolved: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        let mut body =
            json!({"model":model,"input":embeddingTexts(input)?,"encoding_format":"float"});
        if let Some(dimensions) = resolved.binding.parameters.get("dimensions") {
            body["dimensions"] = dimensions.clone();
        }
        Ok((
            crate::apiUrl(&resolved.instance.endpoint, "embeddings"),
            body,
        ))
    }
    fn usage(&self, body: &Value) -> Value {
        // A response without a usage object reports no counters.
        body.get("usage").cloned().unwrap_or_else(|| json!({}))
    }
    /// Rows carry their own input index and may arrive in any order.
    fn output(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let count = embeddingTexts(input)?.len();
        let rows = body["data"]
            .as_array()
            .filter(|items| items.len() == count)
            .ok_or_else(|| invalidOutput("Embedding count differs from input"))?;
        let mut vectors = vec![Value::Null; count];
        for row in rows {
            let index = row["index"]
                .as_u64()
                .filter(|index| *index < count as u64)
                .ok_or_else(|| invalidOutput("Embedding index is out of bounds"))?
                as usize;
            if !vectors[index].is_null() {
                return Err(invalidOutput("Duplicate embedding index"));
            }
            vectors[index] = row["embedding"].clone();
        }
        embeddingOutput(resolved, vectors)
    }
}
capabilityDriver!(OpenAiEmbeddings, crate::usage::embedding);
