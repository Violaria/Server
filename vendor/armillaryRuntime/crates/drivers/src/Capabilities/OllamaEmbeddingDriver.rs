//! Ollama `/api/embed`.
use super::*;

/// Seconds Ollama keeps the model loaded after a call when the instance
/// states no keep-alive: none, the model unloads at once.
const DEFAULT_KEEP_ALIVE_SECONDS: u64 = 0;
pub struct OllamaEmbed {
    pub transport: Arc<HttpTransport>,
}
impl Provider for OllamaEmbed {
    const ID: &'static str = "Ollama-Embeddings";
    const FAMILY: &'static str = "ollama";
    const CAPABILITY: &'static str = "text.embedding";
    /// Ollama API "Errors" page: 404 reports a model that does not exist.
    const REFUSALS: &'static [u16] = &[404];
    const INSTANCE_PARAMETERS: &'static [&'static str] = &["keepAliveSeconds", "numGpu"];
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
        let parameters = &resolved.instance.parameters;
        let keepAlive = crate::Configuration::integerParameter(parameters, "keepAliveSeconds")?
            .unwrap_or(DEFAULT_KEEP_ALIVE_SECONDS);
        let mut body = json!({"model":model,"input":embeddingTexts(input)?,"truncate":false,"keep_alive":format!("{keepAlive}s")});
        if let Some(dimensions) = resolved.binding.parameters.get("dimensions") {
            body["dimensions"] = dimensions.clone();
        }
        if let Some(gpuCount) = parameters.get("numGpu") {
            body["options"] = json!({"num_gpu":gpuCount});
        }
        let base = resolved.instance.endpoint.trim_end_matches('/');
        Ok((
            // An endpoint may be configured with or without the `/api` suffix.
            format!("{}/api/embed", base.strip_suffix("/api").unwrap_or(base)),
            body,
        ))
    }
    /// Ollama reports counters beside the result, not in a usage object.
    fn usage(&self, body: &Value) -> Value {
        json!({"inputTokens":body.get("prompt_eval_count"),"totalDurationNs":body.get("total_duration"),
            "prompt_eval_count":body.get("prompt_eval_count"),"total_duration":body.get("total_duration"),"load_duration":body.get("load_duration")})
    }
    /// Vectors arrive as one array in input order.
    fn output(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let count = embeddingTexts(input)?.len();
        let rows = body["embeddings"]
            .as_array()
            .filter(|items| items.len() == count)
            .ok_or_else(|| invalidOutput("Embedding count differs from input"))?;
        embeddingOutput(resolved, rows.clone())
    }
}
capabilityDriver!(OllamaEmbed, crate::Usage::ollamaEmbed);
