//! Ollama `/api/embed`.
use super::*;

/// Seconds Ollama keeps the model loaded after a call when the instance
/// states no keep-alive: none, the model unloads at once.
const DefaultKeepAliveSeconds: u64 = 0;
pub struct OllamaEmbed {
    pub Transport: Arc<HttpTransport>,
}
impl Provider for OllamaEmbed {
    const Id: &'static str = "Ollama-Embeddings";
    const Family: &'static str = "Ollama";
    const Capability: &'static str = "Text.Embedding";
    /// Ollama API "Errors" page: 404 reports a model that does not exist.
    const Refusals: &'static [u16] = &[404];
    const InstanceParameters: &'static [&'static str] = &["KeepAliveSeconds", "NumGpu"];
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
        let Parameters = &Resolved.Instance.Parameters;
        let KeepAlive =
            match crate::Configuration::IntegerParameter(Parameters, "KeepAliveSeconds")? {
                Some(Explicit) => Explicit,
                // An explicit driver setting overrides the provider preset.
                None => DefaultKeepAliveSeconds,
            };
        let mut Body = json!({"model":Model,"input":EmbeddingTexts(Input)?,"truncate":false,"keep_alive":format!("{KeepAlive}s")});
        if let Some(Dimensions) = Resolved.Binding.Parameters.get("Dimensions") {
            Body["dimensions"] = Dimensions.clone();
        }
        if let Some(GpuCount) = Parameters.get("NumGpu") {
            Body["options"] = json!({"num_gpu":GpuCount});
        }
        let Base = Resolved.Instance.Endpoint.trim_end_matches('/');
        Ok((
            // An endpoint may be configured with or without the `/api` suffix.
            format!("{}/api/embed", Base.strip_suffix("/api").unwrap_or(Base)),
            Body,
        ))
    }
    /// Ollama reports counters beside the result, not in a usage object.
    fn Usage(&self, Body: &Value) -> Value {
        json!({"InputTokens":Body.get("prompt_eval_count"),"TotalDurationNs":Body.get("total_duration"),
            "prompt_eval_count":Body.get("prompt_eval_count"),"total_duration":Body.get("total_duration"),"load_duration":Body.get("load_duration")})
    }
    /// Vectors arrive as one array in input order.
    fn Output(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let Count = EmbeddingTexts(Input)?.len();
        let Rows = Body["embeddings"]
            .as_array()
            .filter(|Items| Items.len() == Count)
            .ok_or_else(|| InvalidOutput("Embedding count differs from input"))?;
        EmbeddingOutput(Resolved, Rows.clone())
    }
}
ImplementCapabilityDriver!(OllamaEmbed, SpecializedInference, crate::Usage::OllamaEmbed);
