//! One capability provider is one `CapabilityDriver`. Each owns its endpoint,
//! request body, response shape, usage fields and refusals; the HTTP exchange
//! and the binding checks they share are written once here.
use crate::{HttpTransport, boundedBody};
use ArmillaryCore::{CapabilityDriver, CapabilityOutput, Fault, Result, digest};
use ArmillaryProtocol::{BackendInstance, DriverManifest, ResolvedCapability, SideEffect};
use serde_json::{Value, json};
use std::sync::Arc;

mod CohereRerankDriver;
mod ComfyVideo;
mod ConfluenceSource;
mod ElasticsearchSearch;
mod GeminiMedia;
mod Images;
mod MarkdownSources;
mod MediaChat;
mod MediaWikiSource;
mod MiniCPMOcrDriver;
mod NotionPages;
mod OllamaEmbeddingDriver;
mod OpenAIEmbeddingDriver;
mod OpenAIRealtimeSpeech;
mod RAGFlowSearch;
mod SeedImageGeneration;
mod SeedVideoGeneration;
mod VoiceSynthesis;
mod Transcribe;
mod WikiText;
pub use CohereRerankDriver::CohereRerank;
pub use ComfyVideo::ComfyUiVideo;
pub use ConfluenceSource::Confluence;
pub use ElasticsearchSearch::Elasticsearch;
pub use GeminiMedia::{
    GeminiSpeech, GeminiVideo, Speech, Video, geminiAudio, interactionVideo, speech, video,
    videoTokensPerSecond,
};
pub use Images::{
    GEMINI_IMAGE_TOKENS, GeminiImages, Generation, OpenAiImages, geminiImage, geminiImageConfig,
    generation, openAiImageTokens,
};
pub use MarkdownSources::{
    Markdown, NoteDriver, NoteFolders, NotePassage, NoteSelection, NoteSource, noteRoot,
};
pub use MediaChat::{QwenAsr, VllmVision};
pub use MediaWikiSource::MediaWiki;
pub use MiniCPMOcrDriver::MiniCpmOcr;
pub use NotionPages::{Notion, NotionEntry, NotionParent};
pub use OllamaEmbeddingDriver::OllamaEmbed;
pub use OpenAIEmbeddingDriver::OpenAiEmbeddings;
pub use OpenAIRealtimeSpeech::{OpenAiSpeech, realtimeUrl};
pub use RAGFlowSearch::RagFlow;
pub use SeedImageGeneration::SeedImages;
pub use SeedVideoGeneration::SeedVideo;
pub use VoiceSynthesis::{GptSoVits, RvcVoice};
pub use Transcribe::{GeminiTranscribe, OpenAiTranscribe, waveSeconds};

/// Every capability driver built into this crate, for one transport.
pub fn builtIn(transport: &Arc<HttpTransport>) -> Vec<Arc<dyn CapabilityDriver>> {
    vec![
        Arc::new(OpenAiEmbeddings {
            transport: transport.clone(),
        }),
        Arc::new(CohereRerank {
            transport: transport.clone(),
        }),
        Arc::new(OllamaEmbed {
            transport: transport.clone(),
        }),
        Arc::new(RagFlow {
            transport: transport.clone(),
        }),
        Arc::new(Elasticsearch {
            transport: transport.clone(),
        }),
        Arc::new(MediaWiki {
            transport: transport.clone(),
        }),
        Arc::new(Confluence {
            transport: transport.clone(),
        }),
    ]
}

/// What one provider decides about its HTTP capability.
trait Provider: Send + Sync {
    const ID: &'static str;
    const CAPABILITY: &'static str;
    /// Server family: drivers of one family share the instance's endpoint and credential.
    const FAMILY: &'static str = "openaiCompatible";
    /// Statuses with which this provider documents that it did not run the request.
    const REFUSALS: &'static [u16];
    /// Instance parameters this provider reads.
    const INSTANCE_PARAMETERS: &'static [&'static str] = &[];
    /// Binding parameters this provider reads.
    const BINDING_PARAMETERS: &'static [&'static str] = &[];
    /// Whether its requests are reads of an address, without a body.
    const READS: bool = false;
    /// Whether a binding names the model that serves it.
    const MODEL: bool = true;
    fn transport(&self) -> &HttpTransport;
    /// Checks the parameters of a binding.
    fn parameters(&self, parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (key, value) in parameters {
            if !Self::BINDING_PARAMETERS.contains(&key.as_str())
                || !value
                    .as_u64()
                    .is_some_and(|number| (1..=16384).contains(&number))
            {
                return Err(unsupportedParameter(key));
            }
        }
        Ok(())
    }
    /// Adds the instance's credential to a request.
    fn authorize(
        &self,
        request: reqwest::RequestBuilder,
        secret: String,
    ) -> reqwest::RequestBuilder {
        request.bearer_auth(secret)
    }
    /// A read by which a service that lists no models answers that it is up.
    fn probeEndpoint(&self, _instance: &BackendInstance) -> Option<String> {
        None
    }
    /// The collections of documents a service has, as its probe lists them.
    fn collections(&self, _body: &Value) -> Vec<Value> {
        vec![]
    }
    /// Endpoint and body of the native request for a validated binding.
    fn request(
        &self,
        resolved: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)>;
    /// The request after those already answered, for a provider whose result
    /// takes more than one; all their answers then make its output.
    fn next(
        &self,
        _resolved: &ResolvedCapability,
        _input: &Value,
        _answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        Ok(None)
    }
    /// Refuses an answer that reports a failure under a successful status.
    fn accepted(&self, _body: &Value) -> Result<()> {
        Ok(())
    }
    /// The provider's usage fields as they appear in its response.
    fn usage(&self, body: &Value) -> Value;
    /// Normalized data and summary of an accepted response.
    fn output(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)>;
}

fn invalidInput(message: &str) -> Fault {
    Fault::new("capability.input", message)
}
fn invalidOutput(message: &str) -> Fault {
    Fault::new("capability.output", message)
}
fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|text| {
            !text.is_empty() && text.chars().count() <= crate::Limits::CAPABILITY_TEXT_CHARACTERS
        })
        .ok_or_else(|| {
            invalidInput(&format!(
                "Expected nonempty text within {} characters",
                crate::Limits::CAPABILITY_TEXT_CHARACTERS
            ))
        })
}
fn textArray(value: &Value) -> Result<Vec<&str>> {
    value
        .as_array()
        .filter(|items| !items.is_empty() && items.len() <= crate::Limits::CAPABILITY_TEXTS)
        .ok_or_else(|| {
            invalidInput(&format!(
                "Expected 1..{} texts",
                crate::Limits::CAPABILITY_TEXTS
            ))
        })?
        .iter()
        .map(text)
        .collect()
}

fn manifest<P: Provider>() -> DriverManifest {
    DriverManifest {
        promptCacheSeconds: None,
        nativeTools: None,
        modelRecipes: None,
        id: P::ID.into(),
        family: Some(P::FAMILY.into()),
        version: "1.0.0".into(),
        protocol: P::ID.into(),
        capabilities: vec![P::CAPABILITY.into()],
        remoteCancellation: false,
        instanceParametersSchema: Some(crate::Configuration::instanceParameters(
            P::INSTANCE_PARAMETERS,
        )),
        modelParametersSchema: None,
    }
}
fn implementationDigest<P: Provider>() -> String {
    digest(format!("{}:armillaryCapabilities", P::ID).as_bytes())
}
fn validateInstance<P: Provider>(provider: &P, instance: &BackendInstance) -> Result<()> {
    if instance.driver != P::ID {
        return Err(Fault::new(
            "driver.missing",
            "Instance selects a different driver",
        ));
    }
    provider
        .transport()
        .validateInstance(instance, P::INSTANCE_PARAMETERS)
}
fn validate<P: Provider>(provider: &P, resolved: &ResolvedCapability) -> Result<()> {
    validateInstance(provider, &resolved.instance)?;
    if resolved.capability.id != P::CAPABILITY
        || resolved.capability.version != "1.0.0"
        || resolved.capability.streaming
        || resolved.capability.sideEffect != SideEffect::None
    {
        return Err(Fault::new(
            "capability.unsupported",
            "Driver does not implement this capability version or effect",
        ));
    }
    if P::MODEL && resolved.binding.model.as_deref().is_none_or(str::is_empty) {
        return Err(Fault::new("binding.model", "This driver requires a model"));
    }
    let parameters = resolved
        .binding
        .parameters
        .as_object()
        .ok_or_else(|| Fault::new("binding.parameters", "Parameters must be an object"))?;
    provider.parameters(parameters)
}
fn unsupportedParameter(key: &str) -> Fault {
    Fault::new("binding.parameters", "Unsupported capability parameter").param("parameter", key)
}
fn request<P: Provider>(
    provider: &P,
    resolved: &ResolvedCapability,
    input: &Value,
) -> Result<(String, Value)> {
    validate(provider, resolved)?;
    let model = resolved.binding.model.as_deref().unwrap_or_default();
    provider.request(resolved, model, input)
}
fn preflight<P: Provider>(
    provider: &P,
    resolved: &ResolvedCapability,
    input: &Value,
) -> Result<String> {
    let (endpoint, body) = request(provider, resolved, input)?;
    Ok(ArmillaryCore::StableJson::digest(
        &json!({"endpoint":endpoint,"body":body}),
    ))
}
/// One call. The Host owns the resource permit and the whole call deadline.
async fn invoke<P: Provider>(
    provider: &P,
    cancel: &tokio_util::sync::CancellationToken,
    resolved: &ResolvedCapability,
    input: &Value,
) -> Result<CapabilityOutput> {
    if cancel.is_cancelled() {
        return Err(Fault::cancelled());
    }
    let (endpoint, body) = request(provider, resolved, input)?;
    let mut answers = vec![answer(provider, resolved, endpoint, body).await?];
    while let Some((endpoint, body)) = provider.next(resolved, input, &answers)? {
        if cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        answers.push(answer(provider, resolved, endpoint, body).await?);
    }
    let body = match answers.len() {
        1 => answers.remove(0),
        _ => Value::Array(answers),
    };
    conclude(provider, resolved, input, &body)
}

/// One request whose answer is the whole call.
async fn exchange<P: Provider>(
    provider: &P,
    resolved: &ResolvedCapability,
    endpoint: String,
    body: Value,
    input: &Value,
) -> Result<CapabilityOutput> {
    let body = answer(provider, resolved, endpoint, body).await?;
    conclude(provider, resolved, input, &body)
}

fn conclude<P: Provider>(
    provider: &P,
    resolved: &ResolvedCapability,
    input: &Value,
    body: &Value,
) -> Result<CapabilityOutput> {
    let usage = provider.usage(body);
    if ArmillaryCore::StableJson::toVec(&usage)
        .map_err(|_| invalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(invalidOutput("Usage exceeds its byte limit"));
    }
    let (data, summary) = provider.output(resolved, input, body)?;
    Ok(CapabilityOutput {
        data,
        summary,
        usage,
        artifacts: vec![],
    })
}

/// One request and its accepted answer.
async fn answer<P: Provider>(
    provider: &P,
    resolved: &ResolvedCapability,
    endpoint: String,
    body: Value,
) -> Result<Value> {
    let transport = provider.transport();
    let client = transport.clientFor(&endpoint);
    let mut request = if P::READS {
        client.get(endpoint)
    } else {
        client.post(endpoint).json(&body)
    };
    if let Some(secret) = transport.secret(&resolved.instance).await? {
        request = provider.authorize(request, secret);
    }
    let response = request.send().await.map_err(|error| {
        crate::Transport::requestFailure(
            error,
            "capability.unavailable",
            "Capability endpoint could not be reached",
        )
    })?;
    if !response.status().is_success() {
        return Err(crate::Transport::responseFailure(
            &response,
            P::REFUSALS,
            "capability.http",
            "Capability endpoint rejected the request",
        ));
    }
    let bytes = boundedBody(response, resolved.binding.maxOutputBytes as usize).await?;
    let body: Value = serde_json::from_slice(&bytes)
        .map_err(|_| invalidOutput("Backend returned invalid JSON"))?;
    if let Some(model) = body.get("model")
        && model.as_str() != resolved.binding.model.as_deref()
    {
        return Err(invalidOutput("Backend returned a different model identity"));
    }
    provider.accepted(&body)?;
    Ok(body)
}

/// Asks the service whether it is up.
async fn probe<P: Provider>(provider: &P, instance: &BackendInstance) -> Result<Value> {
    validateInstance(provider, instance)?;
    let transport = provider.transport();
    let Some(endpoint) = provider.probeEndpoint(instance) else {
        return transport.probe(instance).await;
    };
    let mut request = transport
        .clientFor(&endpoint)
        .get(&endpoint)
        .timeout(crate::Transport::PROBE_LIMIT);
    if let Some(secret) = transport.secret(instance).await? {
        request = provider.authorize(request, secret);
    }
    let response = request.send().await.map_err(|_| {
        Fault::new(
            "capability.unavailable",
            "Capability endpoint is unavailable",
        )
    })?;
    if !response.status().is_success() {
        return Err(
            Fault::new("capability.http", "Capability endpoint rejected the probe")
                .param("status", response.status().as_u16() as u64),
        );
    }
    let bytes = boundedBody(response, crate::Limits::PROBE_BYTES).await?;
    let body: Value =
        serde_json::from_slice(&bytes).map_err(|_| invalidOutput("Probe returned invalid JSON"))?;
    provider.accepted(&body)?;
    let mut observation =
        json!({"reachable":true,"models":[],"capabilitiesVerified":false,"driver":instance.driver});
    let collections = provider.collections(&body);
    if !collections.is_empty() {
        observation["collections"] = json!(collections);
    }
    Ok(observation)
}

/// The query of a retrieval and how many passages it returns.
fn retrieval<'a>(input: &'a Value, parameters: &Value) -> Result<(&'a str, u64)> {
    if input.as_object().is_none_or(|object| {
        object
            .keys()
            .any(|key| !["query", "limit"].contains(&key.as_str()))
    }) {
        return Err(invalidInput("Retrieval accepts a query and a limit"));
    }
    let query = text(&input["query"])?;
    let limit = input
        .get("limit")
        .or_else(|| parameters.get("limit"))
        .map_or(Some(DEFAULT_PASSAGES), Value::as_u64)
        .filter(|limit| (1..=crate::Limits::PASSAGES).contains(limit))
        .ok_or_else(|| invalidInput(&format!("limit must be 1..{}", crate::Limits::PASSAGES)))?;
    Ok((query, limit))
}
/// Passages a retrieval returns when neither its call nor its binding states a count.
const DEFAULT_PASSAGES: u64 = 5;
/// Binding parameters of every knowledge base: what it holds and how many
/// passages it returns.
fn knowledgeParameter(key: &str, value: &Value) -> bool {
    match key {
        "description" => value
            .as_str()
            .is_some_and(|text| !text.trim().is_empty() && text.chars().count() <= 1024),
        "limit" => value
            .as_u64()
            .is_some_and(|limit| (1..=crate::Limits::PASSAGES).contains(&limit)),
        _ => false,
    }
}
fn boundedText(value: &Value, characters: usize) -> bool {
    value
        .as_str()
        .is_some_and(|text| !text.is_empty() && text.chars().count() <= characters)
}
/// One passage of a retrieval: its text is bounded, and what its source does
/// not state is left out.
fn passage(
    content: &str,
    title: Option<&str>,
    location: Option<&str>,
    url: Option<&str>,
    score: Option<f64>,
) -> Option<Value> {
    let content = content.trim();
    if content.is_empty() {
        return None;
    }
    let characters = crate::Limits::PASSAGE_CHARACTERS;
    let mut value = json!({"text":content.chars().take(characters).collect::<String>()});
    if content.chars().nth(characters).is_some() {
        value["truncated"] = json!(true);
    }
    for (key, text) in [("title", title), ("location", location), ("url", url)] {
        if let Some(text) = text.filter(|text| !text.trim().is_empty()) {
            value[key] = json!(text.chars().take(1024).collect::<String>());
        }
    }
    if let Some(score) = score.filter(|score| score.is_finite()) {
        value["score"] = json!(score);
    }
    Some(value)
}

/// The single text input of an embedding request.
fn embeddingTexts(input: &Value) -> Result<Vec<&str>> {
    let texts = textArray(&input["texts"])?;
    if input.as_object().is_none_or(|object| object.len() != 1) {
        return Err(invalidInput("Embedding accepts only texts"));
    }
    Ok(texts)
}
/// Vectors in input order become the normalized embedding result.
fn embeddingOutput(resolved: &ResolvedCapability, vectors: Vec<Value>) -> Result<(Value, Value)> {
    let mut dimensions = None;
    for vector in &vectors {
        let values = vector
            .as_array()
            .filter(|vector| !vector.is_empty() && vector.len() <= 16384)
            .ok_or_else(|| invalidOutput("Invalid vector dimensions"))?;
        if dimensions.is_some_and(|expected| expected != values.len())
            || values.iter().any(|value| {
                value
                    .as_f64()
                    .is_none_or(|component| !component.is_finite())
            })
        {
            return Err(invalidOutput(
                "Embedding dimensions or values are inconsistent",
            ));
        }
        dimensions = Some(values.len());
    }
    if resolved.binding.parameters["dimensions"]
        .as_u64()
        .is_some_and(|count| Some(count as usize) != dimensions)
    {
        return Err(invalidOutput("Backend did not honor requested dimensions"));
    }
    let count = vectors.len();
    Ok((
        json!({"vectors":vectors,"dimensions":dimensions}),
        json!({"count":count,"dimensions":dimensions}),
    ))
}

/// `CapabilityDriver` for one provider. The trait belongs to the core crate,
/// so every provider states its own implementation; each method is the shared
/// function applied to that provider.
macro_rules! capabilityDriver {
    ($provider:ty, $usage:path) => {
        #[async_trait::async_trait]
        impl ArmillaryCore::CapabilityDriver for $provider {
            fn manifest(&self) -> ArmillaryProtocol::DriverManifest {
                super::manifest::<Self>()
            }
            fn implementationDigest(&self) -> String {
                super::implementationDigest::<Self>()
            }
            fn validateInstance(
                &self,
                instance: &ArmillaryProtocol::BackendInstance,
            ) -> ArmillaryCore::Result<()> {
                super::validateInstance(self, instance)
            }
            async fn probe(
                &self,
                instance: &ArmillaryProtocol::BackendInstance,
            ) -> ArmillaryCore::Result<serde_json::Value> {
                super::probe(self, instance).await
            }
            fn validate(
                &self,
                resolved: &ArmillaryProtocol::ResolvedCapability,
            ) -> ArmillaryCore::Result<()> {
                super::validate(self, resolved)
            }
            fn preflight(
                &self,
                resolved: &ArmillaryProtocol::ResolvedCapability,
                input: &serde_json::Value,
            ) -> ArmillaryCore::Result<String> {
                super::preflight(self, resolved, input)
            }
            fn nativeUsage(&self, usage: &serde_json::Value) -> ArmillaryProtocol::GatewayUsage {
                $usage(usage)
            }
            fn supportsService(&self) -> bool {
                true
            }
            async fn invoke(
                &self,
                context: &ArmillaryCore::SessionContext,
                resolved: &ArmillaryProtocol::ResolvedCapability,
                _callId: &str,
                input: &serde_json::Value,
            ) -> ArmillaryCore::Result<ArmillaryCore::CapabilityOutput> {
                super::invoke(self, &context.control.cancel, resolved, input).await
            }
            async fn invokeService(
                &self,
                cancel: &tokio_util::sync::CancellationToken,
                resolved: &ArmillaryProtocol::ResolvedCapability,
                _workId: &str,
                input: &serde_json::Value,
            ) -> ArmillaryCore::Result<ArmillaryCore::CapabilityOutput> {
                super::invoke(self, cancel, resolved, input).await
            }
        }
    };
}
use capabilityDriver;
