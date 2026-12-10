//! Native adapters share bounded transport and artifact ownership, not API semantics.
mod api;
mod chatApi;
mod deepseek;
mod gemini;
mod geminiStream;
mod history;
mod hostedTools;
mod media;
mod ollama;
mod providerTools;
mod responses;
mod responsesCreate;
#[cfg(test)]
mod responsesCreateTests;
mod responsesOperations;
mod responsesResume;
mod responsesStream;
mod responsesTools;
pub(crate) mod seed;
mod stream;
mod tensorrt;
mod vllm;
mod vllmCandidates;
pub use deepseek::DeepSeekDriver;
pub use gemini::GeminiDriver;
pub use ollama::OllamaDriver;
pub use responses::ResponsesDriver;
pub use seed::SeedDriver;
pub use tensorrt::TensorRtDriver;
pub use vllm::VllmDriver;

use api::{Frames, NativeApi, Wire, output, schemaConstraints};

/// Every provider API built into this crate, for one transport and one
/// native-response store.
pub fn builtIn(
    transport: &std::sync::Arc<HttpTransport>,
    responses: &std::sync::Arc<armillaryCore::native::NativeResponses>,
) -> Vec<std::sync::Arc<dyn crate::ModelDriver>> {
    macro_rules! drivers {
        ($($driver:ident),*) => {
            vec![$(std::sync::Arc::new($driver {
                transport: transport.clone(),
                responses: responses.clone(),
            })),*]
        };
    }
    drivers![
        VllmDriver,
        OllamaDriver,
        DeepSeekDriver,
        TensorRtDriver,
        GeminiDriver,
        ResponsesDriver,
        SeedDriver
    ]
}
use crate::{HttpTransport, recipes::EffectiveRequest};
use armillaryCore::{EventSink, Fault, InferenceContext, Result};
use armillaryProtocol::{BackendInstance, DriverManifest};
use serde_json::{Value, json};
use std::time::Duration;

const MAX_BYTES: usize = armillaryCore::limits::NATIVE_STREAM_BYTES;
const MAX_FRAME: usize = 1024 * 1024;

fn error(message: &str) -> Fault {
    Fault::new("model.nativeResponse", message)
}

fn manifest(
    id: &str,
    family: &str,
    protocol: &str,
    version: &str,
    meters: &[&str],
    profiles: &[&str],
    media: &[&str],
) -> DriverManifest {
    let mut schema =
        crate::configuration::instanceParameters(&["idleTimeoutSeconds", "contextMeter"]);
    schema["properties"]["contextMeter"]["enum"] = json!(meters);
    schema["required"] = json!(["contextMeter"]);
    let profiles: Vec<_> = ["agent"].iter().chain(profiles).collect();
    let capabilities: Vec<_> = ["chat", "tools", "reasoning"].iter().chain(media).collect();
    let catalog = crate::parameters::catalog()["apis"].get(id).map(|api| {
        json!({
        "id":id,"revision":"tabulariumBf1caa2@1","parameters":api["parameters"]})
    });
    let mut manifest: DriverManifest = serde_json::from_value(json!({"id":id,"family":family,"version":version,"protocol":protocol,
        "capabilities":capabilities,"remoteCancellation":false,
        "instanceParametersSchema":schema,"modelParametersSchema":{"type":"object","additionalProperties":true},
        "modelRecipes":{"version":"1","profiles":profiles,"catalog":catalog}})).expect("native manifest");
    let tools = providerTools::offered(id);
    manifest.nativeTools = (!tools.is_empty()).then_some(tools);
    manifest
}

fn validateInstance(
    transport: &HttpTransport,
    instance: &BackendInstance,
    id: &str,
    meters: &[&str],
) -> Result<()> {
    if instance.driver.as_str() != id
        || !instance.parameters["contextMeter"]
            .as_str()
            .is_some_and(|meter| meters.contains(&meter))
    {
        return Err(Fault::new(
            "model.contextMeter",
            "Native driver requires an explicit supported context meter",
        ));
    }
    // The meter vocabulary belongs to the driver; the transport validates the rest.
    let mut transportInstance = instance.clone();
    transportInstance
        .parameters
        .as_object_mut()
        .ok_or_else(|| error("Invalid instance parameters"))?
        .remove("contextMeter");
    transport.validateInstance(&transportInstance, &["idleTimeoutSeconds"])
}

pub(crate) fn secretHeader(value: &str) -> Result<reqwest::header::HeaderValue> {
    let mut header = reqwest::header::HeaderValue::from_str(value).map_err(|_| {
        Fault::new(
            "secret.invalid",
            "Credential cannot be encoded as an HTTP header",
        )
    })?;
    header.set_sensitive(true);
    Ok(header)
}

/// What a request waits for before its response headers arrive.
#[derive(Clone, Copy)]
pub(super) enum HeaderWait {
    /// Headers precede the output: streams, renderers and operation lookups.
    Idle,
    /// Headers follow the complete generation of at most this many output tokens.
    Generation(u64),
}
/// Fixed share of a complete generation: queueing, model load and prompt
/// evaluation. It equals the largest configurable idle limit, so a complete
/// generation is never allowed less time than one silent stretch of a stream.
const GENERATION_BASE: Duration = Duration::from_secs(300);
/// Slowest sustained decoding rate a generation is still allowed to take.
const GENERATION_PER_TOKEN: Duration = Duration::from_millis(200);

/// The single definition of the total generation limit. Non-streaming inference
/// and background creation wait for headers under it; the idle limit applies
/// only between pieces of a response that has started to arrive.
pub(super) fn generationLimit(outputTokens: u64) -> Duration {
    GENERATION_BASE.saturating_add(Duration::from_millis(
        outputTokens.saturating_mul(GENERATION_PER_TOKEN.as_millis() as u64),
    ))
}
/// The wait that matches the frozen request: its stream mode and output allowance.
pub(super) fn inferenceWait(streaming: bool, effective: &EffectiveRequest) -> HeaderWait {
    if streaming {
        HeaderWait::Idle
    } else {
        HeaderWait::Generation(
            effective.evidence["outputBudget"]["effective"]
                .as_u64()
                .expect("resolved output budget"),
        )
    }
}

async fn request(
    transport: &HttpTransport,
    context: &InferenceContext<'_>,
    endpoint: &str,
    effective: &EffectiveRequest,
    wait: HeaderWait,
) -> Result<reqwest::Response> {
    requestWithAuth(transport, context, endpoint, effective, None, wait).await
}
async fn requestWithAuth(
    transport: &HttpTransport,
    context: &InferenceContext<'_>,
    endpoint: &str,
    effective: &EffectiveRequest,
    keyHeader: Option<&str>,
    wait: HeaderWait,
) -> Result<reqwest::Response> {
    if context.control.cancel.is_cancelled() {
        return Err(Fault::cancelled());
    }
    let mut builder = transport
        .clientFor(endpoint)
        .post(endpoint)
        .json(&effective.body);
    if let Some(secret) = transport.secret(context.instance).await? {
        builder = if let Some(name) = keyHeader {
            builder.header(name, secretHeader(&secret)?)
        } else {
            builder.bearer_auth(secret)
        };
    }
    let request = builder
        .build()
        .map_err(|_| error("Cannot encode native request"))?;
    let request = transport.applyModelOptions(request, effective).await?;
    let (limit, expired) = match wait {
        HeaderWait::Idle => (
            idle(context)?,
            Fault::new(
                "model.idleTimeout",
                "Native endpoint did not return headers",
            ),
        ),
        HeaderWait::Generation(outputTokens) => (
            generationLimit(outputTokens),
            Fault::new(
                "model.generationTimeout",
                "Native endpoint did not finish generating within the total generation limit",
            ),
        ),
    };
    tokio::select! {
        biased;
        _ = context.control.cancel.cancelled() => Err(Fault::cancelled()),
        result = tokio::time::timeout(limit, transport.clientFor(endpoint).execute(request)) =>
            result.map_err(|_| expired)?
                .map_err(|error| crate::transport::requestFailure(error,"model.unavailable","Native endpoint could not be reached")),
    }
}
/// Longest silence between two pieces of a response that is already arriving.
fn idle(context: &InferenceContext<'_>) -> Result<Duration> {
    let configured =
        crate::configuration::integerParameter(&context.instance.parameters, "idleTimeoutSeconds")?;
    Ok(Duration::from_secs(
        configured.unwrap_or(DEFAULT_IDLE_SECONDS),
    ))
}
/// Idle limit of an instance that does not configure `idleTimeoutSeconds`.
const DEFAULT_IDLE_SECONDS: u64 = 60;
/// The `stream` value of resolved native parameters: what the Recipe decides,
/// else a streamed response.
pub(super) fn streamParameter(parameters: &Value) -> Value {
    parameters.get("stream").cloned().unwrap_or(json!(true))
}
/// Usage is reported in a stream only on request; ask for it unless the Recipe
/// decides `include_usage` itself. An explicit native value stays caller-controlled.
pub(super) fn requestStreamUsage(parameters: &mut Value) {
    if parameters.get("stream") == Some(&Value::Bool(false)) {
        return;
    }
    if parameters.get("stream_options").is_none() {
        parameters["stream_options"] = json!({"include_usage":true});
    } else if let Some(options) = parameters["stream_options"].as_object_mut() {
        options.entry("include_usage").or_insert(json!(true));
    }
}

fn estimate(
    context: &InferenceContext<'_>,
    effective: &EffectiveRequest,
    output: u64,
) -> Result<armillaryProtocol::ContextMeasurement> {
    let input = estimatedTokens(&effective.body)?;
    armillaryCore::context::measurement(context.binding, "utf8Estimate", input, None, output)
}
/// The tokens of a request no tokenizer counts, on the high side: three UTF-8
/// bytes to a token, a digit to a token, and media by what it holds.
pub(super) fn estimatedTokens(body: &Value) -> Result<u64> {
    let text =
        armillaryCore::stableJson::toVec(body).map_err(|_| error("Cannot encode request"))?;
    let (payload, counted) = media::payloadMeasure(body);
    let rest = (text.len() as u64).saturating_sub(payload);
    // With media in the body, its digits are mostly those of base64.
    let digits = match payload {
        0 => text.iter().filter(|byte| byte.is_ascii_digit()).count() as u64,
        _ => 0,
    };
    Ok((rest - digits).div_ceil(3) + digits + counted)
}

/// The provider's own count of `body`, sent with the request's headers and key; `None` when
/// the count fails, so the caller falls back to the estimate.
async fn providerCount(
    transport: &HttpTransport,
    context: &InferenceContext<'_>,
    endpoint: &str,
    effective: &EffectiveRequest,
    body: Value,
    keyHeader: Option<&str>,
    field: &str,
) -> Option<u64> {
    let counted = EffectiveRequest {
        body,
        headers: effective.headers.clone(),
        query: effective.query.clone(),
        betas: effective.betas.clone(),
        evidence: Value::Null,
        sources: Default::default(),
    };
    let response = requestWithAuth(
        transport,
        context,
        endpoint,
        &counted,
        keyHeader,
        HeaderWait::Idle,
    )
    .await
    .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let bytes = crate::boundedBody(response, 64 * 1024).await.ok()?;
    serde_json::from_slice::<Value>(&bytes)
        .ok()?
        .pointer(field)?
        .as_u64()
}
/// A provider count when there is one, otherwise the UTF-8 estimate.
fn counted(
    context: &InferenceContext<'_>,
    effective: &EffectiveRequest,
    count: Option<u64>,
) -> Result<armillaryProtocol::ContextMeasurement> {
    match count {
        Some(input) => armillaryCore::context::measurement(
            context.binding,
            "providerCount",
            input,
            None,
            output(effective),
        ),
        None => estimate(context, effective, output(effective)),
    }
}
/// The listed top-level fields of a request body.
fn fields(body: &Value, keep: &[&str]) -> serde_json::Map<String, Value> {
    keep.iter()
        .filter_map(|key| {
            body.get(*key)
                .map(|value| ((*key).to_owned(), value.clone()))
        })
        .collect()
}

#[cfg(test)]
mod waitTests {
    use super::*;
    #[test]
    fn completeGenerationsWaitUnderTheGenerationLimitNotTheIdleLimit() {
        let effective = EffectiveRequest {
            body: json!({}),
            headers: Default::default(),
            query: vec![],
            betas: Default::default(),
            evidence: json!({"outputBudget":{"effective":4096}}),
            sources: Default::default(),
        };
        assert!(matches!(inferenceWait(true, &effective), HeaderWait::Idle));
        let HeaderWait::Generation(tokens) = inferenceWait(false, &effective) else {
            panic!("a complete generation waits under the generation limit")
        };
        assert_eq!(tokens, 4096);
        assert_eq!(generationLimit(0), GENERATION_BASE);
        assert_eq!(
            generationLimit(4096),
            GENERATION_BASE + GENERATION_PER_TOKEN * 4096
        );
        // The largest configurable idle limit is below the smallest generation limit.
        assert!(generationLimit(1) > Duration::from_secs(300));
        assert!(generationLimit(u64::MAX) >= generationLimit(1 << 40));
    }
}

#[cfg(test)]
mod promptCacheTests {
    use super::api::NativeApi;
    #[test]
    fn providersDeclareTheirPromptCacheLifetime() {
        assert_eq!(
            <super::responses::ResponsesDriver as NativeApi>::PROMPT_CACHE_SECONDS,
            Some(300)
        );
        assert_eq!(
            <super::gemini::GeminiDriver as NativeApi>::PROMPT_CACHE_SECONDS,
            Some(300)
        );
        assert_eq!(
            <super::deepseek::DeepSeekDriver as NativeApi>::PROMPT_CACHE_SECONDS,
            Some(3600)
        );
        assert_eq!(
            <super::vllm::VllmDriver as NativeApi>::PROMPT_CACHE_SECONDS,
            None
        );
    }
}
