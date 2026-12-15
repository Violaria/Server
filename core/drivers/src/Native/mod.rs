//! Native adapters share bounded transport and artifact ownership, not API semantics.
mod Armillary;
pub use Armillary::ArmillaryDriver;
mod Api;
mod ChatApi;
mod Deepseek;
mod Gemini;
mod GeminiCache;
mod GeminiStream;
mod History;
mod HostedTools;
mod LocalChat;
mod Media;
mod Ollama;
mod ProviderTools;
mod Responses;
mod ResponsesDialect;
pub use ResponsesDialect::{GrokDriver, MetaDriver};
mod ResponsesCreate;
#[cfg(test)]
mod ResponsesCreateTests;
mod ResponsesOperations;
mod ResponsesResume;
mod ResponsesStream;
mod ResponsesTools;
pub(crate) mod Seed;
mod Stream;
mod Tensorrt;
mod Vllm;
mod VllmCandidates;
pub use Deepseek::DeepSeekDriver;
pub use Gemini::GeminiDriver;
pub use GeminiCache::DeleteCachedContent;
pub use Ollama::OllamaDriver;
pub use Responses::ResponsesDriver;
pub use Seed::SeedDriver;
pub use Tensorrt::TensorRtDriver;
pub use Vllm::VllmDriver;

use Api::{Frames, NativeApi, Output, SchemaConstraints, Wire};

/// Every provider API built into this crate, for one transport and one
/// native-response store.
pub fn BuiltIn(
    Transport: &std::sync::Arc<HttpTransport>,
    Responses: &std::sync::Arc<ArmillaryServerPorts::Native::NativeResponses>,
) -> Vec<std::sync::Arc<dyn crate::ModelDriver>> {
    macro_rules! Drivers {
        ($($Driver:ident),*) => {
            vec![$(std::sync::Arc::new($Driver {
                Transport: Transport.clone(),
                Responses: Responses.clone(),
            })),*]
        };
    }
    let mut All: Vec<std::sync::Arc<dyn crate::ModelDriver>> = Drivers![
        VllmDriver,
        OllamaDriver,
        DeepSeekDriver,
        TensorRtDriver,
        GeminiDriver,
        ResponsesDriver,
        SeedDriver,
        GrokDriver,
        MetaDriver
    ];
    All.extend(LocalChat::Drivers(Transport, Responses));
    All
}
use crate::{HttpTransport, Recipes::EffectiveRequest};
use ArmillaryProtocol::{BackendInstance, DriverManifest};
use ArmillaryServerPorts::{EventSink, Fault, InferenceContext, Result};
use serde_json::{Value, json};
use std::time::Duration;

const MaxBytes: usize = ArmillaryServerPorts::Limits::NativeStreamBytes;
const MaxFrame: usize = 1024 * 1024;

fn Error(Message: &str) -> Fault {
    Fault::New("Model.NativeResponse", Message)
}

fn Manifest(
    Id: &str,
    Family: &str,
    Protocol: &str,
    Version: &str,
    Meters: &[&str],
    Profiles: &[&str],
    Media: &[&str],
) -> DriverManifest {
    let mut Schema =
        crate::Configuration::InstanceParameters(&["IdleTimeoutSeconds", "ContextMeter"]);
    Schema["properties"]["ContextMeter"]["enum"] = json!(Meters);
    Schema["required"] = json!(["ContextMeter"]);
    let Profiles: Vec<_> = ["Agent"].iter().chain(Profiles).collect();
    let Capabilities: Vec<_> = ["Chat", "Tools", "Reasoning"].iter().chain(Media).collect();
    let Catalog = crate::Parameters::Catalog()["apis"].get(Id).map(|Api| {
        json!({
        "Id":Id,"Revision":"tabulariumBf1caa2@1","Parameters":Api["parameters"]})
    });
    let mut Manifest: DriverManifest = serde_json::from_value(json!({"Id":Id,"Family":Family,"Version":Version,"Protocol":Protocol,
        "Capabilities":Capabilities,"RemoteCancellation":false,
        "InstanceParametersSchema":Schema,"ModelParametersSchema":{"type":"object","additionalProperties":true},
        "ModelRecipes":{"Version":"1","Profiles":Profiles,"Catalog":Catalog}})).expect("native manifest");
    let Tools = ProviderTools::Offered(Id);
    Manifest.NativeTools = (!Tools.is_empty()).then_some(Tools);
    Manifest
}

/// An instance parameter that selects one of fixed values.
pub struct Choice {
    pub Name: &'static str,
    pub Values: &'static [&'static str],
    /// The value that applies when the instance leaves the parameter out.
    pub Default: Option<&'static str>,
}
fn DeclareChoices(Manifest: &mut DriverManifest, Choices: &[Choice]) {
    let Some(Schema) = Manifest.InstanceParametersSchema.as_mut() else {
        return;
    };
    for Choice in Choices {
        let mut Property = json!({"type":"string","enum":Choice.Values});
        if let Some(Value) = Choice.Default {
            Property["default"] = json!(Value);
        }
        Schema["properties"][Choice.Name] = Property;
    }
}
/// `instance` without its choice parameters, once each holds one of its values.
fn WithoutChoices(Instance: &BackendInstance, Choices: &[Choice]) -> Result<BackendInstance> {
    let mut Rest = Instance.clone();
    let Some(Parameters) = Rest.Parameters.as_object_mut() else {
        return Ok(Rest);
    };
    for Choice in Choices {
        if let Some(Value) = Parameters.remove(Choice.Name)
            && !Value
                .as_str()
                .is_some_and(|Value| Choice.Values.contains(&Value))
        {
            return Err(Fault::New(
                "Instance.Parameters",
                "Instance parameter holds a value outside its choices",
            )
            .Param("Parameter", Choice.Name));
        }
    }
    Ok(Rest)
}
/// How long a prompt cache of `instance` lives unused: an instance that keeps it
/// for an hour says so, others keep the provider's `declared` lifetime.
pub fn PromptCacheSeconds(Instance: &BackendInstance, Declared: Option<u64>) -> Option<u64> {
    if Instance.Parameters["PromptCacheTtl"] == "1h" {
        Some(3600)
    } else {
        Declared
    }
}

fn ValidateInstance(
    Transport: &HttpTransport,
    Instance: &BackendInstance,
    Id: &str,
    Meters: &[&str],
) -> Result<()> {
    if Instance.Driver.as_str() != Id
        || !Instance.Parameters["ContextMeter"]
            .as_str()
            .is_some_and(|Meter| Meters.contains(&Meter))
    {
        return Err(Fault::New(
            "Model.ContextMeter",
            "Native driver requires an explicit supported context meter",
        ));
    }
    // The meter vocabulary belongs to the driver; the transport validates the rest.
    let mut TransportInstance = Instance.clone();
    TransportInstance
        .Parameters
        .as_object_mut()
        .ok_or_else(|| Error("Invalid instance parameters"))?
        .remove("ContextMeter");
    Transport.ValidateInstance(&TransportInstance, &["IdleTimeoutSeconds"])
}

pub(crate) fn SecretHeader(Value: &str) -> Result<reqwest::header::HeaderValue> {
    let mut Header = reqwest::header::HeaderValue::from_str(Value).map_err(|_| {
        Fault::New(
            "Secret.Invalid",
            "Credential cannot be encoded as an HTTP header",
        )
    })?;
    Header.set_sensitive(true);
    Ok(Header)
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
const GenerationBase: Duration = Duration::from_secs(300);
/// Slowest sustained decoding rate a generation is still allowed to take.
const GenerationPerToken: Duration = Duration::from_millis(200);

/// The single definition of the total generation limit. Non-streaming inference
/// and background creation wait for headers under it; the idle limit applies
/// only between pieces of a response that has started to arrive.
pub(super) fn GenerationLimit(OutputTokens: u64) -> Duration {
    GenerationBase.saturating_add(Duration::from_millis(
        OutputTokens.saturating_mul(GenerationPerToken.as_millis() as u64),
    ))
}
/// The wait that matches the frozen request: its stream mode and output allowance.
pub(super) fn InferenceWait(Streaming: bool, Effective: &EffectiveRequest) -> HeaderWait {
    if Streaming {
        HeaderWait::Idle
    } else {
        HeaderWait::Generation(
            Effective.Evidence["OutputBudget"]["Effective"]
                .as_u64()
                .expect("resolved output budget"),
        )
    }
}

async fn Request(
    Transport: &HttpTransport,
    Context: &InferenceContext<'_>,
    Endpoint: &str,
    Effective: &EffectiveRequest,
    Wait: HeaderWait,
) -> Result<reqwest::Response> {
    RequestWithAuth(Transport, Context, Endpoint, Effective, None, Wait).await
}
async fn RequestWithAuth(
    Transport: &HttpTransport,
    Context: &InferenceContext<'_>,
    Endpoint: &str,
    Effective: &EffectiveRequest,
    KeyHeader: Option<&str>,
    Wait: HeaderWait,
) -> Result<reqwest::Response> {
    if Context.Control.Cancel.is_cancelled() {
        return Err(Fault::Cancelled());
    }
    let mut Builder = Transport
        .ClientFor(Endpoint)
        .post(Endpoint)
        .json(&Effective.Body);
    if let Some(Secret) = Transport.Secret(Context.Instance).await? {
        Builder = if let Some(Name) = KeyHeader {
            Builder.header(Name, SecretHeader(&Secret)?)
        } else {
            Builder.bearer_auth(Secret)
        };
    }
    let Request = Builder
        .build()
        .map_err(|_| Error("Cannot encode native request"))?;
    let Request = Transport.ApplyModelOptions(Request, Effective).await?;
    let (Limit, Expired) = match Wait {
        HeaderWait::Idle => (
            Idle(Context)?,
            Fault::New(
                "Model.IdleTimeout",
                "Native endpoint did not return headers",
            ),
        ),
        HeaderWait::Generation(OutputTokens) => (
            GenerationLimit(OutputTokens),
            Fault::New(
                "Model.GenerationTimeout",
                "Native endpoint did not finish generating within the total generation limit",
            ),
        ),
    };
    tokio::select! {
        biased;
        _ = Context.Control.Cancel.cancelled() => Err(Fault::Cancelled()),
        Result = tokio::time::timeout(Limit, Transport.ClientFor(Endpoint).execute(Request)) =>
            Result.map_err(|_| Expired)?
                .map_err(|Error| crate::Transport::RequestFailure(Error,"Model.Unavailable","Native endpoint could not be reached")),
    }
}
/// Longest silence between two pieces of a response that is already arriving.
fn Idle(Context: &InferenceContext<'_>) -> Result<Duration> {
    let Configured =
        crate::Configuration::IntegerParameter(&Context.Instance.Parameters, "IdleTimeoutSeconds")?;
    Ok(Duration::from_secs(match Configured {
        Some(Explicit) => Explicit,
        // An explicit driver setting overrides the provider preset.
        None => DefaultIdleSeconds,
    }))
}
/// Idle limit of an instance that does not configure `idleTimeoutSeconds`.
const DefaultIdleSeconds: u64 = 60;
/// The `stream` value of resolved native parameters: what the Recipe decides,
/// else a streamed response.
pub(super) fn StreamParameter(Parameters: &Value) -> Value {
    Parameters
        .get("stream")
        .map_or_else(|| json!(true), Clone::clone)
}
/// Usage is reported in a stream only on request; ask for it unless the Recipe
/// decides `include_usage` itself. An explicit native value stays caller-controlled.
pub(super) fn RequestStreamUsage(Parameters: &mut Value) {
    if Parameters.get("stream") == Some(&Value::Bool(false)) {
        return;
    }
    if Parameters.get("stream_options").is_none() {
        Parameters["stream_options"] = json!({"include_usage":true});
    } else if let Some(Options) = Parameters["stream_options"].as_object_mut() {
        Options.entry("include_usage").or_insert(json!(true));
    }
}

fn Estimate(
    Context: &InferenceContext<'_>,
    Effective: &EffectiveRequest,
    Output: u64,
) -> Result<ArmillaryProtocol::ContextMeasurement> {
    let Input = EstimatedTokens(&Effective.Body)?;
    ArmillaryServerPorts::Context::Measurement(Context.Binding, "Utf8Estimate", Input, None, Output)
}
/// The tokens of a request no tokenizer counts, on the high side: three UTF-8
/// bytes to a token, a digit to a token, and media by what it holds.
pub(super) fn EstimatedTokens(Body: &Value) -> Result<u64> {
    let Text = ArmillaryServerPorts::StableJson::ToVec(Body)
        .map_err(|_| Error("Cannot encode request"))?;
    let (Payload, Counted) = Media::PayloadMeasure(Body);
    let Rest = (Text.len() as u64).saturating_sub(Payload);
    // With media in the body, its digits are mostly those of base64.
    let Digits = match Payload {
        0 => Text.iter().filter(|Byte| Byte.is_ascii_digit()).count() as u64,
        _ => 0,
    };
    Ok((Rest - Digits).div_ceil(3) + Digits + Counted)
}

/// The provider's own count of `body`, sent with the request's headers and key; `None` when
/// the count fails, so the caller falls back to the estimate.
async fn ProviderCount(
    Transport: &HttpTransport,
    Context: &InferenceContext<'_>,
    Endpoint: &str,
    Effective: &EffectiveRequest,
    Body: Value,
    KeyHeader: Option<&str>,
    Field: &str,
) -> Option<u64> {
    let Counted = EffectiveRequest {
        Body,
        Headers: Effective.Headers.clone(),
        Query: Effective.Query.clone(),
        Betas: Effective.Betas.clone(),
        Evidence: Value::Null,
        Sources: Default::default(),
    };
    let Response = RequestWithAuth(
        Transport,
        Context,
        Endpoint,
        &Counted,
        KeyHeader,
        HeaderWait::Idle,
    )
    .await
    .ok()?;
    if !Response.status().is_success() {
        return None;
    }
    let Bytes = crate::BoundedBody(Response, 64 * 1024).await.ok()?;
    serde_json::from_slice::<Value>(&Bytes)
        .ok()?
        .pointer(Field)?
        .as_u64()
}
/// A provider count when there is one, otherwise the UTF-8 estimate.
fn Counted(
    Context: &InferenceContext<'_>,
    Effective: &EffectiveRequest,
    Count: Option<u64>,
) -> Result<ArmillaryProtocol::ContextMeasurement> {
    match Count {
        Some(Input) => ArmillaryServerPorts::Context::Measurement(
            Context.Binding,
            "ProviderCount",
            Input,
            None,
            Output(Effective),
        ),
        None => Estimate(Context, Effective, Output(Effective)),
    }
}
/// The listed top-level fields of a request body.
fn Fields(Body: &Value, Keep: &[&str]) -> serde_json::Map<String, Value> {
    Keep.iter()
        .filter_map(|Key| {
            Body.get(*Key)
                .map(|Value| ((*Key).to_owned(), Value.clone()))
        })
        .collect()
}

#[cfg(test)]
mod WaitTests {
    use super::*;
    #[test]
    fn CompleteGenerationsWaitUnderTheGenerationLimitNotTheIdleLimit() {
        let Effective = EffectiveRequest {
            Body: json!({}),
            Headers: Default::default(),
            Query: vec![],
            Betas: Default::default(),
            Evidence: json!({"OutputBudget":{"Effective":4096}}),
            Sources: Default::default(),
        };
        assert!(matches!(InferenceWait(true, &Effective), HeaderWait::Idle));
        let HeaderWait::Generation(Tokens) = InferenceWait(false, &Effective) else {
            panic!("a complete generation waits under the generation limit")
        };
        assert_eq!(Tokens, 4096);
        assert_eq!(GenerationLimit(0), GenerationBase);
        assert_eq!(
            GenerationLimit(4096),
            GenerationBase + GenerationPerToken * 4096
        );
        // The largest configurable idle limit is below the smallest generation limit.
        assert!(GenerationLimit(1) > Duration::from_secs(300));
        assert!(GenerationLimit(u64::MAX) >= GenerationLimit(1 << 40));
    }
}

#[cfg(test)]
mod PromptCacheTests {
    use super::Api::NativeApi;
    #[test]
    fn ProvidersDeclareTheirPromptCacheLifetime() {
        assert_eq!(
            <super::Responses::ResponsesDriver as NativeApi>::PromptCacheSeconds,
            Some(300)
        );
        assert_eq!(
            <super::Gemini::GeminiDriver as NativeApi>::PromptCacheSeconds,
            Some(300)
        );
        assert_eq!(
            <super::Deepseek::DeepSeekDriver as NativeApi>::PromptCacheSeconds,
            Some(3600)
        );
        assert_eq!(
            <super::Vllm::VllmDriver as NativeApi>::PromptCacheSeconds,
            None
        );
    }
}
