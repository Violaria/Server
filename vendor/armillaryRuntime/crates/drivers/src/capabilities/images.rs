//! Cloud image generation: OpenAI Images and Gemini image output. Each image becomes a Session artifact.
use super::*;
use armillaryCore::gateway::ledger::{CostBound, QuotaBound};
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{ArtifactRef, GatewayUsage, LIMIT_MEDIA_ATTACHMENT_BYTES};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{
    RequestBuilder,
    multipart::{Form, Part},
};

const CAPABILITY: &str = "image.generate";
const IMAGES: &[&str] = &["image/png", "image/jpeg"];
const INPUT_FIELDS: &[&str] = &[
    "prompt",
    "size",
    "quality",
    "count",
    "references",
    "background",
    "format",
];
const PARAMETERS: &[&str] = &["size", "quality", "format"];
/// Input tokens reserved for one reference image.
const REFERENCE_TOKENS: u64 = 10_000;
/// The error body read to explain a rejected request.
const ERROR_BYTES: usize = 64 * 1024;

pub struct OpenAiImages {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

pub struct GeminiImages {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn invalidParameters() -> Fault {
    Fault::new("binding.parameters", "Invalid image generation parameters")
}

fn refused(reason: &str) -> Fault {
    Fault::new(
        "image.refused",
        "The provider refused to generate the image",
    )
    .param("reason", reason.to_owned())
}

/// One generation request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Generation<'a> {
    pub prompt: &'a str,
    /// `auto`, or the width and height.
    pub size: Option<(u32, u32)>,
    pub quality: &'a str,
    pub count: u64,
    pub references: Vec<&'a str>,
    pub background: Option<&'a str>,
    pub format: &'a str,
}

fn size(value: &Value) -> Result<Option<(u32, u32)>> {
    let text = value
        .as_str()
        .ok_or_else(|| invalidInput("Size is auto or WIDTHxHEIGHT"))?;
    if text == "auto" {
        return Ok(None);
    }
    let (width, height) = text
        .split_once('x')
        .and_then(|(width, height)| Some((width.parse().ok()?, height.parse().ok()?)))
        .filter(|(width, height): &(u32, u32)| {
            (16..=4096).contains(width) && (16..=4096).contains(height)
        })
        .ok_or_else(|| invalidInput("Size is auto or WIDTHxHEIGHT"))?;
    Ok(Some((width, height)))
}

fn choice<'a>(value: &'a Value, allowed: &[&str], fault: fn() -> Fault) -> Result<&'a str> {
    value
        .as_str()
        .filter(|value| allowed.contains(value))
        .ok_or_else(fault)
}

fn checkParameters(parameters: &Value) -> Result<()> {
    let parameters = parameters.as_object().ok_or_else(invalidParameters)?;
    for (key, value) in parameters {
        match key.as_str() {
            "size" => {
                size(value).map_err(|_| invalidParameters())?;
            }
            "quality" => {
                choice(value, &["auto", "low", "medium", "high"], invalidParameters)?;
            }
            "format" => {
                choice(value, &["png", "jpeg"], invalidParameters)?;
            }
            _ => return Err(invalidParameters().param("parameter", key.clone())),
        }
    }
    debug_assert!(
        parameters
            .keys()
            .all(|key| PARAMETERS.contains(&key.as_str()))
    );
    Ok(())
}

/// The request a call input makes with the binding's defaults.
pub fn generation<'a>(parameters: &'a Value, input: &'a Value) -> Result<Generation<'a>> {
    let object = input
        .as_object()
        .ok_or_else(|| invalidInput("Image generation input is an object"))?;
    if let Some(key) = object
        .keys()
        .find(|key| !INPUT_FIELDS.contains(&key.as_str()))
    {
        return Err(invalidInput("Unsupported image generation field").param("field", key.clone()));
    }
    let prompt = input["prompt"]
        .as_str()
        .filter(|prompt| !prompt.trim().is_empty() && prompt.chars().count() <= 32_000)
        .ok_or_else(|| {
            invalidInput("Image generation requires a prompt of at most 32000 characters")
        })?;
    let field = |key: &str| {
        Some(&input[key])
            .filter(|value| !value.is_null())
            .or_else(|| Some(&parameters[key]).filter(|value| !value.is_null()))
    };
    let invalid = || invalidInput("Unsupported image generation option");
    let references = match &input["references"] {
        Value::Null => vec![],
        value => {
            let items = value
                .as_array()
                .filter(|items| !items.is_empty() && items.len() <= 14)
                .ok_or_else(|| invalidInput("References are 1 to 14 image artifact IDs"))?;
            let mut references = Vec::with_capacity(items.len());
            for item in items {
                let id = item
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 128 && !references.contains(id))
                    .ok_or_else(|| invalidInput("References are distinct image artifact IDs"))?;
                references.push(id);
            }
            references
        }
    };
    Ok(Generation {
        prompt,
        size: field("size").map(size).transpose()?.flatten(),
        quality: field("quality")
            .map(|value| choice(value, &["auto", "low", "medium", "high"], invalid))
            .transpose()?
            .unwrap_or("auto"),
        count: match &input["count"] {
            Value::Null => 1,
            value => value
                .as_u64()
                .filter(|count| (1..=4).contains(count))
                .ok_or_else(|| invalidInput("Count is 1 to 4"))?,
        },
        references,
        background: match &input["background"] {
            Value::Null => None,
            value => Some(choice(value, &["auto", "opaque", "transparent"], invalid)?),
        },
        format: field("format")
            .map(|value| choice(value, &["png", "jpeg"], invalid))
            .transpose()?
            .unwrap_or("png"),
    })
}

pub(super) fn checkCapability(resolved: &ResolvedCapability) -> Result<()> {
    let capability = &resolved.capability;
    if capability.id != CAPABILITY
        || capability.version != "1.0.0"
        || capability.streaming
        || capability.sideEffect != SideEffect::None
    {
        return Err(Fault::new(
            "capability.unsupported",
            "Driver does not implement this capability version or effect",
        ));
    }
    if resolved.binding.model.as_deref().is_none_or(str::is_empty) {
        return Err(Fault::new("binding.model", "This driver requires a model"));
    }
    checkParameters(&resolved.binding.parameters)
}

/// OpenAI sizes: sides divisible by 16, at most 3840, an aspect ratio within 3:1, at most 3840×2160 pixels.
fn openAiSize(size: Option<(u32, u32)>) -> Result<String> {
    let Some((width, height)) = size else {
        return Ok("auto".into());
    };
    let (long, short) = (width.max(height), width.min(height));
    if width % 16 != 0
        || height % 16 != 0
        || long > 3840
        || long > short * 3
        || u64::from(width) * u64::from(height) > 3840 * 2160
    {
        return Err(invalidInput(
            "OpenAI image sizes have sides divisible by 16, at most 3840 and 3840×2160 pixels, within 3:1",
        )
        .param("size", format!("{width}x{height}")));
    }
    Ok(format!("{width}x{height}"))
}

/// Output tokens of one OpenAI image at most: the `gpt-image-1` count of its quality at 1024×1024 scaled by area,
/// four times over, since GPT image 2 models spend about twice that. `auto` may choose about two megapixels.
pub fn openAiImageTokens(size: Option<(u32, u32)>, quality: &str) -> u64 {
    let base: u64 = match quality {
        "low" => 272,
        "medium" => 1056,
        _ => 4160,
    };
    let (width, height) = size.unwrap_or((2048, 1024));
    let pixels = u64::from(width) * u64::from(height);
    4 * (base * pixels).div_ceil(1024 * 1024)
}

/// Output tokens of one Gemini image at most: the 4K image count with room for thinking.
pub const GEMINI_IMAGE_TOKENS: u64 = 4096;

/// Gemini aspect ratios the image models accept.
const ASPECTS: &[(&str, u32, u32)] = &[
    ("1:1", 1, 1),
    ("2:3", 2, 3),
    ("3:2", 3, 2),
    ("3:4", 3, 4),
    ("4:3", 4, 3),
    ("4:5", 4, 5),
    ("5:4", 5, 4),
    ("9:16", 9, 16),
    ("16:9", 16, 9),
    ("21:9", 21, 9),
];

/// Gemini's image configuration for a request: the nearest aspect ratio and a resolution.
pub fn geminiImageConfig(generation: &Generation) -> Value {
    let mut config = json!({});
    if let Some((width, height)) = generation.size {
        let ratio = (f64::from(width) / f64::from(height)).ln();
        let nearest = ASPECTS
            .iter()
            .min_by(|a, b| {
                let distance = |(_, w, h): &&(&str, u32, u32)| {
                    (ratio - (f64::from(*w) / f64::from(*h)).ln()).abs()
                };
                distance(a).total_cmp(&distance(b))
            })
            .expect("aspect ratios");
        config["aspectRatio"] = json!(nearest.0);
    }
    let resolution = match generation.quality {
        "low" | "medium" => Some("1K"),
        "high" => Some("2K"),
        _ => generation
            .size
            .map(|(width, height)| if width.max(height) > 1024 { "2K" } else { "1K" }),
    };
    if let Some(resolution) = resolution {
        config["imageSize"] = json!(resolution);
    }
    config
}

fn bounds(input: u64, output: u64) -> Vec<QuotaBound> {
    [("input", input), ("output", output)]
        .into_iter()
        .map(|(metric, quantity)| QuotaBound {
            metric: metric.into(),
            unit: "token".into(),
            currency: None,
            quantity: quantity.to_string(),
        })
        .collect()
}

/// Reads the reference images of a call from its Session.
pub(super) async fn references(
    artifacts: &dyn SessionMediaPort,
    context: &SessionContext,
    generation: &Generation<'_>,
) -> Result<Vec<(ArtifactRef, Vec<u8>)>> {
    let mut result = Vec::with_capacity(generation.references.len());
    for id in &generation.references {
        let (reference, bytes) = artifacts
            .read(
                &context.sessionId,
                id,
                LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
            )
            .await?;
        crate::media::require(&reference, IMAGES)?;
        result.push((reference, bytes));
    }
    Ok(result)
}

async fn checkReferences(
    artifacts: &dyn SessionMediaPort,
    context: Option<&SessionContext>,
    input: &Value,
) -> Result<()> {
    let context =
        context.ok_or_else(|| invalidInput("Image generation needs an owning Session"))?;
    let generation = generation(&Value::Null, input)?;
    for id in &generation.references {
        let reference = artifacts.describe(&context.sessionId, id).await?;
        crate::media::require(&reference, IMAGES)?;
    }
    Ok(())
}

/// Stores one generated image as a Session artifact.
#[allow(clippy::too_many_arguments)]
async fn publish(
    artifacts: &dyn SessionMediaPort,
    provider: &str,
    context: &SessionContext,
    binding: &ResolvedCapability,
    callId: &str,
    index: usize,
    bytes: &[u8],
) -> Result<ArtifactRef> {
    if bytes.len() > LIMIT_MEDIA_ATTACHMENT_BYTES as usize {
        return Err(invalidOutput(
            "Generated image exceeds the media size limit",
        ));
    }
    let media = crate::media::inspect(bytes)?;
    if !IMAGES.contains(&media.contentType) {
        return Err(invalidOutput("Provider did not return a PNG or JPEG image"));
    }
    artifacts
        .publishMedia(
            &context.sessionId,
            bytes,
            media.contentType,
            json!({"kind":"mediaResult","provider":provider,"runId":context.runId,"callId":callId,
               "binding":binding.binding.id,"revision":binding.binding.revision,
               "outputIndex":index,"format":media.properties}),
        )
        .await
}

pub(super) fn decode(data: &Value) -> Result<Vec<u8>> {
    data.as_str()
        .and_then(|data| STANDARD.decode(data).ok())
        .ok_or_else(|| invalidOutput("Provider returned an undecodable image"))
}

/// A rejected response: the documented refusal, or the provider's error message as a parameter.
async fn rejection(response: reqwest::Response, refusals: &[u16]) -> Fault {
    let fault = crate::transport::responseFailure(
        &response,
        refusals,
        "capability.http",
        "Image provider rejected the request",
    );
    let body = boundedBody(response, ERROR_BYTES)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or(Value::Null);
    let error = &body["error"];
    if let Some(code) = error["code"]
        .as_str()
        .filter(|code| matches!(*code, "moderation_blocked" | "content_policy_violation"))
    {
        return refused(code);
    }
    match error["message"].as_str() {
        Some(message) => fault.param("detail", message.chars().take(300).collect::<String>()),
        None => fault,
    }
}

pub(super) async fn send(
    request: RequestBuilder,
    context: &SessionContext,
    refusals: &[u16],
    limit: usize,
) -> Result<Value> {
    if context.control.cancel.is_cancelled() {
        return Err(Fault::cancelled());
    }
    let response = request.send().await.map_err(|error| {
        crate::transport::requestFailure(
            error,
            "capability.unavailable",
            "Image provider is unavailable",
        )
    })?;
    if !response.status().is_success() {
        return Err(rejection(response, refusals).await);
    }
    let bytes = boundedBody(response, limit).await?;
    serde_json::from_slice(&bytes)
        .map_err(|_| invalidOutput("Image provider returned invalid JSON"))
}

impl OpenAiImages {
    pub const ID: &'static str = "OpenAI-Images";
    /// The native request for a call: generations without references, edits with them.
    pub fn body(model: &str, generation: &Generation) -> Result<Value> {
        let mut body = json!({
            "model":model,"prompt":generation.prompt,"n":generation.count,
            "size":openAiSize(generation.size)?,"quality":generation.quality,
            "output_format":generation.format,
        });
        if let Some(background) = generation.background {
            body["background"] = json!(background);
        }
        Ok(body)
    }
    async fn generate(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let generation = generation(&binding.binding.parameters, input)?;
        let model = binding.binding.model.as_deref().expect("validated model");
        let body = Self::body(model, &generation)?;
        let references = references(self.artifacts.as_ref(), context, &generation).await?;
        let path = if references.is_empty() {
            "images/generations"
        } else {
            "images/edits"
        };
        let url = crate::apiUrl(&binding.instance.endpoint, path);
        let mut request = self.transport.clientFor(&url).post(&url);
        request = if references.is_empty() {
            request.json(&body)
        } else {
            let mut form = Form::new();
            for (key, value) in body.as_object().expect("request object") {
                let text = value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned);
                form = form.text(key.clone(), text);
            }
            for (index, (reference, bytes)) in references.into_iter().enumerate() {
                let extension = if reference.mediaType == "image/png" {
                    "png"
                } else {
                    "jpg"
                };
                let part = Part::bytes(bytes)
                    .file_name(format!("reference{index}.{extension}"))
                    .mime_str(&reference.mediaType)
                    .map_err(|_| invalidInput("Could not prepare a reference image"))?;
                form = form.part("image[]", part);
            }
            request.multipart(form)
        };
        if let Some(secret) = self.transport.secret(&binding.instance).await? {
            request = request.bearer_auth(secret);
        }
        let response = send(
            request,
            context,
            crate::transport::OPENAI_REFUSALS,
            binding.binding.maxOutputBytes as usize,
        )
        .await?;
        let data = response["data"]
            .as_array()
            .filter(|data| data.len() as u64 == generation.count)
            .ok_or_else(|| invalidOutput("Provider returned a different number of images"))?;
        let mut images = Vec::with_capacity(data.len());
        for (index, item) in data.iter().enumerate() {
            let bytes = decode(&item["b64_json"])?;
            images.push(
                publish(
                    self.artifacts.as_ref(),
                    Self::ID,
                    context,
                    binding,
                    callId,
                    index,
                    &bytes,
                )
                .await?,
            );
        }
        let revised = data
            .iter()
            .find_map(|item| item["revised_prompt"].as_str())
            .map(|text| text.chars().take(32_000).collect::<String>());
        output(images, revised, response["usage"].clone())
    }
}

pub(super) fn output(
    images: Vec<ArtifactRef>,
    revised: Option<String>,
    usage: Value,
) -> Result<CapabilityOutput> {
    let mut data =
        json!({"images":images.iter().map(|image| image.id.clone()).collect::<Vec<_>>()});
    if let Some(revised) = revised {
        data["revisedPrompt"] = json!(revised);
    }
    if armillaryCore::stableJson::toVec(&usage)
        .map_err(|_| invalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(invalidOutput("Usage exceeds its byte limit"));
    }
    Ok(CapabilityOutput {
        summary: json!({"images":images.len()}),
        data,
        usage,
        artifacts: images,
    })
}

/// The Gemini model path segment of a binding's model.
pub(super) fn geminiModel(model: &str) -> Result<&str> {
    let name = model.strip_prefix("models/").unwrap_or(model);
    if name.is_empty()
        || name == "."
        || name == ".."
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    {
        return Err(Fault::new(
            "model.identity",
            "GenerateContent requires a model ID, not an arbitrary URL path",
        ));
    }
    Ok(name)
}

pub(super) fn geminiBase(endpoint: &str) -> String {
    let trimmed = endpoint.trim_end_matches('/');
    if trimmed.ends_with("/v1beta") || trimmed.ends_with("/v1") {
        trimmed.into()
    } else {
        format!("{trimmed}/v1beta")
    }
}

/// Sums the usage of several Gemini responses: counts, and per-modality details.
fn geminiUsage(responses: &[Value]) -> Value {
    let mut total = serde_json::Map::new();
    for response in responses {
        let Some(usage) = response["usageMetadata"].as_object() else {
            continue;
        };
        for (key, value) in usage {
            if let Some(count) = value.as_u64() {
                let sum = total.get(key).and_then(Value::as_u64).unwrap_or(0);
                total.insert(key.clone(), json!(sum.saturating_add(count)));
            } else if let Some(items) = value.as_array() {
                let entry = total.entry(key.clone()).or_insert_with(|| json!([]));
                let list = entry.as_array_mut().expect("details");
                for item in items {
                    let (Some(modality), Some(count)) =
                        (item["modality"].as_str(), item["tokenCount"].as_u64())
                    else {
                        continue;
                    };
                    match list
                        .iter_mut()
                        .find(|existing| existing["modality"] == modality)
                    {
                        Some(existing) => {
                            let sum = existing["tokenCount"].as_u64().unwrap_or(0);
                            existing["tokenCount"] = json!(sum.saturating_add(count));
                        }
                        None => list.push(json!({"modality":modality,"tokenCount":count})),
                    }
                }
            }
        }
    }
    Value::Object(total)
}

/// The image of a Gemini response: its last image part that is not a thought, or the refusal it states.
pub fn geminiImage(response: &Value) -> Result<Vec<u8>> {
    if let Some(reason) = response["promptFeedback"]["blockReason"].as_str() {
        return Err(refused(reason));
    }
    let candidate = &response["candidates"][0];
    let image = candidate["content"]["parts"].as_array().and_then(|parts| {
        parts
            .iter()
            .rev()
            .find(|part| part["thought"] != true && part["inlineData"]["data"].is_string())
    });
    match image {
        Some(part) => decode(&part["inlineData"]["data"]),
        None => Err(refused(
            candidate["finishReason"].as_str().unwrap_or("NO_IMAGE"),
        )),
    }
}

impl GeminiImages {
    pub const ID: &'static str = "Gemini-Images";
    const REFUSALS: &'static [u16] = &[403, 404, 429, 503];
    pub fn body(generation: &Generation, references: &[(ArtifactRef, Vec<u8>)]) -> Value {
        let mut parts: Vec<Value> = references
            .iter()
            .map(|(reference, bytes)| {
                json!({"inlineData":{"mimeType":reference.mediaType,"data":STANDARD.encode(bytes)}})
            })
            .collect();
        parts.push(json!({"text":generation.prompt}));
        let mut config = json!({"responseModalities":["IMAGE"]});
        let image = geminiImageConfig(generation);
        if image.as_object().is_some_and(|image| !image.is_empty()) {
            config["imageConfig"] = image;
        }
        json!({"contents":[{"role":"user","parts":parts}],"generationConfig":config})
    }
    async fn generate(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let generation = generation(&binding.binding.parameters, input)?;
        let model = geminiModel(binding.binding.model.as_deref().expect("validated model"))?;
        let references = references(self.artifacts.as_ref(), context, &generation).await?;
        let body = Self::body(&generation, &references);
        let url = format!(
            "{}/models/{model}:generateContent",
            geminiBase(&binding.instance.endpoint)
        );
        let secret = self.transport.secret(&binding.instance).await?;
        // A Gemini response holds one image, so each image is its own request.
        let mut responses = Vec::new();
        let mut images = Vec::new();
        for index in 0..generation.count as usize {
            let mut request = self.transport.clientFor(&url).post(&url).json(&body);
            if let Some(secret) = &secret {
                request = request.header("x-goog-api-key", crate::native::secretHeader(secret)?);
            }
            let response = send(
                request,
                context,
                Self::REFUSALS,
                binding.binding.maxOutputBytes as usize,
            )
            .await?;
            let bytes = geminiImage(&response);
            responses.push(json!({"usageMetadata":response["usageMetadata"]}));
            let bytes = match bytes {
                Ok(bytes) => bytes,
                // A refusal after earlier images keeps them; the usage of every request is settled.
                Err(fault) if images.is_empty() => return Err(fault),
                Err(_) => break,
            };
            images.push(
                publish(
                    self.artifacts.as_ref(),
                    Self::ID,
                    context,
                    binding,
                    callId,
                    index,
                    &bytes,
                )
                .await?,
            );
        }
        output(images, None, geminiUsage(&responses))
    }
}

macro_rules! imageDriver {
    ($name:ty, $family:literal, $usage:path, $perImage:expr) => {
        #[async_trait::async_trait]
        impl CapabilityDriver for $name {
            fn manifest(&self) -> DriverManifest {
                DriverManifest {
                    promptCacheSeconds: None,
                    nativeTools: None,
                    id: Self::ID.into(), version: "1.0.0".into(), protocol: Self::ID.into(),
                    family: Some($family.into()),
                    capabilities: vec![CAPABILITY.into()], modelRecipes: None,
                    instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
                    modelParametersSchema: None, remoteCancellation: false,
                }
            }
            fn implementationDigest(&self) -> String { digest(format!("{}:images", Self::ID).as_bytes()) }
            fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
                if instance.driver != Self::ID {
                    return Err(Fault::new("driver.missing", "Instance selects a different driver"));
                }
                self.transport.validateInstance(instance, &[])
            }
            async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
                self.validateInstance(instance)?;
                Ok(json!({"ready":true}))
            }
            fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
                self.validateInstance(&resolved.instance)?;
                checkCapability(resolved)
            }
            fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
                self.validate(resolved)?;
                let generation = generation(&resolved.binding.parameters, input)?;
                if Self::ID == OpenAiImages::ID {
                    openAiSize(generation.size)?;
                }
                Ok(armillaryCore::stableJson::digest(&json!({
                    "driver":Self::ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,
                    "input":input,"parameters":resolved.binding.parameters
                })))
            }
            async fn validateSessionInput(&self, context: Option<&SessionContext>, input: &Value) -> Result<()> {
                checkReferences(self.artifacts.as_ref(), context, input).await
            }
            fn nativeUsage(&self, usage: &Value) -> GatewayUsage { $usage(usage) }
            fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
                let bound = self.costBound(resolved, input)?.expect("image bound");
                Ok(bounds(bound.inputTokens, bound.outputTokens))
            }
            fn costBound(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
                let generation = generation(&resolved.binding.parameters, input)?;
                let perImage: fn(&Generation) -> u64 = $perImage;
                let prompt = generation.prompt.len() as u64
                    + generation.references.len() as u64 * REFERENCE_TOKENS;
                // Gemini sends the prompt once per image; OpenAI once for all.
                let input = if Self::ID == GeminiImages::ID { prompt * generation.count } else { prompt };
                Ok(Some(CostBound {
                    inputTokens: input,
                    outputTokens: generation.count * perImage(&generation),
                    requests: Default::default(),
                    ..Default::default()
                }))
            }
            async fn invoke(&self, context: &SessionContext, resolved: &ResolvedCapability, callId: &str, input: &Value)
                -> Result<CapabilityOutput> {
                self.validate(resolved)?;
                self.generate(context, resolved, callId, input).await
            }
        }
    };
}

imageDriver!(
    OpenAiImages,
    "openai",
    crate::usage::openAiImages,
    |generation| { openAiImageTokens(generation.size, generation.quality) }
);
imageDriver!(GeminiImages, "gemini", crate::usage::geminiImages, |_| {
    GEMINI_IMAGE_TOKENS
});
