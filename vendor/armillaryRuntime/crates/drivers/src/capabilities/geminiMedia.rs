//! Gemini speech and video generation. The audio or video becomes a Session artifact.
use super::images::{geminiBase, geminiModel};
use super::*;
use armillaryCore::gateway::ledger::{CostBound, QuotaBound};
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{
    ArtifactRef, GatewayUsage, LIMIT_ARTIFACT_BYTES, LIMIT_MEDIA_ATTACHMENT_BYTES,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::RequestBuilder;
use std::time::Duration;

pub(super) const IMAGES: &[&str] = &["image/png", "image/jpeg"];
/// The error body read to explain a rejected request.
const ERROR_BYTES: usize = 64 * 1024;
const REFUSALS: &[u16] = &[403, 404, 429, 503];
/// Audio tokens Gemini counts for one second of speech.
const AUDIO_TOKENS_PER_SECOND: u64 = 25;
/// Input tokens reserved for one image sent to a video model.
const IMAGE_TOKENS: u64 = 2_000;
/// How long a video interaction waits between polls.
const POLL: Duration = Duration::from_secs(5);
/// A base64 video at the artifact limit, with room for the interaction around it.
const VIDEO_RESPONSE_BYTES: usize = (LIMIT_ARTIFACT_BYTES as usize) / 3 * 4 + 1024 * 1024;

pub struct GeminiSpeech {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

pub struct GeminiVideo {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn refused(kind: &str, reason: &str) -> Fault {
    Fault::new(
        &format!("{kind}.refused"),
        "The provider refused to generate the media",
    )
    .param("reason", reason.to_owned())
}

pub(super) fn bounds(input: u64, output: u64) -> Vec<QuotaBound> {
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

pub(super) fn checkVersion(resolved: &ResolvedCapability, id: &str, version: &str) -> Result<()> {
    let capability = &resolved.capability;
    if capability.id != id
        || capability.version != version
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
    Ok(())
}

/// The call input's value of `key`, or the binding's default.
fn field<'a>(parameters: &'a Value, input: &'a Value, key: &str) -> Option<&'a Value> {
    Some(&input[key])
        .filter(|value| !value.is_null())
        .or_else(|| Some(&parameters[key]).filter(|value| !value.is_null()))
}

/// A rejected response: the documented refusal, or the provider's error message as a parameter.
async fn rejection(kind: &str, response: reqwest::Response) -> Fault {
    let fault = crate::transport::responseFailure(
        &response,
        REFUSALS,
        "capability.http",
        "Media provider rejected the request",
    );
    let body = boundedBody(response, ERROR_BYTES)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or(Value::Null);
    let error = &body["error"];
    if error["status"] == "INVALID_ARGUMENT"
        && error["message"]
            .as_str()
            .is_some_and(|message| message.to_ascii_lowercase().contains("safety"))
    {
        return refused(kind, "SAFETY");
    }
    match error["message"].as_str() {
        Some(message) => fault.param("detail", message.chars().take(300).collect::<String>()),
        None => fault,
    }
}

pub(super) async fn send(
    kind: &str,
    request: RequestBuilder,
    context: Option<&SessionContext>,
    limit: usize,
) -> Result<Value> {
    if context.is_some_and(|context| context.control.cancel.is_cancelled()) {
        return Err(Fault::cancelled());
    }
    let response = request.send().await.map_err(|error| {
        crate::transport::requestFailure(
            error,
            "capability.unavailable",
            "Media provider is unavailable",
        )
    })?;
    if !response.status().is_success() {
        return Err(rejection(kind, response).await);
    }
    let bytes = boundedBody(response, limit).await?;
    serde_json::from_slice(&bytes)
        .map_err(|_| invalidOutput("Media provider returned invalid JSON"))
}

pub(super) fn keyed(request: RequestBuilder, secret: &Option<String>) -> Result<RequestBuilder> {
    Ok(match secret {
        Some(secret) => request.header("x-goog-api-key", crate::native::secretHeader(secret)?),
        None => request,
    })
}

fn decode(data: &Value) -> Result<Vec<u8>> {
    data.as_str()
        .and_then(|data| STANDARD.decode(data).ok())
        .ok_or_else(|| invalidOutput("Provider returned undecodable media"))
}

pub(super) fn usageBytes(usage: &Value) -> Result<()> {
    if armillaryCore::stableJson::toVec(usage)
        .map_err(|_| invalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(invalidOutput("Usage exceeds its byte limit"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn publish(
    artifacts: &dyn SessionMediaPort,
    provider: &str,
    context: &SessionContext,
    binding: &ResolvedCapability,
    callId: &str,
    bytes: &[u8],
    contentType: &str,
    properties: Value,
) -> Result<ArtifactRef> {
    artifacts
        .publishMedia(
            &context.sessionId,
            bytes,
            contentType,
            json!({"kind":"mediaResult","provider":provider,"runId":context.runId,"callId":callId,
               "binding":binding.binding.id,"revision":binding.binding.revision,
               "outputIndex":0,"format":properties}),
        )
        .await
}

// ---------------------------------------------------------------- speech

const SPEECH: &str = "audio.synthesize";
const SPEECH_INPUT: &[&str] = &["text", "language", "voice", "style"];

/// One synthesis request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Speech<'a> {
    pub text: &'a str,
    pub voice: Option<&'a str>,
    pub style: Option<&'a str>,
}

fn invalidSpeechParameters() -> Fault {
    Fault::new("binding.parameters", "Invalid speech parameters")
}

fn voiceName(value: &Value) -> Option<&str> {
    value.as_str().filter(|voice| {
        !voice.is_empty()
            && voice.len() <= 64
            && voice.starts_with(|c: char| c.is_ascii_alphabetic())
            && voice
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    })
}

fn styleText(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|style| !style.trim().is_empty() && style.chars().count() <= 1000)
}

fn checkSpeechParameters(parameters: &Value) -> Result<()> {
    let parameters = parameters.as_object().ok_or_else(invalidSpeechParameters)?;
    for (key, value) in parameters {
        let valid = match key.as_str() {
            "voice" => voiceName(value).is_some(),
            "style" => styleText(value).is_some(),
            _ => false,
        };
        if !valid {
            return Err(invalidSpeechParameters().param("parameter", key.clone()));
        }
    }
    Ok(())
}

/// The request a synthesis input makes with the binding's defaults.
pub fn speech<'a>(parameters: &'a Value, input: &'a Value) -> Result<Speech<'a>> {
    let object = input
        .as_object()
        .ok_or_else(|| invalidInput("Synthesis input is an object"))?;
    if let Some(key) = object
        .keys()
        .find(|key| !SPEECH_INPUT.contains(&key.as_str()))
    {
        return Err(invalidInput("Unsupported synthesis field").param("field", key.clone()));
    }
    let text = input["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty() && text.chars().count() <= 4096)
        .ok_or_else(|| {
            invalidInput("Synthesis requires nonempty text of at most 4096 characters")
        })?;
    if !input["language"].is_null()
        && !matches!(
            input["language"].as_str(),
            Some("zh" | "en" | "ja" | "ko" | "auto")
        )
    {
        return Err(invalidInput("Choose a supported speech language"));
    }
    let voice = match field(parameters, input, "voice") {
        None => None,
        Some(value) => {
            Some(voiceName(value).ok_or_else(|| invalidInput("Voice names a prebuilt voice"))?)
        }
    };
    let style = match field(parameters, input, "style") {
        None => None,
        Some(value) => {
            Some(styleText(value).ok_or_else(|| invalidInput("Style is at most 1000 characters"))?)
        }
    };
    Ok(Speech { text, voice, style })
}

impl GeminiSpeech {
    pub const ID: &'static str = "Gemini-Speech";
    /// The native request: the text as the transcript, the style beside it, the voice in the speech config.
    pub fn body(speech: &Speech) -> Value {
        let mut part = json!({"text":speech.text});
        if let Some(style) = speech.style {
            part["speechMetadata"] = json!({"style":style});
        }
        let mut config = json!({"responseModalities":["AUDIO"]});
        if let Some(voice) = speech.voice {
            config["speechConfig"] = json!({"voiceConfig":{"voice":voice}});
        }
        json!({"contents":[{"role":"user","parts":[part]}],"generationConfig":config})
    }

    /// The request every Gemini TTS model takes: the style as an instruction before the text, the voice prebuilt.
    pub fn instructedBody(speech: &Speech) -> Value {
        let text = match speech.style {
            Some(style) => format!(
                "Read the following aloud in this style: {style}\n\n{}",
                speech.text
            ),
            None => speech.text.to_owned(),
        };
        let mut config = json!({"responseModalities":["AUDIO"]});
        if let Some(voice) = speech.voice {
            config["speechConfig"] =
                json!({"voiceConfig":{"prebuiltVoiceConfig":{"voiceName":voice}}});
        }
        json!({"contents":[{"role":"user","parts":[{"text":text}]}],"generationConfig":config})
    }

    async fn synthesize(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let speech = speech(&binding.binding.parameters, input)?;
        let model = geminiModel(binding.binding.model.as_deref().expect("validated model"))?;
        let url = format!(
            "{}/models/{model}:generateContent",
            geminiBase(&binding.instance.endpoint)
        );
        let secret = self.transport.secret(&binding.instance).await?;
        let client = self.transport.clientFor(&url);
        let limit = binding.binding.maxOutputBytes as usize;
        let structured = keyed(client.post(&url).json(&Self::body(&speech)), &secret)?;
        let response = match send("speech", structured, Some(context), limit).await {
            // A model without the structured style or voice fields rejects the request unrun; the
            // instruction form carries both.
            Err(fault)
                if (speech.style.is_some() || speech.voice.is_some())
                    && fault.code == "capability.http"
                    && fault.params["status"] == 400 =>
            {
                let instructed = keyed(
                    client.post(&url).json(&Self::instructedBody(&speech)),
                    &secret,
                )?;
                send("speech", instructed, Some(context), limit).await?
            }
            result => result?,
        };
        let usage = response["usageMetadata"].clone();
        usageBytes(&usage)?;
        let wave = geminiAudio(&response)?;
        let media = crate::media::inspect(&wave)?;
        if media.contentType != "audio/wav" {
            return Err(invalidOutput("Provider did not return PCM audio"));
        }
        let duration = media.properties["durationMs"].as_u64().unwrap_or(0) as f64 / 1000.0;
        let artifact = publish(
            self.artifacts.as_ref(),
            Self::ID,
            context,
            binding,
            callId,
            &wave,
            "audio/wav",
            media.properties,
        )
        .await?;
        Ok(CapabilityOutput {
            summary: json!({"durationSeconds":duration}),
            data: json!({"audioArtifactId":artifact.id,"durationSeconds":duration}),
            usage,
            artifacts: vec![artifact],
        })
    }
}

/// The audio of a Gemini speech response as a WAV, or the refusal it states.
/// WAV is repacked so its header sizes match; raw 16-bit PCM is wrapped.
pub fn geminiAudio(response: &Value) -> Result<Vec<u8>> {
    if let Some(reason) = response["promptFeedback"]["blockReason"].as_str() {
        return Err(refused("speech", reason));
    }
    let candidate = &response["candidates"][0];
    let part = candidate["content"]["parts"].as_array().and_then(|parts| {
        parts
            .iter()
            .find(|part| part["thought"] != true && part["inlineData"]["data"].is_string())
    });
    let Some(part) = part else {
        return Err(refused(
            "speech",
            candidate["finishReason"].as_str().unwrap_or("NO_AUDIO"),
        ));
    };
    let bytes = decode(&part["inlineData"]["data"])?;
    if bytes.len() > LIMIT_MEDIA_ATTACHMENT_BYTES as usize {
        return Err(invalidOutput(
            "Generated audio exceeds the media size limit",
        ));
    }
    let mime = part["inlineData"]["mimeType"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase();
    if let Some((pcm, rate, channels, bits)) = crate::media::wavePcm(&bytes) {
        return Ok(crate::media::wave(pcm, rate, channels, bits));
    }
    if mime.starts_with("audio/l16") || mime.starts_with("audio/pcm") || mime.is_empty() {
        let rate = mime
            .split(';')
            .filter_map(|item| item.trim().strip_prefix("rate="))
            .find_map(|rate| rate.parse::<u32>().ok())
            .unwrap_or(24_000);
        let pcm = &bytes[..bytes.len() / 2 * 2];
        return Ok(crate::media::wave(pcm, rate, 1, 16));
    }
    Err(invalidOutput("Provider returned audio that is not PCM"))
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiSpeech {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            id: Self::ID.into(),
            version: "1.0.0".into(),
            protocol: Self::ID.into(),
            family: Some("gemini".into()),
            capabilities: vec![SPEECH.into()],
            modelRecipes: None,
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            remoteCancellation: false,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:speech", Self::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != Self::ID {
            return Err(Fault::new(
                "driver.missing",
                "Instance selects a different driver",
            ));
        }
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        checkVersion(resolved, SPEECH, "2.0.0")?;
        checkSpeechParameters(&resolved.binding.parameters)
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        speech(&resolved.binding.parameters, input)?;
        Ok(armillaryCore::stableJson::digest(&json!({
            "driver":Self::ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,
            "input":input,"parameters":resolved.binding.parameters
        })))
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        crate::usage::geminiSpeech(usage)
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        let bound = self.costBound(resolved, input)?.expect("speech bound");
        Ok(bounds(bound.inputTokens, bound.outputTokens))
    }
    fn costBound(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
        let speech = speech(&resolved.binding.parameters, input)?;
        let characters = speech.text.chars().count() as u64;
        // Three characters a second is slower than any voice reads.
        let seconds = characters.div_ceil(3).max(1);
        Ok(Some(CostBound {
            inputTokens: (speech.text.len() + speech.style.map_or(0, str::len)) as u64 + 64,
            outputTokens: seconds * AUDIO_TOKENS_PER_SECOND,
            requests: Default::default(),
            ..Default::default()
        }))
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        self.synthesize(context, resolved, callId, input).await
    }
}

// ---------------------------------------------------------------- video

const VIDEO: &str = "video.generate";
const VIDEO_INPUT: &[&str] = &[
    "prompt",
    "durationSeconds",
    "resolution",
    "aspectRatio",
    "references",
    "firstFrame",
    "lastFrame",
];
const RESOLUTIONS: &[&str] = &["360p", "720p", "1080p", "4k"];
const RATIOS: &[&str] = &["16:9", "9:16"];

/// One video request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Video<'a> {
    pub prompt: &'a str,
    pub seconds: u64,
    pub resolution: &'a str,
    pub ratio: &'a str,
    /// Images in the order they are sent: the first and last frame, or the references.
    pub images: Vec<&'a str>,
}

fn invalidVideoParameters() -> Fault {
    Fault::new("binding.parameters", "Invalid video generation parameters")
}

fn seconds(value: &Value) -> Option<u64> {
    value.as_u64().filter(|seconds| (3..=15).contains(seconds))
}

pub(super) fn checkVideoParameters(parameters: &Value) -> Result<()> {
    let parameters = parameters.as_object().ok_or_else(invalidVideoParameters)?;
    for (key, value) in parameters {
        let valid = match key.as_str() {
            "durationSeconds" => seconds(value).is_some(),
            "resolution" => value.as_str().is_some_and(|v| RESOLUTIONS.contains(&v)),
            "aspectRatio" => value.as_str().is_some_and(|v| RATIOS.contains(&v)),
            _ => false,
        };
        if !valid {
            return Err(invalidVideoParameters().param("parameter", key.clone()));
        }
    }
    Ok(())
}

fn artifactId(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .ok_or_else(|| invalidInput("An image is a Session artifact ID"))
}

/// The request a video input makes with the binding's defaults.
pub fn video<'a>(parameters: &'a Value, input: &'a Value) -> Result<Video<'a>> {
    let object = input
        .as_object()
        .ok_or_else(|| invalidInput("Video generation input is an object"))?;
    if let Some(key) = object
        .keys()
        .find(|key| !VIDEO_INPUT.contains(&key.as_str()))
    {
        return Err(invalidInput("Unsupported video generation field").param("field", key.clone()));
    }
    let prompt = input["prompt"]
        .as_str()
        .filter(|prompt| !prompt.trim().is_empty() && prompt.chars().count() <= 32_000)
        .ok_or_else(|| {
            invalidInput("Video generation requires a prompt of at most 32000 characters")
        })?;
    let seconds = match field(parameters, input, "durationSeconds") {
        None => 10,
        Some(value) => seconds(value).ok_or_else(|| invalidInput("Duration is 3 to 15 seconds"))?,
    };
    let choose = |key: &str, allowed: &[&str], default: &'a str| -> Result<&'a str> {
        match field(parameters, input, key) {
            None => Ok(default),
            Some(value) => value
                .as_str()
                .filter(|value| allowed.contains(value))
                .ok_or_else(|| {
                    invalidInput("Unsupported video option").param("field", key.to_owned())
                }),
        }
    };
    let resolution = choose("resolution", RESOLUTIONS, "720p")?;
    let ratio = choose("aspectRatio", RATIOS, "16:9")?;
    let frames: Vec<&str> = ["firstFrame", "lastFrame"]
        .iter()
        .filter(|key| !input[**key].is_null())
        .map(|key| artifactId(&input[*key]))
        .collect::<Result<_>>()?;
    let references: Vec<&str> = match &input["references"] {
        Value::Null => vec![],
        value => value
            .as_array()
            .filter(|items| !items.is_empty() && items.len() <= 6)
            .ok_or_else(|| invalidInput("References are 1 to 6 Session image artifacts"))?
            .iter()
            .map(artifactId)
            .collect::<Result<_>>()?,
    };
    if !frames.is_empty() && !references.is_empty() {
        return Err(invalidInput(
            "Give either frames or references to one video",
        ));
    }
    if !input["lastFrame"].is_null() && input["firstFrame"].is_null() {
        return Err(invalidInput("A last frame needs a first frame"));
    }
    if frames.len() == 2 && seconds > 10 {
        return Err(invalidInput(
            "A video between two frames is 3 to 10 seconds",
        ));
    }
    let images = if frames.is_empty() {
        references
    } else {
        frames
    };
    Ok(Video {
        prompt,
        seconds,
        resolution,
        ratio,
        images,
    })
}

/// Video output tokens one second takes at a resolution, with a margin over the provider's rate.
pub fn videoTokensPerSecond(resolution: &str) -> u64 {
    match resolution {
        "360p" => 2_400,
        "1080p" => 10_900,
        "4k" => 21_800,
        _ => 7_300,
    }
}

pub(super) async fn checkImages(
    artifacts: &dyn SessionMediaPort,
    context: Option<&SessionContext>,
    images: &[&str],
) -> Result<()> {
    if images.is_empty() {
        return Ok(());
    }
    let context =
        context.ok_or_else(|| invalidInput("Video generation needs an owning Session"))?;
    for id in images {
        let reference = artifacts.describe(&context.sessionId, id).await?;
        crate::media::require(&reference, IMAGES)?;
    }
    Ok(())
}

/// The video of a finished interaction: the MP4 bytes of its model output.
pub fn interactionVideo(interaction: &Value) -> Result<Vec<u8>> {
    let video = interaction["steps"].as_array().and_then(|steps| {
        steps
            .iter()
            .filter(|step| step["type"] == "model_output")
            .flat_map(|step| step["content"].as_array().into_iter().flatten())
            .find(|content| content["type"] == "video" && content["data"].is_string())
    });
    match video {
        Some(content) => decode(&content["data"]),
        None => Err(refused("video", "NO_VIDEO")),
    }
}

/// The fault of an interaction that ended without a video.
fn interactionFailure(interaction: &Value) -> Fault {
    let errors = interaction["errors"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let text = serde_json::to_string(&errors).unwrap_or_default();
    if text.contains("RESOURCE_EXHAUSTED") {
        return Fault::new(
            "capability.unavailable",
            "Video provider quota is exhausted",
        );
    }
    if text.to_ascii_lowercase().contains("safety") || text.contains("PROHIBITED") {
        return refused("video", "SAFETY");
    }
    let detail = errors
        .first()
        .and_then(|error| error["message"].as_str())
        .unwrap_or("");
    Fault::new("capability.output", "The video interaction failed")
        .param(
            "status",
            interaction["status"].as_str().unwrap_or("").to_owned(),
        )
        .param("detail", detail.chars().take(300).collect::<String>())
}

impl GeminiVideo {
    pub const ID: &'static str = "Gemini-Video";
    /// The native request: the prompt, then the frames or references, in the background.
    pub fn body(model: &str, video: &Video, images: &[(ArtifactRef, Vec<u8>)]) -> Value {
        let mut input = vec![json!({"type":"text","text":video.prompt})];
        input.extend(images.iter().map(|(reference, bytes)| {
            json!({"type":"image","mime_type":reference.mediaType,"data":STANDARD.encode(bytes)})
        }));
        json!({
            "model":model,"input":input,
            "response_format":{"type":"video","aspect_ratio":video.ratio,"resolution":video.resolution,
                "duration":format!("{}s",video.seconds)},
            "background":true,"store":true
        })
    }

    async fn generate(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let video = video(&binding.binding.parameters, input)?;
        let model = geminiModel(binding.binding.model.as_deref().expect("validated model"))?;
        let mut images = Vec::with_capacity(video.images.len());
        for id in &video.images {
            let (reference, bytes) = self
                .artifacts
                .read(
                    &context.sessionId,
                    id,
                    LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
                )
                .await?;
            crate::media::require(&reference, IMAGES)?;
            images.push((reference, bytes));
        }
        let base = geminiBase(&binding.instance.endpoint);
        let url = format!("{base}/interactions");
        let secret = self.transport.secret(&binding.instance).await?;
        let client = self.transport.clientFor(&url);
        let created = send(
            "video",
            keyed(
                client.post(&url).json(&Self::body(model, &video, &images)),
                &secret,
            )?,
            Some(context),
            binding.binding.maxOutputBytes as usize,
        )
        .await?;
        let id = created["id"]
            .as_str()
            .filter(|id| {
                !id.is_empty()
                    && id.len() <= 256
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            })
            .ok_or_else(|| invalidOutput("Video provider returned no interaction ID"))?
            .to_owned();
        let at = format!("{url}/{id}");
        let mut interaction = created;
        loop {
            match interaction["status"].as_str() {
                Some("completed") => break,
                Some("in_progress") | None => {}
                Some(_) => return Err(interactionFailure(&interaction)),
            }
            tokio::select! {
                () = context.control.cancel.cancelled() => {
                    let cancel = format!("{at}/cancel");
                    if let Ok(request) = keyed(client.post(&cancel).json(&json!({})), &secret) {
                        let _ = request.send().await;
                    }
                    return Err(Fault::cancelled());
                }
                () = tokio::time::sleep(POLL) => {}
            }
            interaction = send(
                "video",
                keyed(client.get(&at), &secret)?,
                Some(context),
                VIDEO_RESPONSE_BYTES,
            )
            .await?;
        }
        let usage = interaction["usage"].clone();
        usageBytes(&usage)?;
        let bytes = interactionVideo(&interaction)?;
        // The provider keeps a stored interaction until it is deleted.
        if let Ok(request) = keyed(client.delete(&at), &secret) {
            let _ = request.send().await;
        }
        if bytes.len() > LIMIT_ARTIFACT_BYTES as usize {
            return Err(invalidOutput(
                "Generated video exceeds the artifact size limit",
            ));
        }
        let media = crate::media::inspectVideo(&bytes)?;
        let duration = media.properties["durationMs"]
            .as_u64()
            .map_or(video.seconds as f64, |ms| ms as f64 / 1000.0);
        let artifact = publish(
            self.artifacts.as_ref(),
            Self::ID,
            context,
            binding,
            callId,
            &bytes,
            media.contentType,
            media.properties,
        )
        .await?;
        Ok(CapabilityOutput {
            summary: json!({"durationSeconds":duration}),
            data: json!({"videoArtifactId":artifact.id,"durationSeconds":duration}),
            usage,
            artifacts: vec![artifact],
        })
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiVideo {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            id: Self::ID.into(),
            version: "1.0.0".into(),
            protocol: Self::ID.into(),
            family: Some("gemini".into()),
            capabilities: vec![VIDEO.into()],
            modelRecipes: None,
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            remoteCancellation: false,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:video", Self::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != Self::ID {
            return Err(Fault::new(
                "driver.missing",
                "Instance selects a different driver",
            ));
        }
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        checkVersion(resolved, VIDEO, "1.0.0")?;
        checkVideoParameters(&resolved.binding.parameters)
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        video(&resolved.binding.parameters, input)?;
        Ok(armillaryCore::stableJson::digest(&json!({
            "driver":Self::ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,
            "input":input,"parameters":resolved.binding.parameters
        })))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        let video = video(&Value::Null, input)?;
        checkImages(self.artifacts.as_ref(), context, &video.images).await
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        crate::usage::geminiVideo(usage)
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        let bound = self.costBound(resolved, input)?.expect("video bound");
        Ok(bounds(bound.inputTokens, bound.outputTokens))
    }
    fn costBound(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
        let video = video(&resolved.binding.parameters, input)?;
        Ok(Some(CostBound {
            inputTokens: video.prompt.len() as u64 + video.images.len() as u64 * IMAGE_TOKENS,
            outputTokens: video.seconds * videoTokensPerSecond(video.resolution),
            requests: Default::default(),
            ..Default::default()
        }))
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        self.generate(context, resolved, callId, input).await
    }
}
