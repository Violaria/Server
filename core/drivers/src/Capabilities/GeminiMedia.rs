//! Gemini speech and video generation. The audio or video becomes a Session artifact.
use super::Images::{GeminiBase, GeminiModel};
use super::*;
use ArmillaryProtocol::{ArtifactRef, GatewayUsage, LimitArtifactBytes, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::{RemoteCapabilityDriver, SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::RequestBuilder;
use std::time::Duration;

pub(super) const ImageTypes: &[&str] = &["image/png", "image/jpeg"];
/// The error body read to explain a rejected request.
const ErrorBytes: usize = 64 * 1024;
const Refusals: &[u16] = &[403, 404, 429, 503];
/// Audio tokens Gemini counts for one second of speech.
const AudioTokensPerSecond: u64 = 25;
/// Input tokens reserved for one image sent to a video model.
const ImageTokens: u64 = 2_000;
/// How long a video interaction waits between polls.
const Poll: Duration = Duration::from_secs(5);
/// A base64 video at the artifact limit, with room for the interaction around it.
const VideoResponseBytes: usize = (LimitArtifactBytes as usize) / 3 * 4 + 1024 * 1024;

pub struct GeminiSpeech {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

pub struct GeminiVideo {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn Refused(Kind: &str, Reason: &str) -> Fault {
    Fault::New(
        &format!("{Kind}.refused"),
        "The provider refused to generate the media",
    )
    .Param("Reason", Reason.to_owned())
}

pub(super) fn Bounds(Input: u64, Output: u64) -> Vec<QuotaBound> {
    [("Input", Input), ("Output", Output)]
        .into_iter()
        .map(|(Metric, Quantity)| QuotaBound {
            Metric: Metric.into(),
            Unit: "Token".into(),
            Currency: None,
            Quantity: Quantity.to_string(),
        })
        .collect()
}

pub(super) fn CheckVersion(Resolved: &ResolvedCapability, Id: &str, Version: &str) -> Result<()> {
    let Capability = &Resolved.Capability;
    if Capability.Id != Id
        || Capability.Version != Version
        || Capability.Streaming
        || Capability.SideEffect != SideEffect::None
    {
        return Err(Fault::New(
            "Capability.Unsupported",
            "Driver does not implement this capability version or effect",
        ));
    }
    if Resolved.Binding.Model.as_deref().is_none_or(str::is_empty) {
        return Err(Fault::New("Binding.Model", "This driver requires a model"));
    }
    Ok(())
}

/// The call input's value of `key`, or the binding's default.
fn Field<'a>(Parameters: &'a Value, Input: &'a Value, Key: &str) -> Option<&'a Value> {
    Some(&Input[Key])
        .filter(|Value| !Value.is_null())
        .or_else(|| Some(&Parameters[Key]).filter(|Value| !Value.is_null()))
}

/// A rejected response: the documented refusal, or the provider's error message as a parameter.
async fn Rejection(Kind: &str, Response: reqwest::Response) -> Fault {
    let Fault = crate::Transport::ResponseFailure(
        &Response,
        Refusals,
        "Capability.Http",
        "Media provider rejected the request",
    );
    let Body = BoundedBody(Response, ErrorBytes)
        .await
        .ok()
        .and_then(|Bytes| serde_json::from_slice::<Value>(&Bytes).ok())
        .unwrap_or(Value::Null);
    let Error = &Body["error"];
    if Error["status"] == "INVALID_ARGUMENT"
        && Error["message"]
            .as_str()
            .is_some_and(|Message| Message.to_ascii_lowercase().contains("safety"))
    {
        return Refused(Kind, "SAFETY");
    }
    match Error["message"].as_str() {
        Some(Message) => Fault.Param("Detail", Message.chars().take(300).collect::<String>()),
        None => Fault,
    }
}

pub(super) async fn Send(
    Kind: &str,
    Request: RequestBuilder,
    Context: Option<&SessionContext>,
    Limit: usize,
) -> Result<Value> {
    if Context.is_some_and(|Context| Context.Control.Cancel.is_cancelled()) {
        return Err(Fault::Cancelled());
    }
    let Response = Request.send().await.map_err(|Error| {
        crate::Transport::RequestFailure(
            Error,
            "Capability.Unavailable",
            "Media provider is unavailable",
        )
    })?;
    if !Response.status().is_success() {
        return Err(Rejection(Kind, Response).await);
    }
    let Bytes = BoundedBody(Response, Limit).await?;
    serde_json::from_slice(&Bytes)
        .map_err(|_| InvalidOutput("Media provider returned invalid JSON"))
}

pub(super) fn Keyed(Request: RequestBuilder, Secret: &Option<String>) -> Result<RequestBuilder> {
    Ok(match Secret {
        Some(Secret) => Request.header("x-goog-api-key", crate::Native::SecretHeader(Secret)?),
        None => Request,
    })
}

fn Decode(Data: &Value) -> Result<Vec<u8>> {
    Data.as_str()
        .and_then(|Data| STANDARD.decode(Data).ok())
        .ok_or_else(|| InvalidOutput("Provider returned undecodable media"))
}

pub(super) fn UsageBytes(Usage: &Value) -> Result<()> {
    if ArmillaryServerPorts::StableJson::ToVec(Usage)
        .map_err(|_| InvalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(InvalidOutput("Usage exceeds its byte limit"));
    }
    Ok(())
}

pub(super) async fn Publish(
    Artifacts: &dyn SessionMediaPort,
    Provider: &str,
    Context: &SessionContext,
    Binding: &ResolvedCapability,
    CallId: &str,
    Bytes: &[u8],
    Media: crate::Media::Media,
) -> Result<ArtifactRef> {
    Artifacts
        .PublishMedia(
            &Context.SessionId,
            Bytes,
            Media.ContentType,
            json!({"Kind":"MediaResult","Provider":Provider,"RunId":Context.RunId,"CallId":CallId,
               "Binding":Binding.Binding.Id,"Revision":Binding.Binding.Revision,
               "OutputIndex":0,"Format":Media.Properties}),
        )
        .await
}

// ---------------------------------------------------------------- speech

const SpeechCapability: &str = "Audio.Synthesize";
const SpeechInput: &[&str] = &["Text", "Language", "Voice", "Style"];

/// One synthesis request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Speech<'a> {
    pub Text: &'a str,
    pub Voice: Option<&'a str>,
    pub Style: Option<&'a str>,
}

fn InvalidSpeechParameters() -> Fault {
    Fault::New("Binding.Parameters", "Invalid speech parameters")
}

fn VoiceName(Value: &Value) -> Option<&str> {
    Value.as_str().filter(|Voice| {
        !Voice.is_empty()
            && Voice.len() <= 64
            && Voice.starts_with(|C: char| C.is_ascii_alphabetic())
            && Voice
                .chars()
                .all(|C| C.is_ascii_alphanumeric() || C == '_' || C == '-')
    })
}

fn StyleText(Value: &Value) -> Option<&str> {
    Value
        .as_str()
        .filter(|Style| !Style.trim().is_empty() && Style.chars().count() <= 1000)
}

fn CheckSpeechParameters(Parameters: &Value) -> Result<()> {
    let Parameters = Parameters.as_object().ok_or_else(InvalidSpeechParameters)?;
    for (Key, Value) in Parameters {
        let Valid = match Key.as_str() {
            "Voice" => VoiceName(Value).is_some(),
            "Style" => StyleText(Value).is_some(),
            _ => false,
        };
        if !Valid {
            return Err(InvalidSpeechParameters().Param("Parameter", Key.clone()));
        }
    }
    Ok(())
}

/// The request a synthesis input makes with the binding's defaults.
pub fn ParseSpeech<'a>(Parameters: &'a Value, Input: &'a Value) -> Result<Speech<'a>> {
    let Object = Input
        .as_object()
        .ok_or_else(|| InvalidInput("Synthesis input is an object"))?;
    if let Some(Key) = Object
        .keys()
        .find(|Key| !SpeechInput.contains(&Key.as_str()))
    {
        return Err(InvalidInput("Unsupported synthesis field").Param("Field", Key.clone()));
    }
    let Text = Input["Text"]
        .as_str()
        .filter(|Text| !Text.trim().is_empty() && Text.chars().count() <= 4096)
        .ok_or_else(|| {
            InvalidInput("Synthesis requires nonempty text of at most 4096 characters")
        })?;
    if !Input["Language"].is_null()
        && !matches!(
            Input["Language"].as_str(),
            Some("zh" | "en" | "ja" | "ko" | "auto")
        )
    {
        return Err(InvalidInput("Choose a supported speech language"));
    }
    let Voice = match Field(Parameters, Input, "Voice") {
        None => None,
        Some(Value) => {
            Some(VoiceName(Value).ok_or_else(|| InvalidInput("Voice names a prebuilt voice"))?)
        }
    };
    let Style = match Field(Parameters, Input, "Style") {
        None => None,
        Some(Value) => {
            Some(StyleText(Value).ok_or_else(|| InvalidInput("Style is at most 1000 characters"))?)
        }
    };
    Ok(Speech { Text, Voice, Style })
}

impl GeminiSpeech {
    pub const Id: &'static str = "Gemini-Speech";
    /// The native request: the text as the transcript, the style beside it, the voice in the speech config.
    pub fn Body(Speech: &Speech) -> Value {
        let mut Part = json!({"text":Speech.Text});
        if let Some(Style) = Speech.Style {
            Part["speechMetadata"] = json!({"style":Style});
        }
        let mut Config = json!({"responseModalities":["AUDIO"]});
        if let Some(Voice) = Speech.Voice {
            Config["speechConfig"] = json!({"voiceConfig":{"voice":Voice}});
        }
        json!({"contents":[{"role":"user","parts":[Part]}],"generationConfig":Config})
    }

    /// The request every Gemini TTS model takes: the style as an instruction before the text, the voice prebuilt.
    pub fn InstructedBody(Speech: &Speech) -> Value {
        let Text = match Speech.Style {
            Some(Style) => format!(
                "Read the following aloud in this style: {Style}\n\n{}",
                Speech.Text
            ),
            None => Speech.Text.to_owned(),
        };
        let mut Config = json!({"responseModalities":["AUDIO"]});
        if let Some(Voice) = Speech.Voice {
            Config["speechConfig"] =
                json!({"voiceConfig":{"prebuiltVoiceConfig":{"voiceName":Voice}}});
        }
        json!({"contents":[{"role":"user","parts":[{"text":Text}]}],"generationConfig":Config})
    }

    async fn Synthesize(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Speech = ParseSpeech(&Binding.Binding.Parameters, Input)?;
        let Model = GeminiModel(Binding.Binding.Model.as_deref().expect("validated model"))?;
        let Url = format!(
            "{}/models/{Model}:generateContent",
            GeminiBase(&Binding.Instance.Endpoint)
        );
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        let Client = self.Transport.ClientFor(&Url);
        let Limit = Binding.Binding.MaxOutputBytes as usize;
        let Structured = Keyed(Client.post(&Url).json(&Self::Body(&Speech)), &Secret)?;
        let Response = match Send("speech", Structured, Some(Context), Limit).await {
            // A model without the structured style or voice fields rejects the request unrun; the
            // instruction form carries both.
            Err(Fault)
                if (Speech.Style.is_some() || Speech.Voice.is_some())
                    && Fault.Code == "Capability.Http"
                    && Fault.Params["Status"] == 400 =>
            {
                let Instructed = Keyed(
                    Client.post(&Url).json(&Self::InstructedBody(&Speech)),
                    &Secret,
                )?;
                Send("speech", Instructed, Some(Context), Limit).await?
            }
            Result => Result?,
        };
        let Usage = Response["usageMetadata"].clone();
        UsageBytes(&Usage)?;
        let Wave = GeminiAudio(&Response)?;
        let Media = crate::Media::Inspect(&Wave)?;
        if Media.ContentType != "audio/wav" {
            return Err(InvalidOutput("Provider did not return PCM audio"));
        }
        let Duration = Media.Properties["DurationMs"]
            .as_u64()
            .ok_or_else(|| InvalidOutput("Missing audio duration"))? as f64
            / 1000.0;
        let Artifact = Publish(
            self.Artifacts.as_ref(),
            Self::Id,
            Context,
            Binding,
            CallId,
            &Wave,
            Media,
        )
        .await?;
        Ok(CapabilityOutput {
            Summary: json!({"DurationSeconds":Duration}),
            Data: json!({"AudioArtifactId":Artifact.Id,"DurationSeconds":Duration}),
            Usage,
            Artifacts: vec![Artifact],
        })
    }
}

/// The audio of a Gemini speech response as a WAV, or the refusal it states.
/// WAV is repacked so its header sizes match; raw 16-bit PCM is wrapped.
pub fn GeminiAudio(Response: &Value) -> Result<Vec<u8>> {
    if let Some(Reason) = Response["promptFeedback"]["blockReason"].as_str() {
        return Err(Refused("speech", Reason));
    }
    let Candidate = &Response["candidates"][0];
    let Part = Candidate["content"]["parts"].as_array().and_then(|Parts| {
        Parts
            .iter()
            .find(|Part| Part["thought"] != true && Part["inlineData"]["data"].is_string())
    });
    let Some(Part) = Part else {
        return Err(Refused(
            "speech",
            crate::TextOr(&Candidate["finishReason"], "NO_AUDIO"),
        ));
    };
    let Bytes = Decode(&Part["inlineData"]["data"])?;
    if Bytes.len() > LimitMediaAttachmentBytes as usize {
        return Err(InvalidOutput(
            "Generated audio exceeds the media size limit",
        ));
    }
    let Mime = crate::OptionalText(&Part["inlineData"]["mimeType"]).to_ascii_lowercase();
    if let Some((Pcm, Rate, Channels, Bits)) = crate::Media::WavePcm(&Bytes) {
        return Ok(crate::Media::Wave(Pcm, Rate, Channels, Bits));
    }
    if Mime.starts_with("audio/l16") || Mime.starts_with("audio/pcm") || Mime.is_empty() {
        let Rate = match Mime
            .split(';')
            .filter_map(|Item| Item.trim().strip_prefix("rate="))
            .find_map(|Rate| Rate.parse::<u32>().ok())
        {
            Some(Explicit) => Explicit,
            // PCM without a rate uses the provider sample rate.
            None => 24_000,
        };
        let Pcm = &Bytes[..Bytes.len() / 2 * 2];
        return Ok(crate::Media::Wave(Pcm, Rate, 1, 16));
    }
    Err(InvalidOutput("Provider returned audio that is not PCM"))
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiSpeech {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            Id: Self::Id.into(),
            Version: "1.0.0".into(),
            Protocol: Self::Id.into(),
            Family: Some("Gemini".into()),
            Capabilities: vec![SpeechCapability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: false,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:speech", Self::Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != Self::Id {
            return Err(Fault::New(
                "Driver.Missing",
                "Instance selects a different driver",
            ));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        CheckVersion(Resolved, SpeechCapability, "2.0.0")?;
        CheckSpeechParameters(&Resolved.Binding.Parameters)
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        ParseSpeech(&Resolved.Binding.Parameters, Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input,"Parameters":Resolved.Binding.Parameters
        })))
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::GeminiSpeech(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self.CostBound(Resolved, Input)?.expect("speech bound");
        Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Speech = ParseSpeech(&Resolved.Binding.Parameters, Input)?;
        let Characters = Speech.Text.chars().count() as u64;
        // Three characters a second is slower than any voice reads.
        let Seconds = Characters.div_ceil(3).max(1);
        Ok(Some(CostBound {
            InputTokens: (Speech.Text.len() + Speech.Style.map_or(0, str::len)) as u64 + 64,
            OutputTokens: Seconds * AudioTokensPerSecond,
            Requests: Default::default(),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        self.Synthesize(Context, Resolved, CallId, Input).await
    }
}

// ---------------------------------------------------------------- video

const VideoCapability: &str = "Video.Generate";
const VideoInput: &[&str] = &[
    "Prompt",
    "DurationSeconds",
    "Resolution",
    "AspectRatio",
    "References",
    "FirstFrame",
    "LastFrame",
];
const Resolutions: &[&str] = &["360p", "720p", "1080p", "4k"];
const Ratios: &[&str] = &["16:9", "9:16"];

/// One video request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Video<'a> {
    pub Prompt: &'a str,
    pub Seconds: u64,
    pub Resolution: &'a str,
    pub Ratio: &'a str,
    /// Images in the order they are sent: the first and last frame, or the references.
    pub Images: Vec<&'a str>,
}

fn InvalidVideoParameters() -> Fault {
    Fault::New("Binding.Parameters", "Invalid video generation parameters")
}

fn Seconds(Value: &Value) -> Option<u64> {
    Value.as_u64().filter(|Seconds| (3..=15).contains(Seconds))
}

pub(super) fn CheckVideoParameters(Parameters: &Value) -> Result<()> {
    let Parameters = Parameters.as_object().ok_or_else(InvalidVideoParameters)?;
    for (Key, Value) in Parameters {
        let Valid = match Key.as_str() {
            "DurationSeconds" => Seconds(Value).is_some(),
            "Resolution" => Value.as_str().is_some_and(|V| Resolutions.contains(&V)),
            "AspectRatio" => Value.as_str().is_some_and(|V| Ratios.contains(&V)),
            _ => false,
        };
        if !Valid {
            return Err(InvalidVideoParameters().Param("Parameter", Key.clone()));
        }
    }
    Ok(())
}

fn ArtifactId(Value: &Value) -> Result<&str> {
    Value
        .as_str()
        .filter(|Id| !Id.is_empty() && Id.len() <= 128)
        .ok_or_else(|| InvalidInput("An image is a Session artifact ID"))
}

/// The request a video input makes with the binding's defaults.
pub fn ParseVideo<'a>(Parameters: &'a Value, Input: &'a Value) -> Result<Video<'a>> {
    let Object = Input
        .as_object()
        .ok_or_else(|| InvalidInput("Video generation input is an object"))?;
    if let Some(Key) = Object
        .keys()
        .find(|Key| !VideoInput.contains(&Key.as_str()))
    {
        return Err(InvalidInput("Unsupported video generation field").Param("Field", Key.clone()));
    }
    let Prompt = Input["Prompt"]
        .as_str()
        .filter(|Prompt| !Prompt.trim().is_empty() && Prompt.chars().count() <= 32_000)
        .ok_or_else(|| {
            InvalidInput("Video generation requires a prompt of at most 32000 characters")
        })?;
    let Seconds = match Field(Parameters, Input, "DurationSeconds") {
        None => 10,
        Some(Value) => Seconds(Value).ok_or_else(|| InvalidInput("Duration is 3 to 15 seconds"))?,
    };
    let Choose = |Key: &str, Allowed: &[&str], Default: &'a str| -> Result<&'a str> {
        match Field(Parameters, Input, Key) {
            None => Ok(Default),
            Some(Value) => Value
                .as_str()
                .filter(|Value| Allowed.contains(Value))
                .ok_or_else(|| {
                    InvalidInput("Unsupported video option").Param("Field", Key.to_owned())
                }),
        }
    };
    let Resolution = Choose("Resolution", Resolutions, "720p")?;
    let Ratio = Choose("AspectRatio", Ratios, "16:9")?;
    let Frames: Vec<&str> = ["FirstFrame", "LastFrame"]
        .iter()
        .filter(|Key| !Input[**Key].is_null())
        .map(|Key| ArtifactId(&Input[*Key]))
        .collect::<Result<_>>()?;
    let References: Vec<&str> = match &Input["References"] {
        Value::Null => vec![],
        Value => Value
            .as_array()
            .filter(|Items| !Items.is_empty() && Items.len() <= 6)
            .ok_or_else(|| InvalidInput("References are 1 to 6 Session image artifacts"))?
            .iter()
            .map(ArtifactId)
            .collect::<Result<_>>()?,
    };
    if !Frames.is_empty() && !References.is_empty() {
        return Err(InvalidInput(
            "Give either frames or references to one video",
        ));
    }
    if !Input["LastFrame"].is_null() && Input["FirstFrame"].is_null() {
        return Err(InvalidInput("A last frame needs a first frame"));
    }
    if Frames.len() == 2 && Seconds > 10 {
        return Err(InvalidInput(
            "A video between two frames is 3 to 10 seconds",
        ));
    }
    let Images = if Frames.is_empty() {
        References
    } else {
        Frames
    };
    Ok(Video {
        Prompt,
        Seconds,
        Resolution,
        Ratio,
        Images,
    })
}

/// Video output tokens one second takes at a resolution, with a margin over the provider's rate.
pub fn VideoTokensPerSecond(Resolution: &str) -> u64 {
    match Resolution {
        "360p" => 2_400,
        "1080p" => 10_900,
        "4k" => 21_800,
        _ => 7_300,
    }
}

pub(super) async fn CheckImages(
    Artifacts: &dyn SessionMediaPort,
    Context: Option<&SessionContext>,
    Images: &[&str],
) -> Result<()> {
    if Images.is_empty() {
        return Ok(());
    }
    let Context =
        Context.ok_or_else(|| InvalidInput("Video generation needs an owning Session"))?;
    for Id in Images {
        let Reference = Artifacts.Describe(&Context.SessionId, Id).await?;
        crate::Media::Require(&Reference, ImageTypes)?;
    }
    Ok(())
}

/// The video of a finished interaction: the MP4 bytes of its model output.
pub fn InteractionVideo(Interaction: &Value) -> Result<Vec<u8>> {
    let Video = Interaction["steps"].as_array().and_then(|Steps| {
        Steps
            .iter()
            .filter(|Step| Step["type"] == "model_output")
            .flat_map(|Step| Step["content"].as_array().into_iter().flatten())
            .find(|Content| Content["type"] == "video" && Content["data"].is_string())
    });
    match Video {
        Some(Content) => Decode(&Content["data"]),
        None => Err(Refused("video", "NO_VIDEO")),
    }
}

/// The fault of an interaction that ended without a video.
fn InteractionFailure(Interaction: &Value) -> Fault {
    let Errors = Interaction["errors"]
        .as_array()
        .map_or_else(Default::default, Clone::clone);
    let Text = serde_json::to_string(&Errors).expect("JSON values serialize");
    if Text.contains("RESOURCE_EXHAUSTED") {
        return Fault::New(
            "Capability.Unavailable",
            "Video provider quota is exhausted",
        );
    }
    if Text.to_ascii_lowercase().contains("safety") || Text.contains("PROHIBITED") {
        return Refused("video", "SAFETY");
    }
    let Detail = Errors
        .first()
        .and_then(|Error| Error["message"].as_str())
        .unwrap_or("");
    Fault::New("Capability.Output", "The video interaction failed")
        .Param(
            "Status",
            crate::OptionalText(&Interaction["status"]).to_owned(),
        )
        .Param("Detail", Detail.chars().take(300).collect::<String>())
}

impl GeminiVideo {
    pub const Id: &'static str = "Gemini-Video";
    /// The native request: the prompt, then the frames or references, in the background.
    pub fn Body(Model: &str, Video: &Video, Images: &[(ArtifactRef, Vec<u8>)]) -> Value {
        let mut Input = vec![json!({"type":"text","text":Video.Prompt})];
        Input.extend(Images.iter().map(|(Reference, Bytes)| {
            json!({"type":"image","mime_type":Reference.MediaType,"data":STANDARD.encode(Bytes)})
        }));
        json!({
            "model":Model,"input":Input,
            "response_format":{"type":"video","aspect_ratio":Video.Ratio,"resolution":Video.Resolution,
                "duration":format!("{}s",Video.Seconds)},
            "background":true,"store":true
        })
    }

    fn Interaction(Binding: &ResolvedCapability, Id: &str) -> Result<String> {
        if Id.is_empty()
            || Id.len() > 256
            || matches!(Id, "." | "..")
            || !Id
                .bytes()
                .all(|B| B.is_ascii_alphanumeric() || b"-_.".contains(&B))
        {
            return Err(InvalidOutput("Invalid video interaction ID"));
        }
        Ok(format!(
            "{}/interactions/{Id}",
            GeminiBase(&Binding.Instance.Endpoint)
        ))
    }
}

#[async_trait::async_trait]
impl RemoteCapabilityDriver for GeminiVideo {
    async fn Submit(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        Input: &Value,
    ) -> Result<String> {
        self.Validate(Binding)?;
        let Video = ParseVideo(&Binding.Binding.Parameters, Input)?;
        let Model = GeminiModel(Binding.Binding.Model.as_deref().expect("validated model"))?;
        let mut Images = Vec::with_capacity(Video.Images.len());
        for Id in &Video.Images {
            let (Reference, Bytes) = self
                .Artifacts
                .Read(&Context.SessionId, Id, LimitMediaAttachmentBytes as usize)
                .await?;
            crate::Media::Require(&Reference, ImageTypes)?;
            Images.push((Reference, Bytes));
        }
        let Base = GeminiBase(&Binding.Instance.Endpoint);
        let Url = format!("{Base}/interactions");
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        let Client = self.Transport.ClientFor(&Url);
        let Created = Send(
            "video",
            Keyed(
                Client.post(&Url).json(&Self::Body(Model, &Video, &Images)),
                &Secret,
            )?,
            Some(Context),
            Binding.Binding.MaxOutputBytes as usize,
        )
        .await?;
        let Id = Created["id"]
            .as_str()
            .ok_or_else(|| InvalidOutput("Video provider returned no interaction ID"))?;
        Self::Interaction(Binding, Id)?;
        Ok(Id.to_owned())
    }
    async fn Cancel(&self, Binding: &ResolvedCapability, Id: &str) -> Result<()> {
        let Url = format!("{}/cancel", Self::Interaction(Binding, Id)?);
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        Keyed(
            self.Transport.ClientFor(&Url).post(&Url).json(&json!({})),
            &Secret,
        )?
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| Fault::New("Capability.Unavailable", "Video cancellation failed"))?;
        Ok(())
    }
    async fn Completed(&self, Binding: &ResolvedCapability, Id: &str) {
        if let Ok(At) = Self::Interaction(Binding, Id)
            && let Ok(Secret) = self.Transport.Secret(&Binding.Instance).await
            && let Ok(Request) = Keyed(self.Transport.ClientFor(&At).delete(&At), &Secret)
        {
            if Request.send().await.is_err() {
                eprintln!("Media cancellation failed");
            }
        }
    }
    async fn Retrieve(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
        Id: &str,
        Observer: &dyn ArmillaryServerPorts::CapabilityUsageSink,
    ) -> Result<CapabilityOutput> {
        let Video = ParseVideo(&Binding.Binding.Parameters, Input)?;
        let At = Self::Interaction(Binding, Id)?;
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        let Client = self.Transport.ClientFor(&At);
        let Interaction = loop {
            let State = Send(
                "video",
                Keyed(Client.get(&At), &Secret)?,
                Some(Context),
                VideoResponseBytes,
            )
            .await?;
            if State["id"].as_str() != Some(Id) {
                return Err(InvalidOutput("Video interaction ID mismatch"));
            }
            match State["status"].as_str() {
                Some("completed") => break State,
                Some("in_progress" | "queued") => {}
                _ => return Err(InteractionFailure(&State)),
            }
            tokio::select! {
                ()=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()),
                ()=tokio::time::sleep(Poll)=>{}
            }
        };
        let Usage = Interaction["usage"].clone();
        UsageBytes(&Usage)?;
        Observer.Observe(&self.NativeUsage(&Usage)).await?;
        let Bytes = InteractionVideo(&Interaction)?;
        if Bytes.len() > LimitArtifactBytes as usize {
            return Err(InvalidOutput(
                "Generated video exceeds the artifact size limit",
            ));
        }
        let Media = crate::Media::InspectVideo(&Bytes)?;
        let Duration = Media.Properties["DurationMs"]
            .as_u64()
            .map_or(Video.Seconds as f64, |Ms| Ms as f64 / 1000.0);
        let Artifact = Publish(
            self.Artifacts.as_ref(),
            Self::Id,
            Context,
            Binding,
            CallId,
            &Bytes,
            Media,
        )
        .await?;
        Ok(CapabilityOutput {
            Summary: json!({"DurationSeconds":Duration}),
            Data: json!({"VideoArtifactId":Artifact.Id,"DurationSeconds":Duration}),
            Usage,
            Artifacts: vec![Artifact],
        })
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiVideo {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            Id: Self::Id.into(),
            Version: "1.0.0".into(),
            Protocol: Self::Id.into(),
            Family: Some("Gemini".into()),
            Capabilities: vec![VideoCapability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: true,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:checkpointed-video", Self::Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != Self::Id {
            return Err(Fault::New(
                "Driver.Missing",
                "Instance selects a different driver",
            ));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        CheckVersion(Resolved, VideoCapability, "1.0.0")?;
        CheckVideoParameters(&Resolved.Binding.Parameters)
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        ParseVideo(&Resolved.Binding.Parameters, Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input,"Parameters":Resolved.Binding.Parameters
        })))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Video = ParseVideo(&Value::Null, Input)?;
        CheckImages(self.Artifacts.as_ref(), Context, &Video.Images).await
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::GeminiVideo(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self.CostBound(Resolved, Input)?.expect("video bound");
        Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Video = ParseVideo(&Resolved.Binding.Parameters, Input)?;
        Ok(Some(CostBound {
            InputTokens: Video.Prompt.len() as u64 + Video.Images.len() as u64 * ImageTokens,
            OutputTokens: Video.Seconds * VideoTokensPerSecond(Video.Resolution),
            Requests: Default::default(),
            ..Default::default()
        }))
    }
    fn Remote(&self) -> Option<&dyn RemoteCapabilityDriver> {
        Some(self)
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        _: &ResolvedCapability,
        _: &str,
        _: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::New(
            "Gateway.DispatchRequired",
            "Video requires a checkpointed gateway attempt",
        ))
    }
}
