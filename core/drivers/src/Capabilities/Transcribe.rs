//! Speech recognition by Gemini and OpenAI: a Session WAV artifact becomes its transcript.
use super::GeminiMedia::{Bounds, CheckVersion, Keyed, UsageBytes};
use super::Images::{GeminiBase, GeminiModel};
use super::*;
use ArmillaryProtocol::{ArtifactRef, GatewayUsage, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

const Transcribe: &str = "Audio.Transcribe";
const AudioTypes: &[&str] = &["audio/wav"];
/// The longest WAV an attachment can hold: 8 kHz, 8-bit mono.
const LongestSeconds: u64 = LimitMediaAttachmentBytes / 8_000 + 1;
/// Audio tokens Gemini counts for one second of input.
const AudioTokensPerSecond: u64 = 25;
/// The transcript tokens a Gemini request may produce.
const TranscriptTokens: u64 = 16_384;
/// The language reported when the provider names none.
const Undetermined: &str = "und";

pub struct GeminiTranscribe {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

pub struct OpenAiTranscribe {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn ArtifactId(Input: &Value) -> Result<&str> {
    let Object = Input
        .as_object()
        .ok_or_else(|| InvalidInput("Transcription input is an object"))?;
    if Object.keys().any(|Key| Key != "ArtifactId") {
        return Err(InvalidInput("Transcription takes only an artifact ID"));
    }
    Input["ArtifactId"]
        .as_str()
        .filter(|Id| !Id.is_empty() && Id.len() <= 128)
        .ok_or_else(|| InvalidInput("Transcription requires a Session WAV artifact"))
}

async fn Audio(
    Artifacts: &dyn SessionMediaPort,
    Context: &SessionContext,
    Input: &Value,
) -> Result<(ArtifactRef, Vec<u8>)> {
    let (Reference, Bytes) = Artifacts
        .Read(
            &Context.SessionId,
            ArtifactId(Input)?,
            LimitMediaAttachmentBytes as usize,
        )
        .await?;
    crate::Media::Require(&Reference, AudioTypes)?;
    Ok((Reference, Bytes))
}

async fn Describe(
    Artifacts: &dyn SessionMediaPort,
    Context: Option<&SessionContext>,
    Input: &Value,
) -> Result<()> {
    let Context = Context.ok_or_else(|| InvalidInput("Transcription requires a Session"))?;
    let Reference = Artifacts
        .Describe(&Context.SessionId, ArtifactId(Input)?)
        .await?;
    crate::Media::Require(&Reference, AudioTypes)
}

/// Seconds of a WAV, rounded up.
pub fn WaveSeconds(Bytes: &[u8]) -> Option<u64> {
    let (Pcm, Rate, Channels, Bits) = crate::Media::WavePcm(Bytes)?;
    let PerSecond = u64::from(Rate) * u64::from(Channels) * u64::from(Bits).div_ceil(8);
    (PerSecond > 0).then(|| (Pcm.len() as u64).div_ceil(PerSecond))
}

fn Output(Text: &str, Language: &str, Source: &ArtifactRef, Usage: Value) -> CapabilityOutput {
    let Language = Some(Language.trim())
        .filter(|Language| !Language.is_empty() && Language.chars().count() <= 48)
        .unwrap_or(Undetermined);
    let Source = json!({"ArtifactId":Source.Id,"Sha256":Source.Sha256});
    CapabilityOutput {
        Summary: json!({"Language":Language,"Preview":Text.chars().take(512).collect::<String>(),"Source":Source}),
        Data: json!({"Text":Text,"Language":Language,"Source":Source}),
        Usage,
        Artifacts: vec![],
    }
}

fn DigestInput(Id: &str, Resolved: &ResolvedCapability, Input: &Value) -> String {
    ArmillaryServerPorts::StableJson::Digest(&json!({
        "Driver":Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,"Input":Input
    }))
}

fn SameDriver(Id: &str, Instance: &BackendInstance) -> Result<()> {
    if Instance.Driver != Id {
        return Err(Fault::New(
            "Driver.Missing",
            "Instance selects a different driver",
        ));
    }
    Ok(())
}

fn Manifest(Id: &str, Family: &str) -> DriverManifest {
    DriverManifest {
        PromptCacheSeconds: None,
        NativeTools: None,
        Id: Id.into(),
        Version: "1.0.0".into(),
        Protocol: Id.into(),
        Family: Some(Family.into()),
        Capabilities: vec![Transcribe.into()],
        ModelRecipes: None,
        InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
        ModelParametersSchema: None,
        RemoteCancellation: false,
    }
}

impl GeminiTranscribe {
    pub const Id: &'static str = "Gemini-Transcribe";

    /// The native request: the audio, an instruction, and a JSON transcript schema.
    pub fn Body(Audio: &[u8]) -> Value {
        json!({
            "contents":[{"role":"user","parts":[
                {"inline_data":{"mime_type":"audio/wav","data":STANDARD.encode(Audio)}},
                {"text":"Transcribe the speech in this audio verbatim, in the language spoken, with punctuation. Report the language as a BCP 47 code."}
            ]}],
            "generationConfig":{
                "temperature":0,"maxOutputTokens":TranscriptTokens,
                "responseMimeType":"application/json",
                "responseSchema":{"type":"OBJECT","properties":{
                    "language":{"type":"STRING"},"text":{"type":"STRING"}},"required":["language","text"]}
            }
        })
    }

    /// The transcript in a generateContent response.
    pub fn Transcript(Response: &Value) -> Result<(String, String)> {
        let Text: String = Response["candidates"][0]["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Part| Part["text"].as_str())
            .collect();
        let Value: Value = serde_json::from_str(&Text)
            .map_err(|_| InvalidOutput("Gemini returned no transcript"))?;
        let Transcript = Value["text"]
            .as_str()
            .ok_or_else(|| InvalidOutput("Gemini returned no transcript"))?;
        Ok((
            Transcript.to_owned(),
            crate::TextOr(&Value["language"], Undetermined).to_owned(),
        ))
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiTranscribe {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        Manifest(Self::Id, "Gemini")
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:transcribe", Self::Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        SameDriver(Self::Id, Instance)?;
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        CheckVersion(Resolved, Transcribe, "1.0.0")?;
        GeminiModel(Resolved.Binding.Model.as_ref().map_or("", String::as_str))?;
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        ArtifactId(Input)?;
        Ok(DigestInput(Self::Id, Resolved, Input))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        Describe(self.Artifacts.as_ref(), Context, Input).await
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::GeminiWithoutTools(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self
            .CostBound(Resolved, Input)?
            .expect("transcription bound");
        Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
    }
    fn CostBound(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<Option<CostBound>> {
        ArtifactId(Input)?;
        Ok(Some(CostBound {
            InputTokens: LongestSeconds * AudioTokensPerSecond + 512,
            OutputTokens: TranscriptTokens,
            Requests: Default::default(),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        let (Source, Bytes) = Audio(self.Artifacts.as_ref(), Context, Input).await?;
        let Model = GeminiModel(Resolved.Binding.Model.as_deref().expect("validated model"))?;
        let Url = format!(
            "{}/models/{Model}:generateContent",
            GeminiBase(&Resolved.Instance.Endpoint)
        );
        let Secret = self.Transport.Secret(&Resolved.Instance).await?;
        let Request = Keyed(
            self.Transport
                .ClientFor(&Url)
                .post(&Url)
                .json(&Self::Body(&Bytes)),
            &Secret,
        )?;
        let Response = super::GeminiMedia::Send(
            "transcription",
            Request,
            Some(Context),
            Resolved.Binding.MaxOutputBytes as usize,
        )
        .await?;
        let Usage = Response["usageMetadata"].clone();
        UsageBytes(&Usage)?;
        let (Text, Language) = Self::Transcript(&Response)?;
        Ok(Output(&Text, &Language, &Source, Usage))
    }
}

impl OpenAiTranscribe {
    pub const Id: &'static str = "OpenAI-Transcribe";

    /// The transcript and language of a transcription response.
    pub fn Transcript(Response: &Value) -> Result<(String, String)> {
        let Text = Response["text"]
            .as_str()
            .ok_or_else(|| InvalidOutput("OpenAI returned no transcript"))?;
        let Language = Response["languages"][0]["code"]
            .as_str()
            .or_else(|| Response["language"].as_str())
            .unwrap_or(Undetermined);
        Ok((Text.to_owned(), Language.to_owned()))
    }

    /// The usage a response reports, or the audio's length when it reports none.
    pub fn Usage(Response: &Value, Seconds: Option<u64>) -> Value {
        match &Response["usage"] {
            Value::Object(Usage) if !Usage.is_empty() => Value::Object(Usage.clone()),
            _ => Seconds.map_or(
                Value::Null,
                |Seconds| json!({"type":"duration","seconds":Seconds}),
            ),
        }
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for OpenAiTranscribe {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        Manifest(Self::Id, "OpenAI")
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:transcribe", Self::Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        SameDriver(Self::Id, Instance)?;
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        CheckVersion(Resolved, Transcribe, "1.0.0")
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        ArtifactId(Input)?;
        Ok(DigestInput(Self::Id, Resolved, Input))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        Describe(self.Artifacts.as_ref(), Context, Input).await
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::OpenAiTranscription(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self
            .CostBound(Resolved, Input)?
            .expect("transcription bound");
        let mut Quotas = Bounds(Bound.InputTokens, Bound.OutputTokens);
        Quotas.push(QuotaBound {
            Metric: "AudioSeconds".into(),
            Unit: "Second".into(),
            Currency: None,
            Quantity: LongestSeconds.to_string(),
        });
        Ok(Quotas)
    }
    fn CostBound(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<Option<CostBound>> {
        ArtifactId(Input)?;
        Ok(Some(CostBound {
            InputTokens: LongestSeconds * AudioTokensPerSecond,
            OutputTokens: TranscriptTokens,
            Requests: BTreeMap::from([("AudioSeconds".to_owned(), LongestSeconds)]),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        let (Source, Bytes) = Audio(self.Artifacts.as_ref(), Context, Input).await?;
        let Seconds = WaveSeconds(&Bytes);
        let Model = Resolved.Binding.Model.as_deref().expect("validated model");
        let Url = crate::ApiUrl(&Resolved.Instance.Endpoint, "audio/transcriptions");
        let Part = reqwest::multipart::Part::bytes(Bytes)
            .file_name("audio.wav")
            .mime_str("audio/wav")
            .map_err(|_| InvalidInput("Could not prepare the audio"))?;
        let Form = reqwest::multipart::Form::new()
            .part("file", Part)
            .text("model", Model.to_owned())
            .text("response_format", "json");
        let mut Request = self.Transport.ClientFor(&Url).post(&Url).multipart(Form);
        if let Some(Secret) = self.Transport.Secret(&Resolved.Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        let Response = super::Images::Send(
            Request,
            Context,
            crate::Transport::OpenaiRefusals,
            Resolved.Binding.MaxOutputBytes as usize,
        )
        .await?;
        let Usage = Self::Usage(&Response, Seconds);
        UsageBytes(&Usage)?;
        let (Text, Language) = Self::Transcript(&Response)?;
        Ok(Output(&Text, &Language, &Source, Usage))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn GeminiTranscriptIsReadFromJson() {
        let Response = json!({"candidates":[{"content":{"parts":[{"text":"{\"language\":\"zh\",\"text\":\"你好\"}"}]}}]});
        assert_eq!(
            GeminiTranscribe::Transcript(&Response).unwrap(),
            ("你好".into(), "zh".into())
        );
    }

    #[test]
    fn OpenAiUsageFallsBackToTheAudioLength() {
        let Response = json!({"text":"hello","languages":[{"code":"en"}]});
        assert_eq!(
            OpenAiTranscribe::Usage(&Response, Some(4)),
            json!({"type":"duration","seconds":4})
        );
        assert_eq!(
            OpenAiTranscribe::Transcript(&Response).unwrap(),
            ("hello".into(), "en".into())
        );
    }

    #[test]
    fn WaveLengthRoundsUp() {
        // One frame past a second of 16-bit mono at 24 kHz.
        let Wave = crate::Media::Wave(&vec![0; 48_002], 24_000, 1, 16);
        assert_eq!(WaveSeconds(&Wave), Some(2));
    }
}
