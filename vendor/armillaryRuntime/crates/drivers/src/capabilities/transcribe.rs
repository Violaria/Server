//! Speech recognition by Gemini and OpenAI: a Session WAV artifact becomes its transcript.
use super::geminiMedia::{bounds, checkVersion, keyed, usageBytes};
use super::images::{geminiBase, geminiModel};
use super::*;
use armillaryCore::gateway::ledger::{CostBound, QuotaBound};
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{ArtifactRef, GatewayUsage, LIMIT_MEDIA_ATTACHMENT_BYTES};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

const TRANSCRIBE: &str = "audio.transcribe";
const AUDIO: &[&str] = &["audio/wav"];
/// The longest WAV an attachment can hold: 8 kHz, 8-bit mono.
const LONGEST_SECONDS: u64 = LIMIT_MEDIA_ATTACHMENT_BYTES / 8_000 + 1;
/// Audio tokens Gemini counts for one second of input.
const AUDIO_TOKENS_PER_SECOND: u64 = 25;
/// The transcript tokens a Gemini request may produce.
const TRANSCRIPT_TOKENS: u64 = 16_384;
/// The language reported when the provider names none.
const UNDETERMINED: &str = "und";

pub struct GeminiTranscribe {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

pub struct OpenAiTranscribe {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn artifactId(input: &Value) -> Result<&str> {
    let object = input
        .as_object()
        .ok_or_else(|| invalidInput("Transcription input is an object"))?;
    if object.keys().any(|key| key != "artifactId") {
        return Err(invalidInput("Transcription takes only an artifact ID"));
    }
    input["artifactId"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .ok_or_else(|| invalidInput("Transcription requires a Session WAV artifact"))
}

async fn audio(
    artifacts: &dyn SessionMediaPort,
    context: &SessionContext,
    input: &Value,
) -> Result<(ArtifactRef, Vec<u8>)> {
    let (reference, bytes) = artifacts
        .read(
            &context.sessionId,
            artifactId(input)?,
            LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
        )
        .await?;
    crate::media::require(&reference, AUDIO)?;
    Ok((reference, bytes))
}

async fn describe(
    artifacts: &dyn SessionMediaPort,
    context: Option<&SessionContext>,
    input: &Value,
) -> Result<()> {
    let context = context.ok_or_else(|| invalidInput("Transcription requires a Session"))?;
    let reference = artifacts
        .describe(&context.sessionId, artifactId(input)?)
        .await?;
    crate::media::require(&reference, AUDIO)
}

/// Seconds of a WAV, rounded up.
pub fn waveSeconds(bytes: &[u8]) -> Option<u64> {
    let (pcm, rate, channels, bits) = crate::media::wavePcm(bytes)?;
    let perSecond = u64::from(rate) * u64::from(channels) * u64::from(bits).div_ceil(8);
    (perSecond > 0).then(|| (pcm.len() as u64).div_ceil(perSecond))
}

fn output(text: &str, language: &str, source: &ArtifactRef, usage: Value) -> CapabilityOutput {
    let language = Some(language.trim())
        .filter(|language| !language.is_empty() && language.chars().count() <= 48)
        .unwrap_or(UNDETERMINED);
    let source = json!({"artifactId":source.id,"sha256":source.sha256});
    CapabilityOutput {
        summary: json!({"language":language,"preview":text.chars().take(512).collect::<String>(),"source":source}),
        data: json!({"text":text,"language":language,"source":source}),
        usage,
        artifacts: vec![],
    }
}

fn digestInput(id: &str, resolved: &ResolvedCapability, input: &Value) -> String {
    armillaryCore::stableJson::digest(&json!({
        "driver":id,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,"input":input
    }))
}

fn sameDriver(id: &str, instance: &BackendInstance) -> Result<()> {
    if instance.driver != id {
        return Err(Fault::new(
            "driver.missing",
            "Instance selects a different driver",
        ));
    }
    Ok(())
}

fn manifest(id: &str, family: &str) -> DriverManifest {
    DriverManifest {
        promptCacheSeconds: None,
        nativeTools: None,
        id: id.into(),
        version: "1.0.0".into(),
        protocol: id.into(),
        family: Some(family.into()),
        capabilities: vec![TRANSCRIBE.into()],
        modelRecipes: None,
        instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
        modelParametersSchema: None,
        remoteCancellation: false,
    }
}

impl GeminiTranscribe {
    pub const ID: &'static str = "Gemini-Transcribe";

    /// The native request: the audio, an instruction, and a JSON transcript schema.
    pub fn body(audio: &[u8]) -> Value {
        json!({
            "contents":[{"role":"user","parts":[
                {"inline_data":{"mime_type":"audio/wav","data":STANDARD.encode(audio)}},
                {"text":"Transcribe the speech in this audio verbatim, in the language spoken, with punctuation. Report the language as a BCP 47 code."}
            ]}],
            "generationConfig":{
                "temperature":0,"maxOutputTokens":TRANSCRIPT_TOKENS,
                "responseMimeType":"application/json",
                "responseSchema":{"type":"OBJECT","properties":{
                    "language":{"type":"STRING"},"text":{"type":"STRING"}},"required":["language","text"]}
            }
        })
    }

    /// The transcript in a generateContent response.
    pub fn transcript(response: &Value) -> Result<(String, String)> {
        let text: String = response["candidates"][0]["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|part| part["text"].as_str())
            .collect();
        let value: Value = serde_json::from_str(&text)
            .map_err(|_| invalidOutput("Gemini returned no transcript"))?;
        let transcript = value["text"]
            .as_str()
            .ok_or_else(|| invalidOutput("Gemini returned no transcript"))?;
        Ok((
            transcript.to_owned(),
            value["language"]
                .as_str()
                .unwrap_or(UNDETERMINED)
                .to_owned(),
        ))
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiTranscribe {
    fn manifest(&self) -> DriverManifest {
        manifest(Self::ID, "gemini")
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:transcribe", Self::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        sameDriver(Self::ID, instance)?;
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        checkVersion(resolved, TRANSCRIBE, "1.0.0")?;
        geminiModel(resolved.binding.model.as_deref().unwrap_or(""))?;
        Ok(())
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        artifactId(input)?;
        Ok(digestInput(Self::ID, resolved, input))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        describe(self.artifacts.as_ref(), context, input).await
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        crate::usage::geminiWithoutTools(usage)
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        let bound = self
            .costBound(resolved, input)?
            .expect("transcription bound");
        Ok(bounds(bound.inputTokens, bound.outputTokens))
    }
    fn costBound(
        &self,
        _resolved: &ResolvedCapability,
        input: &Value,
    ) -> Result<Option<CostBound>> {
        artifactId(input)?;
        Ok(Some(CostBound {
            inputTokens: LONGEST_SECONDS * AUDIO_TOKENS_PER_SECOND + 512,
            outputTokens: TRANSCRIPT_TOKENS,
            requests: Default::default(),
            ..Default::default()
        }))
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        _callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        let (source, bytes) = audio(self.artifacts.as_ref(), context, input).await?;
        let model = geminiModel(resolved.binding.model.as_deref().expect("validated model"))?;
        let url = format!(
            "{}/models/{model}:generateContent",
            geminiBase(&resolved.instance.endpoint)
        );
        let secret = self.transport.secret(&resolved.instance).await?;
        let request = keyed(
            self.transport
                .clientFor(&url)
                .post(&url)
                .json(&Self::body(&bytes)),
            &secret,
        )?;
        let response = super::geminiMedia::send(
            "transcription",
            request,
            Some(context),
            resolved.binding.maxOutputBytes as usize,
        )
        .await?;
        let usage = response["usageMetadata"].clone();
        usageBytes(&usage)?;
        let (text, language) = Self::transcript(&response)?;
        Ok(output(&text, &language, &source, usage))
    }
}

impl OpenAiTranscribe {
    pub const ID: &'static str = "OpenAI-Transcribe";

    /// The transcript and language of a transcription response.
    pub fn transcript(response: &Value) -> Result<(String, String)> {
        let text = response["text"]
            .as_str()
            .ok_or_else(|| invalidOutput("OpenAI returned no transcript"))?;
        let language = response["languages"][0]["code"]
            .as_str()
            .or_else(|| response["language"].as_str())
            .unwrap_or(UNDETERMINED);
        Ok((text.to_owned(), language.to_owned()))
    }

    /// The usage a response reports, or the audio's length when it reports none.
    pub fn usage(response: &Value, seconds: Option<u64>) -> Value {
        match &response["usage"] {
            Value::Object(usage) if !usage.is_empty() => Value::Object(usage.clone()),
            _ => seconds.map_or(
                Value::Null,
                |seconds| json!({"type":"duration","seconds":seconds}),
            ),
        }
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for OpenAiTranscribe {
    fn manifest(&self) -> DriverManifest {
        manifest(Self::ID, "openai")
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:transcribe", Self::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        sameDriver(Self::ID, instance)?;
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        checkVersion(resolved, TRANSCRIBE, "1.0.0")
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        artifactId(input)?;
        Ok(digestInput(Self::ID, resolved, input))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        describe(self.artifacts.as_ref(), context, input).await
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        crate::usage::openAiTranscription(usage)
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        let bound = self
            .costBound(resolved, input)?
            .expect("transcription bound");
        let mut quotas = bounds(bound.inputTokens, bound.outputTokens);
        quotas.push(QuotaBound {
            metric: "audioSeconds".into(),
            unit: "second".into(),
            currency: None,
            quantity: LONGEST_SECONDS.to_string(),
        });
        Ok(quotas)
    }
    fn costBound(
        &self,
        _resolved: &ResolvedCapability,
        input: &Value,
    ) -> Result<Option<CostBound>> {
        artifactId(input)?;
        Ok(Some(CostBound {
            inputTokens: LONGEST_SECONDS * AUDIO_TOKENS_PER_SECOND,
            outputTokens: TRANSCRIPT_TOKENS,
            requests: BTreeMap::from([("audioSeconds".to_owned(), LONGEST_SECONDS)]),
            ..Default::default()
        }))
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        _callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        let (source, bytes) = audio(self.artifacts.as_ref(), context, input).await?;
        let seconds = waveSeconds(&bytes);
        let model = resolved.binding.model.as_deref().expect("validated model");
        let url = crate::apiUrl(&resolved.instance.endpoint, "audio/transcriptions");
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name("audio.wav")
            .mime_str("audio/wav")
            .map_err(|_| invalidInput("Could not prepare the audio"))?;
        let form = reqwest::multipart::Form::new()
            .part("file", part)
            .text("model", model.to_owned())
            .text("response_format", "json");
        let mut request = self.transport.clientFor(&url).post(&url).multipart(form);
        if let Some(secret) = self.transport.secret(&resolved.instance).await? {
            request = request.bearer_auth(secret);
        }
        let response = super::images::send(
            request,
            context,
            crate::transport::OPENAI_REFUSALS,
            resolved.binding.maxOutputBytes as usize,
        )
        .await?;
        let usage = Self::usage(&response, seconds);
        usageBytes(&usage)?;
        let (text, language) = Self::transcript(&response)?;
        Ok(output(&text, &language, &source, usage))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geminiTranscriptIsReadFromJson() {
        let response = json!({"candidates":[{"content":{"parts":[{"text":"{\"language\":\"zh\",\"text\":\"你好\"}"}]}}]});
        assert_eq!(
            GeminiTranscribe::transcript(&response).unwrap(),
            ("你好".into(), "zh".into())
        );
    }

    #[test]
    fn openAiUsageFallsBackToTheAudioLength() {
        let response = json!({"text":"hello","languages":[{"code":"en"}]});
        assert_eq!(
            OpenAiTranscribe::usage(&response, Some(4)),
            json!({"type":"duration","seconds":4})
        );
        assert_eq!(
            OpenAiTranscribe::transcript(&response).unwrap(),
            ("hello".into(), "en".into())
        );
    }

    #[test]
    fn waveLengthRoundsUp() {
        // One frame past a second of 16-bit mono at 24 kHz.
        let wave = crate::media::wave(&vec![0; 48_002], 24_000, 1, 16);
        assert_eq!(waveSeconds(&wave), Some(2));
    }
}
