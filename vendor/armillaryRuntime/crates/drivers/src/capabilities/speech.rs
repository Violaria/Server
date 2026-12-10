//! Native synthesis and voice-conversion protocols. Binary results become Session artifacts.
use super::mediaChat::artifactId;
use super::*;
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::LIMIT_MEDIA_ATTACHMENT_BYTES;
use reqwest::{
    RequestBuilder,
    multipart::{Form, Part},
};
use std::time::Duration;

const WAVE: &[&str] = &["audio/wav"];

pub struct GptSoVits {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

pub struct RvcVoice {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn invalidParameters() -> Fault {
    Fault::new("binding.parameters", "Invalid speech parameters")
}

fn language(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|value| matches!(*value, "zh" | "en" | "ja" | "ko" | "auto"))
        .ok_or_else(|| invalidInput("Choose a supported speech language"))
}

fn synthesisText(input: &Value) -> Result<&str> {
    input["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty() && text.chars().count() <= 4096)
        .ok_or_else(|| invalidInput("Synthesis requires nonempty text of at most 4096 characters"))
}

fn endpoint(instance: &BackendInstance, path: &str) -> String {
    format!("{}/{}", instance.endpoint.trim_end_matches('/'), path)
}

#[async_trait::async_trait]
trait SpeechProvider: Send + Sync {
    const ID: &'static str;
    const CAPABILITY: &'static str;
    /// The path a probe reads: one the provider answers with success when it serves requests.
    const HEALTH: &'static str;
    fn transport(&self) -> &HttpTransport;
    fn artifacts(&self) -> &dyn SessionMediaPort;
    fn parameters(&self, config: &Value) -> Result<()>;
    fn checkInput(&self, input: &Value) -> Result<()>;
    async fn validateSource(&self, context: &SessionContext, input: &Value) -> Result<()>;
    async fn request(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)>;
}

#[async_trait::async_trait]
impl SpeechProvider for GptSoVits {
    const ID: &'static str = "GPT-SoVITS";
    const CAPABILITY: &'static str = "audio.synthesize";
    // The GPT-SoVITS API has no health route; its OpenAPI document is served once the API is up.
    const HEALTH: &'static str = "openapi.json";
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn artifacts(&self) -> &dyn SessionMediaPort {
        self.artifacts.as_ref()
    }
    fn parameters(&self, config: &Value) -> Result<()> {
        let reference = config["referenceAudio"]
            .as_str()
            .ok_or_else(invalidParameters)?;
        let transcript = config["referenceText"]
            .as_str()
            .ok_or_else(invalidParameters)?;
        if reference.is_empty() || reference.len() > 4096 || transcript.chars().count() > 4096 {
            return Err(invalidParameters());
        }
        language(&config["referenceLanguage"])?;
        Ok(())
    }
    fn checkInput(&self, input: &Value) -> Result<()> {
        synthesisText(input)?;
        language(&input["language"])?;
        Ok(())
    }
    async fn validateSource(&self, _context: &SessionContext, _input: &Value) -> Result<()> {
        Ok(())
    }
    async fn request(
        &self,
        _context: &SessionContext,
        binding: &ResolvedCapability,
        input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)> {
        let params = &binding.binding.parameters;
        let url = endpoint(&binding.instance, "tts");
        Ok((
            self.transport.clientFor(&url).post(url).json(&json!({
                "text":synthesisText(input)?,"text_lang":language(&input["language"])?,
                "ref_audio_path":params["referenceAudio"],"prompt_text":params["referenceText"],
                "prompt_lang":params["referenceLanguage"],"media_type":"wav","streaming_mode":false
            })),
            None,
        ))
    }
}

#[async_trait::async_trait]
impl SpeechProvider for RvcVoice {
    const ID: &'static str = "RVC";
    const CAPABILITY: &'static str = "audio.convertVoice";
    const HEALTH: &'static str = "health";
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn artifacts(&self) -> &dyn SessionMediaPort {
        self.artifacts.as_ref()
    }
    fn parameters(&self, config: &Value) -> Result<()> {
        let voice = config["voice"].as_str().ok_or_else(invalidParameters)?;
        if voice.contains(['/', '\\'])
            || !voice.ends_with(".pth")
            || !config["pitch"]
                .as_i64()
                .is_some_and(|pitch| (-24..=24).contains(&pitch))
        {
            return Err(invalidParameters());
        }
        Ok(())
    }
    fn checkInput(&self, input: &Value) -> Result<()> {
        artifactId(input).map(|_| ())
    }
    async fn validateSource(&self, context: &SessionContext, input: &Value) -> Result<()> {
        let artifact = self
            .artifacts
            .describe(&context.sessionId, artifactId(input)?)
            .await?;
        crate::media::require(&artifact, WAVE)
    }
    async fn request(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)> {
        let (source, bytes) = self
            .artifacts
            .read(
                &context.sessionId,
                artifactId(input)?,
                LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
            )
            .await?;
        crate::media::require(&source, WAVE)?;
        let part = Part::bytes(bytes)
            .file_name("source.wav")
            .mime_str("audio/wav")
            .map_err(|_| invalidInput("Could not prepare WAV upload"))?;
        let params = &binding.binding.parameters;
        let form = Form::new()
            .part("file", part)
            .text(
                "voice",
                params["voice"]
                    .as_str()
                    .ok_or_else(invalidParameters)?
                    .to_owned(),
            )
            .text("pitch", params["pitch"].to_string());
        let url = endpoint(&binding.instance, "v1/convert");
        Ok((
            self.transport.clientFor(&url).post(url).multipart(form),
            Some(json!({"artifactId":source.id,"sha256":source.sha256})),
        ))
    }
}

async fn response<P: SpeechProvider>(
    provider: &P,
    context: &SessionContext,
    binding: &ResolvedCapability,
    callId: &str,
    input: &Value,
) -> Result<CapabilityOutput> {
    let (mut request, source) = provider.request(context, binding, input).await?;
    if let Some(secret) = provider.transport().secret(&binding.instance).await? {
        request = request.bearer_auth(secret);
    }
    if context.control.cancel.is_cancelled() {
        return Err(Fault::cancelled());
    }
    let response = request.send().await.map_err(|error| {
        crate::transport::requestFailure(
            error,
            "capability.unavailable",
            "Speech provider is unavailable",
        )
    })?;
    if !response.status().is_success() {
        return Err(crate::transport::responseFailure(
            &response,
            &[],
            "capability.http",
            "Speech provider rejected the request",
        ));
    }
    let bound = binding
        .binding
        .maxOutputBytes
        .min(LIMIT_MEDIA_ATTACHMENT_BYTES) as usize;
    let bytes = boundedBody(response, bound).await?;
    let media = crate::media::inspect(&bytes)?;
    if media.contentType != "audio/wav" {
        return Err(invalidOutput("Speech provider did not return WAV audio"));
    }
    let reference = provider
        .artifacts()
        .publishMedia(
            &context.sessionId,
            &bytes,
            media.contentType,
            json!({"kind":"mediaResult","provider":P::ID,"runId":context.runId,"callId":callId,
               "binding":binding.binding.id,"revision":binding.binding.revision,
               "source":source,"format":media.properties}),
        )
        .await?;
    let mut data = json!({"audioArtifactId":reference.id});
    if let Some(source) = source {
        data["source"] = source;
    }
    Ok(CapabilityOutput {
        summary: data.clone(),
        data,
        usage: json!({}),
        artifacts: vec![reference],
    })
}

macro_rules! speechDriver {
    ($name:ty) => {
        #[async_trait::async_trait]
        impl CapabilityDriver for $name {
            fn manifest(&self) -> DriverManifest {
                DriverManifest {
                    promptCacheSeconds: None,
                    nativeTools: None,
                    id: Self::ID.into(), version: "1.0.0".into(), protocol: Self::ID.into(),
                    family: Some(if Self::ID == "RVC" { "voice" } else { "speech" }.into()),
                    capabilities: vec![Self::CAPABILITY.into()], modelRecipes: None,
                    instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
                    modelParametersSchema: None, remoteCancellation: false,
                }
            }
            fn implementationDigest(&self) -> String { digest(Self::ID.as_bytes()) }
            fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
                if instance.driver != Self::ID {
                    return Err(Fault::new("driver.missing", "Instance selects a different speech driver"));
                }
                self.transport.validateInstance(instance, &[])
            }
            async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
                self.validateInstance(instance)?;
                let url = endpoint(instance, Self::HEALTH);
                let mut request = self.transport.clientFor(&url).get(url).timeout(Duration::from_secs(8));
                if let Some(secret) = self.transport.secret(instance).await? {
                    request = request.bearer_auth(secret);
                }
                let response = request.send().await.map_err(|_| Fault::new("capability.unavailable", "Speech provider is unavailable"))?;
                if !response.status().is_success() {
                    return Err(Fault::new("capability.http", "Speech provider is unhealthy"));
                }
                Ok(json!({"ready":true}))
            }
            fn validate(&self, binding: &ResolvedCapability) -> Result<()> {
                self.validateInstance(&binding.instance)?;
                let definition = &binding.capability;
                // Revision 2 of synthesis keeps the reference fields as optional parameters.
                let version = definition.version == "1.0.0"
                    || (Self::CAPABILITY == "audio.synthesize" && definition.version == "2.0.0");
                if definition.id != Self::CAPABILITY || !version
                    || definition.streaming || definition.sideEffect != SideEffect::None
                {
                    return Err(Fault::new("capability.unsupported", "Unsupported speech capability"));
                }
                self.parameters(&binding.binding.parameters)
            }
            fn preflight(&self, binding: &ResolvedCapability, input: &Value) -> Result<String> {
                self.validate(binding)?;
                self.checkInput(input)?;
                Ok(armillaryCore::stableJson::digest(&json!({
                    "profile":Self::ID,"endpoint":binding.instance.endpoint,
                    "input":input,"parameters":binding.binding.parameters
                })))
            }
            async fn validateSessionInput(&self, context: Option<&SessionContext>, input: &Value) -> Result<()> {
                let context = context.ok_or_else(|| invalidInput("Speech needs an owning Session"))?;
                self.validateSource(context, input).await
            }
            async fn invoke(&self, context: &SessionContext, binding: &ResolvedCapability, callId: &str, input: &Value)
                -> Result<CapabilityOutput> {
                response(self, context, binding, callId, input).await
            }
        }
    };
}

speechDriver!(GptSoVits);
speechDriver!(RvcVoice);
