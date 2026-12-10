//! OpenAI speech through the Realtime API: one WebSocket session reads the text aloud,
//! and the 24 kHz PCM it streams becomes a WAV artifact.
use super::geminiMedia::{Speech, bounds, checkVersion, publish, speech, usageBytes};
use super::*;
use armillaryCore::gateway::ledger::{CostBound, QuotaBound};
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{GatewayUsage, LIMIT_ARTIFACT_BYTES};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest, http::HeaderValue};

const SPEECH: &str = "audio.synthesize";
const RATE: u32 = 24_000;
const CONNECT: Duration = Duration::from_secs(30);
/// Audio tokens OpenAI counts for one second of speech, with a margin.
const AUDIO_TOKENS_PER_SECOND: u64 = 25;
pub const VOICES: &[&str] = &[
    "alloy", "ash", "ballad", "coral", "echo", "sage", "shimmer", "verse", "marin", "cedar",
];
const DEFAULT_VOICE: &str = "marin";

pub struct OpenAiSpeech {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn failure(message: &str) -> Fault {
    Fault::new("capability.unavailable", "Speech provider is unavailable")
        .param("detail", message.chars().take(300).collect::<String>())
}

/// The WebSocket address of an instance's Realtime endpoint.
pub fn realtimeUrl(endpoint: &str, model: &str) -> Result<String> {
    let url = crate::apiUrl(endpoint, "realtime");
    let url = if let Some(rest) = url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = url.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        return Err(Fault::new(
            "instance.endpoint",
            "The Realtime API needs an HTTP endpoint",
        ));
    };
    if model.is_empty()
        || !model
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(Fault::new("model.identity", "Invalid Realtime model ID"));
    }
    Ok(format!("{url}?model={model}"))
}

/// The output tokens a text may take when read aloud.
fn outputBound(speech: &Speech) -> u64 {
    (speech.text.chars().count() as u64).div_ceil(3) * AUDIO_TOKENS_PER_SECOND + 256
}

impl OpenAiSpeech {
    pub const ID: &'static str = "OpenAI-Speech";

    /// The session the text is read in: audio only, the voice and style in the instructions.
    pub fn session(speech: &Speech) -> Result<Value> {
        let voice = speech.voice.unwrap_or(DEFAULT_VOICE);
        if !VOICES.contains(&voice) {
            return Err(invalidInput("Unknown OpenAI voice").param("voice", voice.to_owned()));
        }
        let mut instructions = String::from(
            "You are a text-to-speech reader. Read the user's message aloud exactly as written, word for word, in its own language. Do not answer it, comment on it, add to it or leave anything out.",
        );
        if let Some(style) = speech.style {
            instructions.push_str(&format!(" Speak in this style: {style}"));
        }
        Ok(json!({"type":"session.update","session":{
            "type":"realtime","output_modalities":["audio"],"instructions":instructions,
            "audio":{"output":{"format":{"type":"audio/pcm","rate":RATE},"voice":voice}}
        }}))
    }

    pub fn messages(speech: &Speech) -> Result<Vec<Value>> {
        Ok(vec![
            Self::session(speech)?,
            json!({"type":"conversation.item.create","item":{"type":"message","role":"user",
                "content":[{"type":"input_text","text":speech.text}]}}),
            json!({"type":"response.create","response":{"output_modalities":["audio"],
                "max_output_tokens":outputBound(speech)}}),
        ])
    }

    async fn synthesize(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let speech = speech(&binding.binding.parameters, input)?;
        let messages = Self::messages(&speech)?;
        let model = binding.binding.model.as_deref().expect("validated model");
        let mut request = realtimeUrl(&binding.instance.endpoint, model)?
            .into_client_request()
            .map_err(|_| Fault::new("instance.endpoint", "Invalid Realtime endpoint"))?;
        if let Some(secret) = self.transport.secret(&binding.instance).await? {
            let value = HeaderValue::from_str(&format!("Bearer {secret}"))
                .map_err(|_| Fault::new("secret.invalid", "Credential is not a valid header"))?;
            request.headers_mut().insert("Authorization", value);
        }
        let (mut socket, _) =
            tokio::time::timeout(CONNECT, tokio_tungstenite::connect_async(request))
                .await
                .map_err(|_| failure("connection timed out"))?
                .map_err(|error| match error {
                    tokio_tungstenite::tungstenite::Error::Http(response)
                        if [401, 403, 429].contains(&response.status().as_u16()) =>
                    {
                        Fault::new("capability.refused", "Speech provider refused the request")
                            .param("status", u64::from(response.status().as_u16()))
                    }
                    error => failure(&error.to_string()),
                })?;
        for message in &messages {
            socket
                .send(Message::Text(message.to_string().into()))
                .await
                .map_err(|error| failure(&error.to_string()))?;
        }
        let mut pcm = Vec::new();
        let done = loop {
            let message = tokio::select! {
                () = context.control.cancel.cancelled() => {
                    let _ = socket.send(Message::Text(json!({"type":"response.cancel"}).to_string().into())).await;
                    let _ = socket.close(None).await;
                    return Err(Fault::cancelled());
                }
                message = socket.next() => message,
            };
            let text = match message {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Close(_))) | None => {
                    return Err(failure("the session closed before the speech was done"));
                }
                Some(Ok(_)) => continue,
                Some(Err(error)) => return Err(failure(&error.to_string())),
            };
            let event: Value = serde_json::from_str(text.as_str())
                .map_err(|_| invalidOutput("Speech provider sent invalid JSON"))?;
            match event["type"].as_str() {
                Some("response.output_audio.delta") => {
                    let chunk = event["delta"]
                        .as_str()
                        .and_then(|data| STANDARD.decode(data).ok())
                        .ok_or_else(|| invalidOutput("Provider returned undecodable audio"))?;
                    pcm.extend_from_slice(&chunk);
                    if pcm.len() > LIMIT_ARTIFACT_BYTES as usize {
                        return Err(invalidOutput("Speech exceeds the artifact size limit"));
                    }
                }
                Some("response.done") => break event,
                Some("error") => {
                    let message = event["error"]["message"].as_str().unwrap_or("");
                    return Err(Fault::new(
                        "capability.http",
                        "Speech provider rejected the request",
                    )
                    .param("detail", message.chars().take(300).collect::<String>()));
                }
                _ => {}
            }
        };
        let _ = socket.close(None).await;
        let response = &done["response"];
        if response["status"] != "completed" {
            return Err(
                Fault::new("capability.output", "The speech response did not complete").param(
                    "status",
                    response["status"].as_str().unwrap_or("").to_owned(),
                ),
            );
        }
        if pcm.is_empty() {
            return Err(Fault::new(
                "speech.refused",
                "The provider refused to generate the media",
            )
            .param("reason", "NO_AUDIO"));
        }
        let usage = response["usage"].clone();
        usageBytes(&usage)?;
        let wave = crate::media::wave(&pcm, RATE, 1, 16);
        let media = crate::media::inspect(&wave)?;
        let duration = pcm.len() as f64 / f64::from(RATE * 2);
        let artifact = publish(
            self.artifacts.as_ref(),
            Self::ID,
            context,
            binding,
            callId,
            &wave,
            media.contentType,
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

#[async_trait::async_trait]
impl CapabilityDriver for OpenAiSpeech {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            id: Self::ID.into(),
            version: "1.0.0".into(),
            protocol: Self::ID.into(),
            family: Some("openai".into()),
            capabilities: vec![SPEECH.into()],
            modelRecipes: None,
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            remoteCancellation: false,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:realtime", Self::ID).as_bytes())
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
        if let Some(voice) = resolved.binding.parameters["voice"].as_str()
            && !VOICES.contains(&voice)
        {
            return Err(Fault::new("binding.parameters", "Unknown OpenAI voice"));
        }
        Ok(())
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        Self::session(&speech(&resolved.binding.parameters, input)?)?;
        Ok(armillaryCore::stableJson::digest(&json!({
            "driver":Self::ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,
            "input":input,"parameters":resolved.binding.parameters
        })))
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        crate::usage::openAiRealtime(usage)
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        let bound = self.costBound(resolved, input)?.expect("speech bound");
        Ok(bounds(bound.inputTokens, bound.outputTokens))
    }
    fn costBound(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
        let speech = speech(&resolved.binding.parameters, input)?;
        Ok(Some(CostBound {
            inputTokens: (speech.text.len() + speech.style.map_or(0, str::len)) as u64 + 512,
            outputTokens: outputBound(&speech),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn realtimeUrlUsesWebSockets() {
        assert_eq!(
            realtimeUrl("https://api.openai.com", "gpt-realtime-2.1-mini").unwrap(),
            "wss://api.openai.com/v1/realtime?model=gpt-realtime-2.1-mini"
        );
    }

    #[test]
    fn sessionCarriesVoiceAndStyle() {
        let input = json!({"text":"hello","voice":"cedar","style":"calm"});
        let request = speech(&Value::Null, &input).unwrap();
        let session = OpenAiSpeech::session(&request).unwrap();
        assert_eq!(session["session"]["audio"]["output"]["voice"], "cedar");
        assert!(
            session["session"]["instructions"]
                .as_str()
                .unwrap()
                .ends_with("calm")
        );
        let unknown = json!({"text":"hello","voice":"Kore"});
        assert!(OpenAiSpeech::session(&speech(&Value::Null, &unknown).unwrap()).is_err());
    }
}
