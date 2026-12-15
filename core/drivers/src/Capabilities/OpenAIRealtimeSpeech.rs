//! OpenAI speech through the Realtime API: one WebSocket session reads the text aloud,
//! and the 24 kHz PCM it streams becomes a WAV artifact.
use super::GeminiMedia::{Bounds, CheckVersion, ParseSpeech, Publish, Speech, UsageBytes};
use super::*;
use ArmillaryProtocol::{GatewayUsage, LimitArtifactBytes};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest, http::HeaderValue};

const SpeechCapability: &str = "Audio.Synthesize";
const Rate: u32 = 24_000;
const Connect: Duration = Duration::from_secs(30);
/// Audio tokens OpenAI counts for one second of speech, with a margin.
const AudioTokensPerSecond: u64 = 25;
pub const Voices: &[&str] = &[
    "alloy", "ash", "ballad", "coral", "echo", "sage", "shimmer", "verse", "marin", "cedar",
];
const DefaultVoice: &str = "marin";

pub struct OpenAiSpeech {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn Failure(Message: &str) -> Fault {
    Fault::New("Capability.Unavailable", "Speech provider is unavailable")
        .Param("Detail", Message.chars().take(300).collect::<String>())
}

/// The WebSocket address of an instance's Realtime endpoint.
pub fn RealtimeUrl(Endpoint: &str, Model: &str) -> Result<String> {
    let Url = crate::ApiUrl(Endpoint, "realtime");
    let Url = if let Some(Rest) = Url.strip_prefix("https://") {
        format!("wss://{Rest}")
    } else if let Some(Rest) = Url.strip_prefix("http://") {
        format!("ws://{Rest}")
    } else {
        return Err(Fault::New(
            "Instance.Endpoint",
            "The Realtime API needs an HTTP endpoint",
        ));
    };
    if Model.is_empty()
        || !Model
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || b"-_.".contains(&B))
    {
        return Err(Fault::New("Model.Identity", "Invalid Realtime model ID"));
    }
    Ok(format!("{Url}?model={Model}"))
}

/// The output tokens a text may take when read aloud.
fn OutputBound(Speech: &Speech) -> u64 {
    (Speech.Text.chars().count() as u64).div_ceil(3) * AudioTokensPerSecond + 256
}

impl OpenAiSpeech {
    pub const Id: &'static str = "OpenAI-Speech";

    /// The session the text is read in: audio only, the voice and style in the instructions.
    pub fn Session(Speech: &Speech) -> Result<Value> {
        let Voice = match Speech.Voice {
            Some(Explicit) => Explicit,
            // An explicit driver setting overrides the provider preset.
            None => DefaultVoice,
        };
        if !Voices.contains(&Voice) {
            return Err(InvalidInput("Unknown OpenAI voice").Param("Voice", Voice.to_owned()));
        }
        let mut Instructions = String::from(
            "You are a text-to-speech reader. Read the user's message aloud exactly as written, word for word, in its own language. Do not answer it, comment on it, add to it or leave anything out.",
        );
        if let Some(Style) = Speech.Style {
            Instructions.push_str(&format!(" Speak in this style: {Style}"));
        }
        Ok(json!({"type":"session.update","session":{
            "type":"realtime","output_modalities":["audio"],"instructions":Instructions,
            "audio":{"output":{"format":{"type":"audio/pcm","rate":Rate},"voice":Voice}}
        }}))
    }

    pub fn Messages(Speech: &Speech) -> Result<Vec<Value>> {
        Ok(vec![
            Self::Session(Speech)?,
            json!({"type":"conversation.item.create","item":{"type":"message","role":"user",
                "content":[{"type":"input_text","text":Speech.Text}]}}),
            json!({"type":"response.create","response":{"output_modalities":["audio"],
                "max_output_tokens":OutputBound(Speech)}}),
        ])
    }

    async fn Synthesize(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Speech = ParseSpeech(&Binding.Binding.Parameters, Input)?;
        let Messages = Self::Messages(&Speech)?;
        let Model = Binding.Binding.Model.as_deref().expect("validated model");
        let mut Request = RealtimeUrl(&Binding.Instance.Endpoint, Model)?
            .into_client_request()
            .map_err(|_| Fault::New("Instance.Endpoint", "Invalid Realtime endpoint"))?;
        if let Some(Secret) = self.Transport.Secret(&Binding.Instance).await? {
            let Value = HeaderValue::from_str(&format!("Bearer {Secret}"))
                .map_err(|_| Fault::New("Secret.Invalid", "Credential is not a valid header"))?;
            Request.headers_mut().insert("Authorization", Value);
        }
        // Device TLS also enables AWS-LC. Keep the existing speech transport
        // on ring without installing a process-wide crypto provider.
        use tokio_rustls::rustls;
        let Tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| Failure("TLS unavailable"))?
        .with_root_certificates(rustls::RootCertStore::from_iter(
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
        ))
        .with_no_client_auth();
        let Socket = tokio_tungstenite::connect_async_tls_with_config(
            Request,
            None,
            false,
            Some(tokio_tungstenite::Connector::Rustls(Tls.into())),
        );
        let (mut Socket, _) = tokio::time::timeout(Connect, Socket)
            .await
            .map_err(|_| Failure("connection timed out"))?
            .map_err(|Error| match Error {
                tokio_tungstenite::tungstenite::Error::Http(Response)
                    if [401, 403, 429].contains(&Response.status().as_u16()) =>
                {
                    Fault::New("Capability.Refused", "Speech provider refused the request")
                        .Param("Status", u64::from(Response.status().as_u16()))
                }
                Error => Failure(&Error.to_string()),
            })?;
        for Message in &Messages {
            Socket
                .send(Message::Text(Message.to_string().into()))
                .await
                .map_err(|Error| Failure(&Error.to_string()))?;
        }
        let mut Pcm = Vec::new();
        let Done = loop {
            let Message = tokio::select! {
                () = Context.Control.Cancel.cancelled() => {
                    let _ = Socket.send(Message::Text(json!({"type":"response.cancel"}).to_string().into())).await;
                    let _ = Socket.close(None).await;
                    return Err(Fault::Cancelled());
                }
                Message = Socket.next() => Message,
            };
            let Text = match Message {
                Some(Ok(Message::Text(Text))) => Text,
                Some(Ok(Message::Close(_))) | None => {
                    return Err(Failure("the session closed before the speech was done"));
                }
                Some(Ok(_)) => continue,
                Some(Err(Error)) => return Err(Failure(&Error.to_string())),
            };
            let Event: Value = serde_json::from_str(Text.as_str())
                .map_err(|_| InvalidOutput("Speech provider sent invalid JSON"))?;
            match Event["type"].as_str() {
                Some("response.output_audio.delta") => {
                    let Chunk = Event["delta"]
                        .as_str()
                        .and_then(|Data| STANDARD.decode(Data).ok())
                        .ok_or_else(|| InvalidOutput("Provider returned undecodable audio"))?;
                    Pcm.extend_from_slice(&Chunk);
                    if Pcm.len() > LimitArtifactBytes as usize {
                        return Err(InvalidOutput("Speech exceeds the artifact size limit"));
                    }
                }
                Some("response.done") => break Event,
                Some("error") => {
                    let Message = crate::OptionalText(&Event["error"]["message"]);
                    return Err(Fault::New(
                        "Capability.Http",
                        "Speech provider rejected the request",
                    )
                    .Param("Detail", Message.chars().take(300).collect::<String>()));
                }
                _ => {}
            }
        };
        if Socket.close(None).await.is_err() {
            eprintln!("Realtime speech close failed");
        }
        let Response = &Done["response"];
        if Response["status"] != "completed" {
            return Err(
                Fault::New("Capability.Output", "The speech response did not complete").Param(
                    "Status",
                    crate::OptionalText(&Response["status"]).to_owned(),
                ),
            );
        }
        if Pcm.is_empty() {
            return Err(Fault::New(
                "Speech.Refused",
                "The provider refused to generate the media",
            )
            .Param("Reason", "NO_AUDIO"));
        }
        let Usage = Response["usage"].clone();
        UsageBytes(&Usage)?;
        let Wave = crate::Media::Wave(&Pcm, Rate, 1, 16);
        let Media = crate::Media::Inspect(&Wave)?;
        let Duration = Pcm.len() as f64 / f64::from(Rate * 2);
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

#[async_trait::async_trait]
impl CapabilityDriver for OpenAiSpeech {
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
            Family: Some("OpenAI".into()),
            Capabilities: vec![SpeechCapability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: false,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:realtime", Self::Id).as_bytes())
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
        if let Some(Voice) = Resolved.Binding.Parameters["Voice"].as_str()
            && !Voices.contains(&Voice)
        {
            return Err(Fault::New("Binding.Parameters", "Unknown OpenAI voice"));
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Self::Session(&ParseSpeech(&Resolved.Binding.Parameters, Input)?)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input,"Parameters":Resolved.Binding.Parameters
        })))
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::OpenAiRealtime(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self.CostBound(Resolved, Input)?.expect("speech bound");
        Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Speech = ParseSpeech(&Resolved.Binding.Parameters, Input)?;
        Ok(Some(CostBound {
            InputTokens: (Speech.Text.len() + Speech.Style.map_or(0, str::len)) as u64 + 512,
            OutputTokens: OutputBound(&Speech),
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

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn RealtimeUrlUsesWebSockets() {
        assert_eq!(
            RealtimeUrl("https://api.openai.com", "gpt-realtime-2.1-mini").unwrap(),
            "wss://api.openai.com/v1/realtime?model=gpt-realtime-2.1-mini"
        );
    }

    #[test]
    fn SessionCarriesVoiceAndStyle() {
        let Input = json!({"Text":"hello","Voice":"cedar","Style":"calm"});
        let Request = ParseSpeech(&Value::Null, &Input).unwrap();
        let Session = OpenAiSpeech::Session(&Request).unwrap();
        assert_eq!(Session["session"]["audio"]["output"]["voice"], "cedar");
        assert!(
            Session["session"]["instructions"]
                .as_str()
                .unwrap()
                .ends_with("calm")
        );
        let Unknown = json!({"Text":"hello","Voice":"Kore"});
        assert!(OpenAiSpeech::Session(&ParseSpeech(&Value::Null, &Unknown).unwrap()).is_err());
    }
}
