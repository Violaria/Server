//! Native vLLM vision and Qwen ASR using scoped attachments.
use super::*;
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{GatewayUsage, LIMIT_MEDIA_ATTACHMENT_BYTES};
use base64::{Engine, engine::general_purpose::STANDARD};

pub struct VllmVision {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

pub struct QwenAsr {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

trait AttachmentProvider: Provider {
    const MEDIA: &'static [&'static str];
    fn reader(&self) -> &dyn SessionMediaPort;
}

pub(super) fn artifactId(input: &Value) -> Result<&str> {
    input["artifactId"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .ok_or_else(|| invalidInput("A Session media artifact ID is required"))
}

fn completeText(body: &Value) -> Result<&str> {
    body["choices"]
        .as_array()
        .filter(|choices| choices.len() == 1)
        .and_then(|choices| choices.first())
        .filter(|choice| {
            choice["finish_reason"] == "stop" && choice["message"]["role"] == "assistant"
        })
        .and_then(|choice| choice["message"]["content"].as_str())
        .ok_or_else(|| invalidOutput("Provider did not return a complete media analysis"))
}

fn usage(body: &Value) -> Value {
    match body.get("usage") {
        Some(value) => value.clone(),
        None => json!({}),
    }
}

fn question(input: &Value) -> Result<&str> {
    input["question"]
        .as_str()
        .filter(|question| !question.trim().is_empty() && question.chars().count() <= 2048)
        .ok_or_else(|| invalidInput("Visual analysis needs a question of at most 2048 characters"))
}

impl Provider for VllmVision {
    const ID: &'static str = "vLLM-Vision";
    const CAPABILITY: &'static str = "vision.describe";
    const REFUSALS: &'static [u16] = crate::transport::OPENAI_REFUSALS;
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn request(
        &self,
        binding: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        Ok((
            crate::apiUrl(&binding.instance.endpoint, "chat/completions"),
            json!({"model":model,"temperature":0,"max_tokens":2048,
                "chat_template_kwargs":{"enable_thinking":false},
                "messages":[
                    {"role":"system","content":"Answer from the visible image. State when evidence is insufficient."},
                    {"role":"user","content":[
                        {"type":"image_url","image_url":{"url":input["uri"]}},
                        {"type":"text","text":question(&input["parameters"])?}
                    ]}
                ]
            }),
        ))
    }
    fn usage(&self, body: &Value) -> Value {
        usage(body)
    }
    fn output(
        &self,
        _binding: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let text = completeText(body)?;
        Ok((
            json!({"text":text,"source":input["source"]}),
            json!({"preview":text.chars().take(512).collect::<String>(),"source":input["source"]}),
        ))
    }
}

impl AttachmentProvider for VllmVision {
    const MEDIA: &'static [&'static str] = &["image/jpeg", "image/png"];
    fn reader(&self) -> &dyn SessionMediaPort {
        self.artifacts.as_ref()
    }
}

impl Provider for QwenAsr {
    const ID: &'static str = "Qwen3-ASR";
    const CAPABILITY: &'static str = "audio.transcribe";
    const REFUSALS: &'static [u16] = crate::transport::OPENAI_REFUSALS;
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn request(
        &self,
        binding: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        Ok((
            crate::apiUrl(&binding.instance.endpoint, "chat/completions"),
            json!({"model":model,"temperature":0,"max_tokens":8192,
                "messages":[{"role":"user","content":[{"type":"audio_url","audio_url":{"url":input["uri"]}}]}]}),
        ))
    }
    fn usage(&self, body: &Value) -> Value {
        usage(body)
    }
    fn output(
        &self,
        _binding: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let (language, text) = completeText(body)?
            .split_once("<asr_text>")
            .ok_or_else(|| invalidOutput("Qwen ASR response has no transcript marker"))?;
        let language = language
            .strip_prefix("language ")
            .map(str::trim)
            .filter(|name| !name.is_empty() && name.chars().count() <= 48)
            .ok_or_else(|| invalidOutput("Qwen ASR response has no supported language marker"))?;
        Ok((
            json!({"text":text,"language":language,"source":input["source"]}),
            json!({"language":language,"preview":text.chars().take(512).collect::<String>(),"source":input["source"]}),
        ))
    }
}

impl AttachmentProvider for QwenAsr {
    const MEDIA: &'static [&'static str] = &["audio/wav"];
    fn reader(&self) -> &dyn SessionMediaPort {
        self.artifacts.as_ref()
    }
}

async fn attach<P: AttachmentProvider>(
    driver: &P,
    context: &SessionContext,
    binding: &ResolvedCapability,
    input: &Value,
) -> Result<CapabilityOutput> {
    let (source, bytes) = driver
        .reader()
        .read(
            &context.sessionId,
            artifactId(input)?,
            LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
        )
        .await?;
    crate::media::require(&source, P::MEDIA)?;
    if context.control.cancel.is_cancelled() {
        return Err(Fault::cancelled());
    }
    let uri = format!(
        "data:{};base64,{}",
        source.mediaType,
        STANDARD.encode(bytes)
    );
    let native = json!({"uri":uri,"parameters":input,"source":{"artifactId":source.id,"sha256":source.sha256}});
    let (endpoint, body) = super::request(driver, binding, &native)?;
    super::exchange(driver, binding, endpoint, body, &native).await
}

macro_rules! attachmentChatDriver {
    ($name:ty) => {
        #[async_trait::async_trait]
        impl CapabilityDriver for $name {
            fn manifest(&self) -> DriverManifest { super::manifest::<Self>() }
            fn implementationDigest(&self) -> String { super::implementationDigest::<Self>() }
            fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
                super::validateInstance(self, instance)
            }
            async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
                self.validateInstance(instance)?;
                self.transport.probe(instance).await
            }
            fn validate(&self, binding: &ResolvedCapability) -> Result<()> {
                super::validate(self, binding)
            }
            fn preflight(&self, binding: &ResolvedCapability, input: &Value) -> Result<String> {
                self.validate(binding)?;
                artifactId(input)?;
                Ok(armillaryCore::stableJson::digest(&json!({
                    "endpoint":binding.instance.endpoint,"model":binding.binding.model,
                    "profile":Self::ID,"input":input
                })))
            }
            fn nativeUsage(&self, usage: &Value) -> GatewayUsage { crate::usage::chat(usage) }
            async fn validateSessionInput(&self, context: Option<&SessionContext>, input: &Value) -> Result<()> {
                let context = context.ok_or_else(|| invalidInput("Media analysis requires a Session"))?;
                let source = self.reader().describe(&context.sessionId, artifactId(input)?).await?;
                crate::media::require(&source, Self::MEDIA)
            }
            async fn invoke(&self, context: &SessionContext, binding: &ResolvedCapability, _callId: &str, input: &Value)
                -> Result<CapabilityOutput> {
                attach(self, context, binding, input).await
            }
        }
    };
}

attachmentChatDriver!(VllmVision);
attachmentChatDriver!(QwenAsr);
