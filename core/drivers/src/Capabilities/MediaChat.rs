//! Native vLLM vision and Qwen ASR using scoped attachments.
use super::*;
use ArmillaryProtocol::{GatewayUsage, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};

pub struct VllmVision {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

pub struct QwenAsr {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

trait AttachmentProvider: Provider {
    const Media: &'static [&'static str];
    fn Reader(&self) -> &dyn SessionMediaPort;
}

pub(super) fn ArtifactId(Input: &Value) -> Result<&str> {
    Input["ArtifactId"]
        .as_str()
        .filter(|Id| !Id.is_empty() && Id.len() <= 128)
        .ok_or_else(|| InvalidInput("A Session media artifact ID is required"))
}

fn CompleteText(Body: &Value) -> Result<&str> {
    Body["choices"]
        .as_array()
        .filter(|Choices| Choices.len() == 1)
        .and_then(|Choices| Choices.first())
        .filter(|Choice| {
            Choice["finish_reason"] == "stop" && Choice["message"]["role"] == "assistant"
        })
        .and_then(|Choice| Choice["message"]["content"].as_str())
        .ok_or_else(|| InvalidOutput("Provider did not return a complete media analysis"))
}

fn Usage(Body: &Value) -> Value {
    match Body.get("usage") {
        Some(Value) => Value.clone(),
        None => json!({}),
    }
}

fn Question(Input: &Value) -> Result<&str> {
    Input["Question"]
        .as_str()
        .filter(|Question| !Question.trim().is_empty() && Question.chars().count() <= 2048)
        .ok_or_else(|| InvalidInput("Visual analysis needs a question of at most 2048 characters"))
}

impl Provider for VllmVision {
    const Id: &'static str = "vLLM-Vision";
    const Capability: &'static str = "Vision.Describe";
    const Refusals: &'static [u16] = crate::Transport::OpenaiRefusals;
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Request(
        &self,
        Binding: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        Ok((
            crate::ApiUrl(&Binding.Instance.Endpoint, "chat/completions"),
            json!({"model":Model,"temperature":0,"max_tokens":2048,
                "chat_template_kwargs":{"enable_thinking":false},
                "messages":[
                    {"role":"system","content":"Answer from the visible image. State when evidence is insufficient."},
                    {"role":"user","content":[
                        {"type":"image_url","image_url":{"url":Input["Uri"]}},
                        {"type":"text","text":Question(&Input["Parameters"])?}
                    ]}
                ]
            }),
        ))
    }
    fn Usage(&self, Body: &Value) -> Value {
        Usage(Body)
    }
    fn Output(
        &self,
        _Binding: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let Text = CompleteText(Body)?;
        Ok((
            json!({"Text":Text,"Source":Input["Source"]}),
            json!({"Preview":Text.chars().take(512).collect::<String>(),"Source":Input["Source"]}),
        ))
    }
}

impl AttachmentProvider for VllmVision {
    const Media: &'static [&'static str] = &["image/jpeg", "image/png"];
    fn Reader(&self) -> &dyn SessionMediaPort {
        self.Artifacts.as_ref()
    }
}

impl Provider for QwenAsr {
    const Id: &'static str = "Qwen3-ASR";
    const Capability: &'static str = "Audio.Transcribe";
    const Refusals: &'static [u16] = crate::Transport::OpenaiRefusals;
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Request(
        &self,
        Binding: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        Ok((
            crate::ApiUrl(&Binding.Instance.Endpoint, "chat/completions"),
            json!({"model":Model,"temperature":0,"max_tokens":8192,
                "messages":[{"role":"user","content":[{"type":"audio_url","audio_url":{"url":Input["Uri"]}}]}]}),
        ))
    }
    fn Usage(&self, Body: &Value) -> Value {
        Usage(Body)
    }
    fn Output(
        &self,
        _Binding: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let (Language, Text) = CompleteText(Body)?
            .split_once("<asr_text>")
            .ok_or_else(|| InvalidOutput("Qwen ASR response has no transcript marker"))?;
        let Language = Language
            .strip_prefix("language ")
            .map(str::trim)
            .filter(|Name| !Name.is_empty() && Name.chars().count() <= 48)
            .ok_or_else(|| InvalidOutput("Qwen ASR response has no supported language marker"))?;
        Ok((
            json!({"Text":Text,"Language":Language,"Source":Input["Source"]}),
            json!({"Language":Language,"Preview":Text.chars().take(512).collect::<String>(),"Source":Input["Source"]}),
        ))
    }
}

impl AttachmentProvider for QwenAsr {
    const Media: &'static [&'static str] = &["audio/wav"];
    fn Reader(&self) -> &dyn SessionMediaPort {
        self.Artifacts.as_ref()
    }
}

async fn Attach<P: AttachmentProvider>(
    Driver: &P,
    Context: &SessionContext,
    Binding: &ResolvedCapability,
    Input: &Value,
) -> Result<CapabilityOutput> {
    let (Source, Bytes) = Driver
        .Reader()
        .Read(
            &Context.SessionId,
            ArtifactId(Input)?,
            LimitMediaAttachmentBytes as usize,
        )
        .await?;
    crate::Media::Require(&Source, P::Media)?;
    if Context.Control.Cancel.is_cancelled() {
        return Err(Fault::Cancelled());
    }
    let Uri = format!(
        "data:{};base64,{}",
        Source.MediaType,
        STANDARD.encode(Bytes)
    );
    let Native = json!({"Uri":Uri,"Parameters":Input,"Source":{"ArtifactId":Source.Id,"Sha256":Source.Sha256}});
    let (Endpoint, mut Body) = super::Request(Driver, Binding, &Native)?;
    let Screen = Source.Metadata["PhoneScreen"] == true;
    if Screen || Source.Metadata["PhoneButton"] == true {
        if Screen {
            Body["max_tokens"] = json!(32);
        }
        if P::Id != "vLLM-Vision" || !super::LocalPhoneEndpoint(&Binding.Instance.Endpoint) {
            return Err(InvalidInput("Private media requires local vision"));
        }
        // Filter before returning to the gateway, including the usage object.
        let Reply = super::Answer(Driver, Binding, Endpoint, Body)
            .await
            .map_err(|_| InvalidOutput("Local button recognition unavailable"))?;
        let Filtered = if Screen {
            super::PhoneFrame::Location(CompleteText(&Reply)?, &Reply["usage"])?
        } else {
            super::PhoneFrame::Classification(CompleteText(&Reply)?, &Reply["usage"])?
        };
        return Ok(super::PhoneFrame::Describe(Filtered, &Native["Source"]));
    }
    super::Exchange(Driver, Binding, Endpoint, Body, &Native).await
}

macro_rules! AttachmentChatDriver {
    ($Name:ty) => {
        #[async_trait::async_trait]
        impl CapabilityDriver for $Name {
            fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
                ArmillaryServerPorts::CapabilityService::SpecializedInference
            }
            fn Manifest(&self) -> DriverManifest { super::Manifest::<Self>() }
            fn ImplementationDigest(&self) -> String { super::ImplementationDigest::<Self>() }
            fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
                super::ValidateInstance(self, Instance)
            }
            async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
                self.ValidateInstance(Instance)?;
                self.Transport.Probe(Instance).await
            }
            fn Validate(&self, Binding: &ResolvedCapability) -> Result<()> {
                super::Validate(self, Binding)
            }
            fn Preflight(&self, Binding: &ResolvedCapability, Input: &Value) -> Result<String> {
                self.Validate(Binding)?;
                ArtifactId(Input)?;
                Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
                    "Endpoint":Binding.Instance.Endpoint,"Model":Binding.Binding.Model,
                    "Profile":Self::Id,"Input":Input
                })))
            }
            fn NativeUsage(&self, Usage: &Value) -> GatewayUsage { crate::Usage::Chat(Usage) }
            async fn ValidateSessionInput(&self, Context: Option<&SessionContext>, Input: &Value) -> Result<()> {
                let Context = Context.ok_or_else(|| InvalidInput("Media analysis requires a Session"))?;
                let Source = self.Reader().Describe(&Context.SessionId, ArtifactId(Input)?).await?;
                crate::Media::Require(&Source, Self::Media)
            }
            async fn Invoke(&self, Context: &SessionContext, Binding: &ResolvedCapability, _CallId: &str, Input: &Value)
                -> Result<CapabilityOutput> {
                Attach(self, Context, Binding, Input).await
            }
        }
    };
}

AttachmentChatDriver!(VllmVision);
AttachmentChatDriver!(QwenAsr);
