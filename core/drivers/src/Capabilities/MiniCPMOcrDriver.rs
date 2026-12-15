//! MiniCPM-OCR plain-text recognition through a configured vLLM instance.
use super::*;
use ArmillaryProtocol::{ArtifactRef, LimitImageAttachmentDimension, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use image::{ImageFormat, ImageReader, Limits, imageops::FilterType};
use std::io::Cursor;

const Prompt: &str = "Text Recognition:";
const MaxTokens: u64 = 4096;

pub struct MiniCpmOcr {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn ArtifactId(Input: &Value) -> Result<&str> {
    Input["ArtifactId"]
        .as_str()
        .filter(|Id| !Id.is_empty() && Id.len() <= 128)
        .ok_or_else(|| InvalidInput("OCR needs a Session image attachment ID"))
}

fn Session(Context: Option<&SessionContext>) -> Result<&str> {
    Context
        .map(|Context| Context.SessionId.as_str())
        .ok_or_else(|| InvalidInput("OCR requires an owning Session"))
}

fn CheckImage(Reference: &ArtifactRef) -> Result<()> {
    if Reference.Metadata["Kind"] != "ImageAttachment"
        || !matches!(Reference.MediaType.as_str(), "image/png" | "image/jpeg")
    {
        return Err(InvalidInput(
            "OCR input must be an imported PNG or JPEG image",
        ));
    }
    Ok(())
}

fn PreparedImage(Bytes: Vec<u8>) -> Result<String> {
    let mut Reader = ImageReader::new(Cursor::new(Bytes))
        .with_guessed_format()
        .map_err(|_| InvalidInput("Could not determine the attached image format"))?;
    let mut Limits = Limits::default();
    Limits.max_image_width = Some(LimitImageAttachmentDimension as u32);
    Limits.max_image_height = Some(LimitImageAttachmentDimension as u32);
    Limits.max_alloc = Some(160 * 1024 * 1024);
    Reader.limits(Limits);
    let Image = Reader
        .decode()
        .map_err(|_| InvalidInput("Could not decode the attached image"))?;
    let Max = LimitImageAttachmentDimension as u32;
    let Largest = Image.width().max(Image.height());
    let Scale = Max
        .checked_div(Largest)
        .ok_or_else(|| InvalidInput("The attached image has no pixels"))?
        .clamp(1, 2);
    let Rgb = Image.to_rgb8();
    let Normalized = if Scale == 2 {
        image::imageops::resize(
            &Rgb,
            Rgb.width() * 2,
            Rgb.height() * 2,
            FilterType::Lanczos3,
        )
    } else {
        Rgb
    };
    let mut Png = Cursor::new(Vec::new());
    Normalized
        .write_to(&mut Png, ImageFormat::Png)
        .map_err(|_| InvalidInput("Could not encode the OCR image"))?;
    Ok(format!(
        "data:image/png;base64,{}",
        STANDARD.encode(Png.into_inner())
    ))
}

impl Provider for MiniCpmOcr {
    const Id: &'static str = "MiniCPM-OCR";
    const Capability: &'static str = "Vision.Ocr";
    const Refusals: &'static [u16] = crate::Transport::OpenaiRefusals;
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }

    fn Request(
        &self,
        Resolved: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        let Data = Input["Image"]
            .as_str()
            .ok_or_else(|| InvalidInput("Missing prepared OCR image"))?;
        Ok((
            crate::ApiUrl(&Resolved.Instance.Endpoint, "chat/completions"),
            json!({
                "model":Model,
                "temperature":0,
                "max_tokens":MaxTokens,
                "messages":[{"role":"user","content":[
                    {"type":"image_url","image_url":{"url":Data}},
                    {"type":"text","text":Prompt}
                ]}]
            }),
        ))
    }

    fn Usage(&self, Body: &Value) -> Value {
        // Some compatible deployments omit usage counters for this operation.
        match Body.get("usage") {
            Some(Usage) => Usage.clone(),
            None => json!({}),
        }
    }

    fn Output(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let Choice = Body["choices"]
            .as_array()
            .filter(|Choices| Choices.len() == 1)
            .and_then(|Choices| Choices.first())
            .filter(|Choice| {
                Choice["finish_reason"] == "stop" && Choice["message"]["role"] == "assistant"
            })
            .ok_or_else(|| InvalidOutput("OCR returned no complete recognition result"))?;
        let Text = Choice["message"]["content"]
            .as_str()
            .ok_or_else(|| InvalidOutput("OCR response has no recognized text field"))?;
        const PreviewCharacters: usize = 512;
        let Characters = Text.chars().count();
        let Preview: String = Text.chars().take(PreviewCharacters).collect();
        Ok((
            json!({"Text":Text,"Source":Input["Source"]}),
            json!({"Source":Input["Source"],"Characters":Characters,"Preview":Preview,"Truncated":Characters>PreviewCharacters}),
        ))
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for MiniCpmOcr {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        super::Manifest::<Self>()
    }

    fn ImplementationDigest(&self) -> String {
        super::ImplementationDigest::<Self>()
    }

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
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Endpoint":crate::ApiUrl(&Binding.Instance.Endpoint, "chat/completions"),
            "Model":Binding.Binding.Model,
            "SourceArtifactId":ArtifactId(Input)?,
            "Profile":"MiniCPM-OCR",
            "Prompt":Prompt,
            "MaxTokens":MaxTokens,
        })))
    }

    fn NativeUsage(&self, Usage: &Value) -> ArmillaryProtocol::GatewayUsage {
        crate::Usage::Chat(Usage)
    }

    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Reference = self
            .Artifacts
            .Describe(Session(Context)?, ArtifactId(Input)?)
            .await?;
        CheckImage(&Reference)
    }

    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let (Reference, Bytes) = self
            .Artifacts
            .Read(
                &Context.SessionId,
                ArtifactId(Input)?,
                LimitMediaAttachmentBytes as usize,
            )
            .await?;
        CheckImage(&Reference)?;
        let Image = tokio::task::spawn_blocking(move || PreparedImage(Bytes))
            .await
            .map_err(|Error| Fault::New("Task.OcrImage", Error.to_string()))??;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Native =
            json!({"Image":Image,"Source":{"ArtifactId":Reference.Id,"Sha256":Reference.Sha256}});
        let (Endpoint, Body) = super::Request(self, Resolved, &Native)?;
        super::Exchange(self, Resolved, Endpoint, Body, &Native).await
    }
}
