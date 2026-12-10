//! MiniCPM-OCR plain-text recognition through a configured vLLM instance.
use super::*;
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{
    ArtifactRef, LIMIT_IMAGE_ATTACHMENT_DIMENSION, LIMIT_MEDIA_ATTACHMENT_BYTES,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use image::{ImageFormat, ImageReader, Limits, imageops::FilterType};
use std::io::Cursor;

const PROMPT: &str = "Text Recognition:";
const MAX_TOKENS: u64 = 4096;

pub struct MiniCpmOcr {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

fn artifactId(input: &Value) -> Result<&str> {
    input["artifactId"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .ok_or_else(|| invalidInput("OCR needs a Session image attachment ID"))
}

fn session(context: Option<&SessionContext>) -> Result<&str> {
    context
        .map(|context| context.sessionId.as_str())
        .ok_or_else(|| invalidInput("OCR requires an owning Session"))
}

fn checkImage(reference: &ArtifactRef) -> Result<()> {
    if reference.metadata["kind"] != "imageAttachment"
        || !matches!(reference.mediaType.as_str(), "image/png" | "image/jpeg")
    {
        return Err(invalidInput(
            "OCR input must be an imported PNG or JPEG image",
        ));
    }
    Ok(())
}

fn preparedImage(bytes: Vec<u8>) -> Result<String> {
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|_| invalidInput("Could not determine the attached image format"))?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(LIMIT_IMAGE_ATTACHMENT_DIMENSION as u32);
    limits.max_image_height = Some(LIMIT_IMAGE_ATTACHMENT_DIMENSION as u32);
    limits.max_alloc = Some(160 * 1024 * 1024);
    reader.limits(limits);
    let image = reader
        .decode()
        .map_err(|_| invalidInput("Could not decode the attached image"))?;
    let max = LIMIT_IMAGE_ATTACHMENT_DIMENSION as u32;
    let largest = image.width().max(image.height());
    let scale = max
        .checked_div(largest)
        .ok_or_else(|| invalidInput("The attached image has no pixels"))?
        .clamp(1, 2);
    let rgb = image.to_rgb8();
    let normalized = if scale == 2 {
        image::imageops::resize(
            &rgb,
            rgb.width() * 2,
            rgb.height() * 2,
            FilterType::Lanczos3,
        )
    } else {
        rgb
    };
    let mut png = Cursor::new(Vec::new());
    normalized
        .write_to(&mut png, ImageFormat::Png)
        .map_err(|_| invalidInput("Could not encode the OCR image"))?;
    Ok(format!(
        "data:image/png;base64,{}",
        STANDARD.encode(png.into_inner())
    ))
}

impl Provider for MiniCpmOcr {
    const ID: &'static str = "MiniCPM-OCR";
    const CAPABILITY: &'static str = "vision.ocr";
    const REFUSALS: &'static [u16] = crate::transport::OPENAI_REFUSALS;
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }

    fn request(
        &self,
        resolved: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        let data = input["image"]
            .as_str()
            .ok_or_else(|| invalidInput("Missing prepared OCR image"))?;
        Ok((
            crate::apiUrl(&resolved.instance.endpoint, "chat/completions"),
            json!({
                "model":model,
                "temperature":0,
                "max_tokens":MAX_TOKENS,
                "messages":[{"role":"user","content":[
                    {"type":"image_url","image_url":{"url":data}},
                    {"type":"text","text":PROMPT}
                ]}]
            }),
        ))
    }

    fn usage(&self, body: &Value) -> Value {
        // Some compatible deployments omit usage counters for this operation.
        match body.get("usage") {
            Some(usage) => usage.clone(),
            None => json!({}),
        }
    }

    fn output(
        &self,
        _resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let choice = body["choices"]
            .as_array()
            .filter(|choices| choices.len() == 1)
            .and_then(|choices| choices.first())
            .filter(|choice| {
                choice["finish_reason"] == "stop" && choice["message"]["role"] == "assistant"
            })
            .ok_or_else(|| invalidOutput("OCR returned no complete recognition result"))?;
        let text = choice["message"]["content"]
            .as_str()
            .ok_or_else(|| invalidOutput("OCR response has no recognized text field"))?;
        const PREVIEW_CHARACTERS: usize = 512;
        let characters = text.chars().count();
        let preview: String = text.chars().take(PREVIEW_CHARACTERS).collect();
        Ok((
            json!({"text":text,"source":input["source"]}),
            json!({"source":input["source"],"characters":characters,"preview":preview,"truncated":characters>PREVIEW_CHARACTERS}),
        ))
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for MiniCpmOcr {
    fn manifest(&self) -> DriverManifest {
        super::manifest::<Self>()
    }

    fn implementationDigest(&self) -> String {
        super::implementationDigest::<Self>()
    }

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
        Ok(armillaryCore::stableJson::digest(&json!({
            "endpoint":crate::apiUrl(&binding.instance.endpoint, "chat/completions"),
            "model":binding.binding.model,
            "sourceArtifactId":artifactId(input)?,
            "profile":"MiniCPM-OCR",
            "prompt":PROMPT,
            "maxTokens":MAX_TOKENS,
        })))
    }

    fn nativeUsage(&self, usage: &Value) -> armillaryProtocol::GatewayUsage {
        crate::usage::chat(usage)
    }

    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        let reference = self
            .artifacts
            .describe(session(context)?, artifactId(input)?)
            .await?;
        checkImage(&reference)
    }

    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        _callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let (reference, bytes) = self
            .artifacts
            .read(
                &context.sessionId,
                artifactId(input)?,
                LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
            )
            .await?;
        checkImage(&reference)?;
        let image = tokio::task::spawn_blocking(move || preparedImage(bytes))
            .await
            .map_err(|error| Fault::new("task.ocrImage", error.to_string()))??;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let native =
            json!({"image":image,"source":{"artifactId":reference.id,"sha256":reference.sha256}});
        let (endpoint, body) = super::request(self, resolved, &native)?;
        super::exchange(self, resolved, endpoint, body, &native).await
    }
}
