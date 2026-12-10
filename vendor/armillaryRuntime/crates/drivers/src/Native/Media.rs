//! Media in model history. A request sends the bytes of the media its model
//! reads, newest first within a bound; any other medium is sent as a descriptor
//! the model can pass to OCR, ASR or vision. Provider tool activity becomes text
//! for any model other than the one that ran it.
use super::*;
use ArmillaryCore::Native::NativeResponses;
use ArmillaryProtocol::{ArtifactRef, Message, ModelBinding, NativeToolActivity};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

/// Media bytes in one request, below the smallest provider request limit (Gemini, 20 MB).
const MEDIA_BYTES: u64 = 16 * 1024 * 1024;
/// Tool-result images sent per request; older ones become descriptors.
const TOOL_IMAGES: usize = 4;
/// The binding capabilities that declare which media a model reads.
pub(super) const INPUTS: &[&str] = &["imageInput", "documentInput", "audioInput"];

/// The binding capability a medium needs, if a model can read it at all.
pub(super) fn capability(mediaType: &str) -> Option<&'static str> {
    match mediaType {
        "image/png" | "image/jpeg" | "image/webp" => Some("imageInput"),
        "application/pdf" => Some("documentInput"),
        "audio/wav" => Some("audioInput"),
        _ => None,
    }
}

/// A binding may declare only the media its driver writes.
pub(super) fn validateBinding(binding: &ModelBinding, encodes: &[&str]) -> Result<()> {
    for declared in &binding.capabilities {
        if INPUTS.contains(&declared.as_str()) && !encodes.contains(&declared.as_str()) {
            return Err(Fault::new(
                "model.capability",
                "The driver cannot send this medium to its model",
            )
            .param("capability", declared.as_str()));
        }
    }
    Ok(())
}

/// The media a request sends as bytes, by artifact ID.
#[derive(Default)]
pub(super) struct Media {
    bytes: BTreeMap<String, Vec<u8>>,
}

impl Media {
    /// Reads the media this request sends. `encodes` lists the media the driver
    /// writes and `toolImages` whether it writes images into tool results; the
    /// binding's capabilities decide which of them its model reads.
    pub(super) async fn load(
        context: &InferenceContext<'_>,
        native: &NativeResponses,
        messages: &[Message],
        encodes: &[&str],
        toolImages: bool,
    ) -> Result<Self> {
        let reads: Vec<&str> = encodes
            .iter()
            .copied()
            .filter(|input| context.binding.capabilities.iter().any(|own| own == input))
            .collect();
        let mut media = Self::default();
        let (mut total, mut images) = (0u64, 0usize);
        for message in messages.iter().rev() {
            let mut found: Vec<(&ArtifactRef, bool)> = Vec::new();
            for block in &message.blocks {
                match (block.kind.as_str(), &block.artifact, &block.toolResult) {
                    ("artifact", Some(reference), _) if message.role == "user" => {
                        found.push((reference, false));
                    }
                    ("toolResult", _, Some(result)) if toolImages => {
                        found.extend(result.artifacts.iter().map(|reference| (reference, true)));
                    }
                    _ => {}
                }
            }
            for (reference, fromTool) in found.into_iter().rev() {
                let Some(input) = capability(&reference.mediaType) else {
                    continue;
                };
                let Ok(size) = reference.size.parse::<u64>() else {
                    continue;
                };
                if !reads.contains(&input)
                    || media.bytes.contains_key(&reference.id)
                    || (fromTool && (input != "imageInput" || images >= TOOL_IMAGES))
                    || total + size > MEDIA_BYTES
                    || !context.ownsArtifact(&reference.owner)
                {
                    continue;
                }
                let bytes = native.readMedia(context, reference).await?;
                total += size;
                images += usize::from(fromTool);
                media.bytes.insert(reference.id.clone(), bytes);
            }
        }
        Ok(media)
    }
    /// The medium's bytes in base64, when this request sends them.
    pub(super) fn base64(&self, reference: &ArtifactRef) -> Option<String> {
        self.bytes
            .get(&reference.id)
            .map(|bytes| STANDARD.encode(bytes))
    }
    /// The medium as a data URL, when this request sends it.
    pub(super) fn dataUrl(&self, reference: &ArtifactRef) -> Option<String> {
        self.base64(reference)
            .map(|data| format!("data:{};base64,{data}", reference.mediaType))
    }
    /// Images of a tool result this request sends, in order.
    pub(super) fn toolImages<'a>(&self, artifacts: &'a [ArtifactRef]) -> Vec<&'a ArtifactRef> {
        artifacts
            .iter()
            .filter(|reference| {
                capability(&reference.mediaType) == Some("imageInput")
                    && self.bytes.contains_key(&reference.id)
            })
            .collect()
    }
}

/// The text a model receives for a medium it is not sent.
pub(super) fn descriptor(reference: &ArtifactRef) -> String {
    let mut artifact =
        json!({"id":reference.id,"mediaType":reference.mediaType,"size":reference.size});
    for key in ["width", "height", "durationMs"] {
        if let Some(value) = reference.metadata.get(key) {
            artifact[key] = value.clone();
        }
    }
    ArmillaryCore::StableJson::toString(&json!({ "artifact": artifact })).expect("JSON")
}

/// The text a model receives for provider tool activity it did not run itself.
pub(super) fn activityText(activity: &NativeToolActivity) -> String {
    let mut text = format!("[{} {}]", activity.tool, activity.status);
    if let Some(input) = activity.input.as_deref().filter(|input| !input.is_empty()) {
        text.push(' ');
        text.push_str(input);
    }
    for source in activity.sources.iter().flatten() {
        text.push_str("\n- ");
        if let Some(title) = source.title.as_deref().filter(|title| !title.is_empty()) {
            text.push_str(title);
            text.push_str(" — ");
        }
        text.push_str(&source.url);
    }
    if let Some(output) = activity
        .output
        .as_deref()
        .filter(|output| !output.is_empty())
    {
        text.push('\n');
        text.push_str(output);
    }
    text
}

/// The bytes of media payloads in a request body and the input those media are
/// counted as: an image 2,000 tokens, a PDF 2,000 per 100 KiB, audio one token
/// per KiB. The byte estimate would otherwise count base64 as text.
pub(super) fn payloadMeasure(body: &Value) -> (u64, u64) {
    fn counted(mediaType: &str, length: u64) -> u64 {
        match mediaType {
            "application/pdf" => 2_000 * (length * 3 / 4 / 102_400 + 1),
            "audio/wav" => length * 3 / 4 / 1024 + 1,
            _ => 2_000,
        }
    }
    fn walk(value: &Value, total: &mut (u64, u64)) {
        match value {
            Value::String(text) => {
                if let Some(rest) = text.strip_prefix("data:")
                    && let Some((mediaType, _)) = rest.split_once(";base64,")
                {
                    let length = text.len() as u64;
                    total.0 += length;
                    total.1 += counted(mediaType, length);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, total)),
            Value::Object(fields) => {
                let declared = fields
                    .get("media_type")
                    .or_else(|| fields.get("mimeType"))
                    .and_then(Value::as_str);
                for (key, item) in fields {
                    match (key.as_str(), declared, item.as_str()) {
                        ("data", Some(mediaType), Some(data)) => {
                            let length = data.len() as u64;
                            total.0 += length;
                            total.1 += counted(mediaType, length);
                        }
                        _ => walk(item, total),
                    }
                }
            }
            _ => {}
        }
    }
    let mut total = (0, 0);
    walk(body, &mut total);
    total
}
