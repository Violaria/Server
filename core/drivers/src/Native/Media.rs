//! Media in model history. A request sends the bytes of the media its model
//! reads, newest first within a bound; any other medium is sent as a descriptor
//! the model can pass to OCR, ASR or vision. Provider tool activity becomes text
//! for any model other than the one that ran it.
use super::*;
use ArmillaryProtocol::{ArtifactRef, Message, ModelBinding, NativeToolActivity};
use ArmillaryServerPorts::Native::NativeResponses;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

/// Media bytes in one request, below the smallest provider request limit (Gemini, 20 MB).
const MediaBytes: u64 = 16 * 1024 * 1024;
/// Tool-result images sent per request; older ones become descriptors.
const ToolImageCount: usize = 4;
/// The binding capabilities that declare which media a model reads.
pub(super) const Inputs: &[&str] = &["ImageInput", "DocumentInput", "AudioInput"];

/// The binding capability a medium needs, if a model can read it at all.
pub(super) fn Capability(MediaType: &str) -> Option<&'static str> {
    match MediaType {
        "image/png" | "image/jpeg" | "image/webp" => Some("ImageInput"),
        "application/pdf" => Some("DocumentInput"),
        "audio/wav" => Some("AudioInput"),
        _ => None,
    }
}

/// A binding may declare only the media its driver writes.
pub(super) fn ValidateBinding(Binding: &ModelBinding, Encodes: &[&str]) -> Result<()> {
    for Declared in &Binding.Capabilities {
        if Inputs.contains(&Declared.as_str()) && !Encodes.contains(&Declared.as_str()) {
            return Err(Fault::New(
                "Model.Capability",
                "The driver cannot send this medium to its model",
            )
            .Param("Capability", Declared.as_str()));
        }
    }
    Ok(())
}

/// The media a request sends as bytes, by artifact ID.
#[derive(Default)]
pub(super) struct Media {
    Bytes: BTreeMap<String, Vec<u8>>,
}

impl Media {
    /// Reads the media this request sends. `encodes` lists the media the driver
    /// writes and `toolImages` whether it writes images into tool results; the
    /// binding's capabilities decide which of them its model reads.
    pub(super) async fn Load(
        Context: &InferenceContext<'_>,
        Native: &NativeResponses,
        Messages: &[Message],
        Encodes: &[&str],
        ToolImages: bool,
    ) -> Result<Self> {
        let Reads: Vec<&str> = Encodes
            .iter()
            .copied()
            .filter(|Input| Context.Binding.Capabilities.iter().any(|Own| Own == Input))
            .collect();
        let mut Media = Self::default();
        let (mut Total, mut Images) = (0u64, 0usize);
        for Message in Messages.iter().rev() {
            let mut Found: Vec<(&ArtifactRef, bool)> = Vec::new();
            for Block in &Message.Blocks {
                match (Block.Kind.as_str(), &Block.Artifact, &Block.ToolResult) {
                    ("Artifact", Some(Reference), _) if Message.Role == "User" => {
                        Found.push((Reference, false));
                    }
                    ("ToolResult", _, Some(Result)) if ToolImages => {
                        Found.extend(Result.Artifacts.iter().map(|Reference| (Reference, true)));
                    }
                    _ => {}
                }
            }
            for (Reference, FromTool) in Found.into_iter().rev() {
                let Some(Input) = Capability(&Reference.MediaType) else {
                    continue;
                };
                let Ok(Size) = Reference.Size.parse::<u64>() else {
                    continue;
                };
                if !Reads.contains(&Input)
                    || Media.Bytes.contains_key(&Reference.Id)
                    || (FromTool && (Input != "ImageInput" || Images >= ToolImageCount))
                    || Total + Size > MediaBytes
                    || !Context.OwnsArtifact(&Reference.Owner)
                {
                    continue;
                }
                let Bytes = Native.ReadMedia(Context, Reference).await?;
                Total += Size;
                Images += usize::from(FromTool);
                Media.Bytes.insert(Reference.Id.clone(), Bytes);
            }
        }
        Ok(Media)
    }
    /// The medium's bytes in base64, when this request sends them.
    pub(super) fn Base64(&self, Reference: &ArtifactRef) -> Option<String> {
        self.Bytes
            .get(&Reference.Id)
            .map(|Bytes| STANDARD.encode(Bytes))
    }
    /// The medium as a data URL, when this request sends it.
    pub(super) fn DataUrl(&self, Reference: &ArtifactRef) -> Option<String> {
        self.Base64(Reference)
            .map(|Data| format!("data:{};base64,{Data}", Reference.MediaType))
    }
    /// Images of a tool result this request sends, in order.
    pub(super) fn ToolImages<'a>(&self, Artifacts: &'a [ArtifactRef]) -> Vec<&'a ArtifactRef> {
        Artifacts
            .iter()
            .filter(|Reference| {
                Capability(&Reference.MediaType) == Some("ImageInput")
                    && self.Bytes.contains_key(&Reference.Id)
            })
            .collect()
    }
}

/// The text a model receives for a medium it is not sent.
pub(super) fn Descriptor(Reference: &ArtifactRef) -> String {
    let mut Artifact =
        json!({"Id":Reference.Id,"MediaType":Reference.MediaType,"Size":Reference.Size});
    for Key in ["Width", "Height", "DurationMs"] {
        if let Some(Value) = Reference.Metadata.get(Key) {
            Artifact[Key] = Value.clone();
        }
    }
    ArmillaryServerPorts::StableJson::ToString(&json!({ "Artifact": Artifact })).expect("JSON")
}

/// The text a model receives for provider tool activity it did not run itself.
pub(super) fn ActivityText(Activity: &NativeToolActivity) -> String {
    let mut Text = format!("[{} {}]", Activity.Tool, Activity.Status);
    if let Some(Input) = Activity.Input.as_deref().filter(|Input| !Input.is_empty()) {
        Text.push(' ');
        Text.push_str(Input);
    }
    for Source in Activity.Sources.iter().flatten() {
        Text.push_str("\n- ");
        if let Some(Title) = Source.Title.as_deref().filter(|Title| !Title.is_empty()) {
            Text.push_str(Title);
            Text.push_str(" — ");
        }
        Text.push_str(&Source.Url);
    }
    if let Some(Output) = Activity
        .Output
        .as_deref()
        .filter(|Output| !Output.is_empty())
    {
        Text.push('\n');
        Text.push_str(Output);
    }
    Text
}

/// The bytes of media payloads in a request body and the input those media are
/// counted as: an image 2,000 tokens, a PDF 2,000 per 100 KiB, audio one token
/// per KiB. The byte estimate would otherwise count base64 as text.
pub(super) fn PayloadMeasure(Body: &Value) -> (u64, u64) {
    fn Counted(MediaType: &str, Length: u64) -> u64 {
        match MediaType {
            "application/pdf" => 2_000 * (Length * 3 / 4 / 102_400 + 1),
            "audio/wav" => Length * 3 / 4 / 1024 + 1,
            _ => 2_000,
        }
    }
    fn Walk(Value: &Value, Total: &mut (u64, u64)) {
        match Value {
            Value::String(Text) => {
                if let Some(Rest) = Text.strip_prefix("data:")
                    && let Some((MediaType, _)) = Rest.split_once(";base64,")
                {
                    let Length = Text.len() as u64;
                    Total.0 += Length;
                    Total.1 += Counted(MediaType, Length);
                }
            }
            Value::Array(Items) => Items.iter().for_each(|Item| Walk(Item, Total)),
            Value::Object(Fields) => {
                let Declared = Fields
                    .get("media_type")
                    .or_else(|| Fields.get("mimeType"))
                    .and_then(Value::as_str);
                for (Key, Item) in Fields {
                    match (Key.as_str(), Declared, Item.as_str()) {
                        ("data", Some(MediaType), Some(Data)) => {
                            let Length = Data.len() as u64;
                            Total.0 += Length;
                            Total.1 += Counted(MediaType, Length);
                        }
                        _ => Walk(Item, Total),
                    }
                }
            }
            _ => {}
        }
    }
    let mut Total = (0, 0);
    Walk(Body, &mut Total);
    Total
}
