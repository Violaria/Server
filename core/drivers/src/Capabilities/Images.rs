//! Cloud image generation: OpenAI Images and Gemini image output. Each image becomes a Session artifact.
use super::*;
use ArmillaryProtocol::{ArtifactRef, GatewayUsage, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{
    RequestBuilder,
    multipart::{Form, Part},
};

const ImageCapability: &str = "Image.Generate";
const ImageTypes: &[&str] = &["image/png", "image/jpeg"];
const InputFields: &[&str] = &[
    "Prompt",
    "Size",
    "Quality",
    "Count",
    "References",
    "Background",
    "Format",
];
const ParameterNames: &[&str] = &["Size", "Quality", "Format"];
/// Input tokens reserved for one reference image.
const ReferenceTokens: u64 = 10_000;
/// The error body read to explain a rejected request.
const ErrorBytes: usize = 64 * 1024;

pub struct OpenAiImages {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

pub struct GeminiImages {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn InvalidParameters() -> Fault {
    Fault::New("Binding.Parameters", "Invalid image generation parameters")
}

fn Refused(Reason: &str) -> Fault {
    Fault::New(
        "Image.Refused",
        "The provider refused to generate the image",
    )
    .Param("Reason", Reason.to_owned())
}

/// One generation request: the call input over the binding's defaults.
#[derive(Debug, PartialEq)]
pub struct Generation<'a> {
    pub Prompt: &'a str,
    /// `auto`, or the width and height.
    pub Size: Option<(u32, u32)>,
    pub Quality: &'a str,
    pub Count: u64,
    pub References: Vec<&'a str>,
    pub Background: Option<&'a str>,
    pub Format: &'a str,
}

fn Size(Value: &Value) -> Result<Option<(u32, u32)>> {
    let Text = Value
        .as_str()
        .ok_or_else(|| InvalidInput("Size is auto or WIDTHxHEIGHT"))?;
    if Text == "auto" {
        return Ok(None);
    }
    let (Width, Height) = Text
        .split_once('x')
        .and_then(|(Width, Height)| Some((Width.parse().ok()?, Height.parse().ok()?)))
        .filter(|(Width, Height): &(u32, u32)| {
            (16..=4096).contains(Width) && (16..=4096).contains(Height)
        })
        .ok_or_else(|| InvalidInput("Size is auto or WIDTHxHEIGHT"))?;
    Ok(Some((Width, Height)))
}

fn Choice<'a>(Value: &'a Value, Allowed: &[&str], Fault: fn() -> Fault) -> Result<&'a str> {
    Value
        .as_str()
        .filter(|Value| Allowed.contains(Value))
        .ok_or_else(Fault)
}

fn CheckParameters(Parameters: &Value) -> Result<()> {
    let Parameters = Parameters.as_object().ok_or_else(InvalidParameters)?;
    for (Key, Value) in Parameters {
        match Key.as_str() {
            "Size" => {
                Size(Value).map_err(|_| InvalidParameters())?;
            }
            "Quality" => {
                Choice(Value, &["auto", "low", "medium", "high"], InvalidParameters)?;
            }
            "Format" => {
                Choice(Value, &["png", "jpeg"], InvalidParameters)?;
            }
            _ => return Err(InvalidParameters().Param("Parameter", Key.clone())),
        }
    }
    debug_assert!(
        Parameters
            .keys()
            .all(|Key| ParameterNames.contains(&Key.as_str()))
    );
    Ok(())
}

/// The request a call input makes with the binding's defaults.
pub fn ParseGeneration<'a>(Parameters: &'a Value, Input: &'a Value) -> Result<Generation<'a>> {
    let Object = Input
        .as_object()
        .ok_or_else(|| InvalidInput("Image generation input is an object"))?;
    if let Some(Key) = Object
        .keys()
        .find(|Key| !InputFields.contains(&Key.as_str()))
    {
        return Err(InvalidInput("Unsupported image generation field").Param("Field", Key.clone()));
    }
    let Prompt = Input["Prompt"]
        .as_str()
        .filter(|Prompt| !Prompt.trim().is_empty() && Prompt.chars().count() <= 32_000)
        .ok_or_else(|| {
            InvalidInput("Image generation requires a prompt of at most 32000 characters")
        })?;
    let Field = |Key: &str| {
        Some(&Input[Key])
            .filter(|Value| !Value.is_null())
            .or_else(|| Some(&Parameters[Key]).filter(|Value| !Value.is_null()))
    };
    let Invalid = || InvalidInput("Unsupported image generation option");
    let References = match &Input["References"] {
        Value::Null => vec![],
        Value => {
            let Items = Value
                .as_array()
                .filter(|Items| !Items.is_empty() && Items.len() <= 14)
                .ok_or_else(|| InvalidInput("References are 1 to 14 image artifact IDs"))?;
            let mut References = Vec::with_capacity(Items.len());
            for Item in Items {
                let Id = Item
                    .as_str()
                    .filter(|Id| !Id.is_empty() && Id.len() <= 128 && !References.contains(Id))
                    .ok_or_else(|| InvalidInput("References are distinct image artifact IDs"))?;
                References.push(Id);
            }
            References
        }
    };
    Ok(Generation {
        Prompt,
        Size: Field("Size").map(Size).transpose()?.flatten(),
        Quality: match Field("Quality")
            .map(|Value| Choice(Value, &["auto", "low", "medium", "high"], Invalid))
            .transpose()?
        {
            Some(Explicit) => Explicit,
            // Use the driver preset only for omitted image options.
            None => "auto",
        },
        Count: match &Input["Count"] {
            Value::Null => 1,
            Value => Value
                .as_u64()
                .filter(|Count| (1..=4).contains(Count))
                .ok_or_else(|| InvalidInput("Count is 1 to 4"))?,
        },
        References,
        Background: match &Input["Background"] {
            Value::Null => None,
            Value => Some(Choice(Value, &["auto", "opaque", "transparent"], Invalid)?),
        },
        Format: match Field("Format")
            .map(|Value| Choice(Value, &["png", "jpeg"], Invalid))
            .transpose()?
        {
            Some(Explicit) => Explicit,
            // Use the driver preset only for omitted image options.
            None => "png",
        },
    })
}

pub(super) fn CheckCapability(Resolved: &ResolvedCapability) -> Result<()> {
    let Capability = &Resolved.Capability;
    if Capability.Id != ImageCapability
        || Capability.Version != "1.0.0"
        || Capability.Streaming
        || Capability.SideEffect != SideEffect::None
    {
        return Err(Fault::New(
            "Capability.Unsupported",
            "Driver does not implement this capability version or effect",
        ));
    }
    if Resolved.Binding.Model.as_deref().is_none_or(str::is_empty) {
        return Err(Fault::New("Binding.Model", "This driver requires a model"));
    }
    CheckParameters(&Resolved.Binding.Parameters)
}

/// OpenAI sizes: sides divisible by 16, at most 3840, an aspect ratio within 3:1, at most 3840×2160 pixels.
fn OpenAiSize(Size: Option<(u32, u32)>) -> Result<String> {
    let Some((Width, Height)) = Size else {
        return Ok("auto".into());
    };
    let (Long, Short) = (Width.max(Height), Width.min(Height));
    if Width % 16 != 0
        || Height % 16 != 0
        || Long > 3840
        || Long > Short * 3
        || u64::from(Width) * u64::from(Height) > 3840 * 2160
    {
        return Err(InvalidInput(
            "OpenAI image sizes have sides divisible by 16, at most 3840 and 3840×2160 pixels, within 3:1",
        )
        .Param("Size", format!("{Width}x{Height}")));
    }
    Ok(format!("{Width}x{Height}"))
}

/// Output tokens of one OpenAI image at most: the `gpt-image-1` count of its quality at 1024×1024 scaled by area,
/// four times over, since GPT image 2 models spend about twice that. `auto` may choose about two megapixels.
pub fn OpenAiImageTokens(Size: Option<(u32, u32)>, Quality: &str) -> u64 {
    let Base: u64 = match Quality {
        "low" => 272,
        "medium" => 1056,
        _ => 4160,
    };
    let (Width, Height) = match Size {
        Some(Explicit) => Explicit,
        // Use the driver preset only for omitted image options.
        None => (2048, 1024),
    };
    let Pixels = u64::from(Width) * u64::from(Height);
    4 * (Base * Pixels).div_ceil(1024 * 1024)
}

/// Output tokens of one Gemini image at most: the 4K image count with room for thinking.
pub const GeminiImageTokens: u64 = 4096;

/// Gemini aspect ratios the image models accept.
const Aspects: &[(&str, u32, u32)] = &[
    ("1:1", 1, 1),
    ("2:3", 2, 3),
    ("3:2", 3, 2),
    ("3:4", 3, 4),
    ("4:3", 4, 3),
    ("4:5", 4, 5),
    ("5:4", 5, 4),
    ("9:16", 9, 16),
    ("16:9", 16, 9),
    ("21:9", 21, 9),
];

/// Gemini's image configuration for a request: the nearest aspect ratio and a resolution.
pub fn GeminiImageConfig(Generation: &Generation) -> Value {
    let mut Config = json!({});
    if let Some((Width, Height)) = Generation.Size {
        let Ratio = (f64::from(Width) / f64::from(Height)).ln();
        let Nearest = Aspects
            .iter()
            .min_by(|A, B| {
                let Distance = |(_, W, H): &&(&str, u32, u32)| {
                    (Ratio - (f64::from(*W) / f64::from(*H)).ln()).abs()
                };
                Distance(A).total_cmp(&Distance(B))
            })
            .expect("aspect ratios");
        Config["aspectRatio"] = json!(Nearest.0);
    }
    let Resolution = match Generation.Quality {
        "low" | "medium" => Some("1K"),
        "high" => Some("2K"),
        _ => Generation
            .Size
            .map(|(Width, Height)| if Width.max(Height) > 1024 { "2K" } else { "1K" }),
    };
    if let Some(Resolution) = Resolution {
        Config["imageSize"] = json!(Resolution);
    }
    Config
}

fn Bounds(Input: u64, Output: u64) -> Vec<QuotaBound> {
    [("Input", Input), ("Output", Output)]
        .into_iter()
        .map(|(Metric, Quantity)| QuotaBound {
            Metric: Metric.into(),
            Unit: "Token".into(),
            Currency: None,
            Quantity: Quantity.to_string(),
        })
        .collect()
}

/// Reads the reference images of a call from its Session.
pub(super) async fn References(
    Artifacts: &dyn SessionMediaPort,
    Context: &SessionContext,
    Generation: &Generation<'_>,
) -> Result<Vec<(ArtifactRef, Vec<u8>)>> {
    let mut Result = Vec::with_capacity(Generation.References.len());
    for Id in &Generation.References {
        let (Reference, Bytes) = Artifacts
            .Read(&Context.SessionId, Id, LimitMediaAttachmentBytes as usize)
            .await?;
        crate::Media::Require(&Reference, ImageTypes)?;
        Result.push((Reference, Bytes));
    }
    Ok(Result)
}

async fn CheckReferences(
    Artifacts: &dyn SessionMediaPort,
    Context: Option<&SessionContext>,
    Input: &Value,
) -> Result<()> {
    let Context =
        Context.ok_or_else(|| InvalidInput("Image generation needs an owning Session"))?;
    let Generation = ParseGeneration(&Value::Null, Input)?;
    for Id in &Generation.References {
        let Reference = Artifacts.Describe(&Context.SessionId, Id).await?;
        crate::Media::Require(&Reference, ImageTypes)?;
    }
    Ok(())
}

/// Stores one generated image as a Session artifact.
async fn Publish(
    Artifacts: &dyn SessionMediaPort,
    Provider: &str,
    Context: &SessionContext,
    Binding: &ResolvedCapability,
    CallId: &str,
    Index: usize,
    Bytes: &[u8],
) -> Result<ArtifactRef> {
    if Bytes.len() > LimitMediaAttachmentBytes as usize {
        return Err(InvalidOutput(
            "Generated image exceeds the media size limit",
        ));
    }
    let Media = crate::Media::Inspect(Bytes)?;
    if !ImageTypes.contains(&Media.ContentType) {
        return Err(InvalidOutput("Provider did not return a PNG or JPEG image"));
    }
    Artifacts
        .PublishMedia(
            &Context.SessionId,
            Bytes,
            Media.ContentType,
            json!({"Kind":"MediaResult","Provider":Provider,"RunId":Context.RunId,"CallId":CallId,
               "Binding":Binding.Binding.Id,"Revision":Binding.Binding.Revision,
               "OutputIndex":Index,"Format":Media.Properties}),
        )
        .await
}

pub(super) fn Decode(Data: &Value) -> Result<Vec<u8>> {
    Data.as_str()
        .and_then(|Data| STANDARD.decode(Data).ok())
        .ok_or_else(|| InvalidOutput("Provider returned an undecodable image"))
}

/// A rejected response: the documented refusal, or the provider's error message as a parameter.
async fn Rejection(Response: reqwest::Response, Refusals: &[u16]) -> Fault {
    let Fault = crate::Transport::ResponseFailure(
        &Response,
        Refusals,
        "Capability.Http",
        "Image provider rejected the request",
    );
    let Body = BoundedBody(Response, ErrorBytes)
        .await
        .ok()
        .and_then(|Bytes| serde_json::from_slice::<Value>(&Bytes).ok())
        .unwrap_or(Value::Null);
    let Error = &Body["error"];
    if let Some(Code) = Error["code"]
        .as_str()
        .filter(|Code| matches!(*Code, "moderation_blocked" | "content_policy_violation"))
    {
        return Refused(Code);
    }
    match Error["message"].as_str() {
        Some(Message) => Fault.Param("Detail", Message.chars().take(300).collect::<String>()),
        None => Fault,
    }
}

pub(super) async fn Send(
    Request: RequestBuilder,
    Context: &SessionContext,
    Refusals: &[u16],
    Limit: usize,
) -> Result<Value> {
    if Context.Control.Cancel.is_cancelled() {
        return Err(Fault::Cancelled());
    }
    let Response = Request.send().await.map_err(|Error| {
        crate::Transport::RequestFailure(
            Error,
            "Capability.Unavailable",
            "Image provider is unavailable",
        )
    })?;
    if !Response.status().is_success() {
        return Err(Rejection(Response, Refusals).await);
    }
    let Bytes = BoundedBody(Response, Limit).await?;
    serde_json::from_slice(&Bytes)
        .map_err(|_| InvalidOutput("Image provider returned invalid JSON"))
}

impl OpenAiImages {
    pub const Id: &'static str = "OpenAI-Images";
    /// The native request for a call: generations without references, edits with them.
    pub fn Body(Model: &str, Generation: &Generation) -> Result<Value> {
        let mut Body = json!({
            "model":Model,"prompt":Generation.Prompt,"n":Generation.Count,
            "size":OpenAiSize(Generation.Size)?,"quality":Generation.Quality,
            "output_format":Generation.Format,
        });
        if let Some(Background) = Generation.Background {
            Body["background"] = json!(Background);
        }
        Ok(Body)
    }
    async fn Generate(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Generation = ParseGeneration(&Binding.Binding.Parameters, Input)?;
        let Model = Binding.Binding.Model.as_deref().expect("validated model");
        let Body = Self::Body(Model, &Generation)?;
        let References = References(self.Artifacts.as_ref(), Context, &Generation).await?;
        let Path = if References.is_empty() {
            "images/generations"
        } else {
            "images/edits"
        };
        let Url = crate::ApiUrl(&Binding.Instance.Endpoint, Path);
        let mut Request = self.Transport.ClientFor(&Url).post(&Url);
        Request = if References.is_empty() {
            Request.json(&Body)
        } else {
            let mut Form = Form::new();
            for (Key, Value) in Body.as_object().expect("request object") {
                let Text = Value
                    .as_str()
                    .map_or_else(|| Value.to_string(), str::to_owned);
                Form = Form.text(Key.clone(), Text);
            }
            for (Index, (Reference, Bytes)) in References.into_iter().enumerate() {
                let Extension = if Reference.MediaType == "image/png" {
                    "png"
                } else {
                    "jpg"
                };
                let Part = Part::bytes(Bytes)
                    .file_name(format!("reference{Index}.{Extension}"))
                    .mime_str(&Reference.MediaType)
                    .map_err(|_| InvalidInput("Could not prepare a reference image"))?;
                Form = Form.part("image[]", Part);
            }
            Request.multipart(Form)
        };
        if let Some(Secret) = self.Transport.Secret(&Binding.Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        let Response = Send(
            Request,
            Context,
            crate::Transport::OpenaiRefusals,
            Binding.Binding.MaxOutputBytes as usize,
        )
        .await?;
        let Data = Response["data"]
            .as_array()
            .filter(|Data| Data.len() as u64 == Generation.Count)
            .ok_or_else(|| InvalidOutput("Provider returned a different number of images"))?;
        let mut Images = Vec::with_capacity(Data.len());
        for (Index, Item) in Data.iter().enumerate() {
            let Bytes = Decode(&Item["b64_json"])?;
            Images.push(
                Publish(
                    self.Artifacts.as_ref(),
                    Self::Id,
                    Context,
                    Binding,
                    CallId,
                    Index,
                    &Bytes,
                )
                .await?,
            );
        }
        let Revised = Data
            .iter()
            .find_map(|Item| Item["revised_prompt"].as_str())
            .map(|Text| Text.chars().take(32_000).collect::<String>());
        Output(Images, Revised, Response["usage"].clone())
    }
}

pub(super) fn Output(
    Images: Vec<ArtifactRef>,
    Revised: Option<String>,
    Usage: Value,
) -> Result<CapabilityOutput> {
    let mut Data =
        json!({"Images":Images.iter().map(|Image| Image.Id.clone()).collect::<Vec<_>>()});
    if let Some(Revised) = Revised {
        Data["RevisedPrompt"] = json!(Revised);
    }
    if ArmillaryServerPorts::StableJson::ToVec(&Usage)
        .map_err(|_| InvalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(InvalidOutput("Usage exceeds its byte limit"));
    }
    Ok(CapabilityOutput {
        Summary: json!({"Images":Images.len()}),
        Data,
        Usage,
        Artifacts: Images,
    })
}

/// The Gemini model path segment of a binding's model.
pub(super) fn GeminiModel(Model: &str) -> Result<&str> {
    let Name = crate::GeminiModelName(Model);
    if Name.is_empty()
        || Name == "."
        || Name == ".."
        || !Name
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || b"-_.".contains(&Byte))
    {
        return Err(Fault::New(
            "Model.Identity",
            "GenerateContent requires a model ID, not an arbitrary URL path",
        ));
    }
    Ok(Name)
}

pub(super) fn GeminiBase(Endpoint: &str) -> String {
    let Trimmed = Endpoint.trim_end_matches('/');
    if Trimmed.ends_with("/v1beta") || Trimmed.ends_with("/v1") {
        Trimmed.into()
    } else {
        format!("{Trimmed}/v1beta")
    }
}

/// Sums the usage of several Gemini responses: counts, and per-modality details.
fn GeminiUsage(Responses: &[Value]) -> Value {
    let mut Total = serde_json::Map::new();
    for Response in Responses {
        let Some(Usage) = Response["usageMetadata"].as_object() else {
            continue;
        };
        for (Key, Value) in Usage {
            if let Some(Count) = Value.as_u64() {
                let Sum = Total.get(Key).and_then(Value::as_u64).unwrap_or(0);
                Total.insert(Key.clone(), json!(Sum.saturating_add(Count)));
            } else if let Some(Items) = Value.as_array() {
                let Entry = Total.entry(Key.clone()).or_insert_with(|| json!([]));
                let List = Entry.as_array_mut().expect("details");
                for Item in Items {
                    let (Some(Modality), Some(Count)) =
                        (Item["modality"].as_str(), Item["tokenCount"].as_u64())
                    else {
                        continue;
                    };
                    match List
                        .iter_mut()
                        .find(|Existing| Existing["modality"] == Modality)
                    {
                        Some(Existing) => {
                            let Sum = crate::Usage::TokenCount(&Existing["tokenCount"]);
                            Existing["tokenCount"] = json!(Sum.saturating_add(Count));
                        }
                        None => List.push(json!({"modality":Modality,"tokenCount":Count})),
                    }
                }
            }
        }
    }
    Value::Object(Total)
}

/// The image of a Gemini response: its last image part that is not a thought, or the refusal it states.
pub fn GeminiImage(Response: &Value) -> Result<Vec<u8>> {
    if let Some(Reason) = Response["promptFeedback"]["blockReason"].as_str() {
        return Err(Refused(Reason));
    }
    let Candidate = &Response["candidates"][0];
    let Image = Candidate["content"]["parts"].as_array().and_then(|Parts| {
        Parts
            .iter()
            .rev()
            .find(|Part| Part["thought"] != true && Part["inlineData"]["data"].is_string())
    });
    match Image {
        Some(Part) => Decode(&Part["inlineData"]["data"]),
        None => Err(Refused(crate::TextOr(
            &Candidate["finishReason"],
            "NO_IMAGE",
        ))),
    }
}

impl GeminiImages {
    pub const Id: &'static str = "Gemini-Images";
    const Refusals: &'static [u16] = &[403, 404, 429, 503];
    pub fn Body(Generation: &Generation, References: &[(ArtifactRef, Vec<u8>)]) -> Value {
        let mut Parts: Vec<Value> = References
            .iter()
            .map(|(Reference, Bytes)| {
                json!({"inlineData":{"mimeType":Reference.MediaType,"data":STANDARD.encode(Bytes)}})
            })
            .collect();
        Parts.push(json!({"text":Generation.Prompt}));
        let mut Config = json!({"responseModalities":["IMAGE"]});
        let Image = GeminiImageConfig(Generation);
        if Image.as_object().is_some_and(|Image| !Image.is_empty()) {
            Config["imageConfig"] = Image;
        }
        json!({"contents":[{"role":"user","parts":Parts}],"generationConfig":Config})
    }
    async fn Generate(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Generation = ParseGeneration(&Binding.Binding.Parameters, Input)?;
        let Model = GeminiModel(Binding.Binding.Model.as_deref().expect("validated model"))?;
        let References = References(self.Artifacts.as_ref(), Context, &Generation).await?;
        let Body = Self::Body(&Generation, &References);
        let Url = format!(
            "{}/models/{Model}:generateContent",
            GeminiBase(&Binding.Instance.Endpoint)
        );
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        // A Gemini response holds one image, so each image is its own request.
        let mut Responses = Vec::new();
        let mut Images = Vec::new();
        for Index in 0..Generation.Count as usize {
            let mut Request = self.Transport.ClientFor(&Url).post(&Url).json(&Body);
            if let Some(Secret) = &Secret {
                Request = Request.header("x-goog-api-key", crate::Native::SecretHeader(Secret)?);
            }
            let Response = Send(
                Request,
                Context,
                Self::Refusals,
                Binding.Binding.MaxOutputBytes as usize,
            )
            .await?;
            let Bytes = GeminiImage(&Response);
            Responses.push(json!({"usageMetadata":Response["usageMetadata"]}));
            let Bytes = match Bytes {
                Ok(Bytes) => Bytes,
                // A refusal after earlier images keeps them; the usage of every request is settled.
                Err(Fault) if Images.is_empty() => return Err(Fault),
                Err(_) => break,
            };
            Images.push(
                Publish(
                    self.Artifacts.as_ref(),
                    Self::Id,
                    Context,
                    Binding,
                    CallId,
                    Index,
                    &Bytes,
                )
                .await?,
            );
        }
        Output(Images, None, GeminiUsage(&Responses))
    }
}

macro_rules! ImageDriver {
    ($Name:ty, $Family:literal, $Usage:path, $PerImage:expr) => {
        #[async_trait::async_trait]
        impl CapabilityDriver for $Name {
            fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
                ArmillaryServerPorts::CapabilityService::SpecializedInference
            }
            fn Manifest(&self) -> DriverManifest {
                DriverManifest {
                    PromptCacheSeconds: None,
                    NativeTools: None,
                    Id: Self::Id.into(), Version: "1.0.0".into(), Protocol: Self::Id.into(),
                    Family: Some($Family.into()),
                    Capabilities: vec![ImageCapability.into()], ModelRecipes: None,
                    InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
                    ModelParametersSchema: None, RemoteCancellation: false,
                }
            }
            fn ImplementationDigest(&self) -> String { Digest(format!("{}:images", Self::Id).as_bytes()) }
            fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
                if Instance.Driver != Self::Id {
                    return Err(Fault::New("Driver.Missing", "Instance selects a different driver"));
                }
                self.Transport.ValidateInstance(Instance, &[])
            }
            async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
                self.ValidateInstance(Instance)?;
                Ok(json!({"Ready":true}))
            }
            fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
                self.ValidateInstance(&Resolved.Instance)?;
                CheckCapability(Resolved)
            }
            fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
                self.Validate(Resolved)?;
                let Generation = ParseGeneration(&Resolved.Binding.Parameters, Input)?;
                if Self::Id == OpenAiImages::Id {
                    OpenAiSize(Generation.Size)?;
                }
                Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
                    "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
                    "Input":Input,"Parameters":Resolved.Binding.Parameters
                })))
            }
            async fn ValidateSessionInput(&self, Context: Option<&SessionContext>, Input: &Value) -> Result<()> {
                CheckReferences(self.Artifacts.as_ref(), Context, Input).await
            }
            fn NativeUsage(&self, Usage: &Value) -> GatewayUsage { $Usage(Usage) }
            fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
                let Bound = self.CostBound(Resolved, Input)?.expect("image bound");
                Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
            }
            fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
                let Generation = ParseGeneration(&Resolved.Binding.Parameters, Input)?;
                let PerImage: fn(&Generation) -> u64 = $PerImage;
                let Prompt = Generation.Prompt.len() as u64
                    + Generation.References.len() as u64 * ReferenceTokens;
                // Gemini sends the prompt once per image; OpenAI once for all.
                let Input = if Self::Id == GeminiImages::Id { Prompt * Generation.Count } else { Prompt };
                Ok(Some(CostBound {
                    InputTokens: Input,
                    OutputTokens: Generation.Count * PerImage(&Generation),
                    Requests: Default::default(),
                    ..Default::default()
                }))
            }
            async fn Invoke(&self, Context: &SessionContext, Resolved: &ResolvedCapability, CallId: &str, Input: &Value)
                -> Result<CapabilityOutput> {
                self.Validate(Resolved)?;
                self.Generate(Context, Resolved, CallId, Input).await
            }
        }
    };
}

ImageDriver!(
    OpenAiImages,
    "openai",
    crate::Usage::OpenAiImages,
    |Generation| { OpenAiImageTokens(Generation.Size, Generation.Quality) }
);
ImageDriver!(GeminiImages, "Gemini", crate::Usage::GeminiImages, |_| {
    GeminiImageTokens
});
