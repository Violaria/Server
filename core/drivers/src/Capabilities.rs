//! One capability provider is one `CapabilityDriver`. Each owns its endpoint,
//! request body, response shape, usage fields and refusals; the HTTP exchange
//! and the binding checks they share are written once here.
use crate::{BoundedBody, HttpTransport};
use ArmillaryProtocol::{BackendInstance, DriverManifest, ResolvedCapability, SideEffect};
use ArmillaryServerPorts::{CapabilityDriver, CapabilityOutput, Digest, Fault, Result};
use serde_json::{Value, json};
use std::sync::Arc;

mod CohereRerankDriver;
mod ComfyVideo;
mod ConfluenceSource;
mod DecisionLogprobs;
mod ElasticsearchSearch;
mod GeminiMedia;
mod GeminiMusicGeneration;
mod GitLabProjects;
mod Images;
mod JmapMail;
mod Listen;
mod MarkdownSources;
mod MediaChat;
mod MediaWikiSource;
mod MiniCPMOcrDriver;
mod NotionPages;
mod OllamaEmbeddingDriver;
mod OpenAIEmbeddingDriver;
mod OpenAIRealtimeSpeech;
mod ProviderVoice;
mod RAGFlowSearch;
mod ScreenImage;
mod SeedImageGeneration;
mod SeedVideoGeneration;
mod Transcribe;
mod Triton;
mod VoiceSynthesis;
mod WikiText;
pub use CohereRerankDriver::CohereRerank;
pub use ComfyVideo::ComfyUiVideo;
pub use ConfluenceSource::Confluence;
pub use DecisionLogprobs::{DecisionProfile, Decisions, DeepSeekDecisions, VllmDecisions};
pub use ElasticsearchSearch::Elasticsearch;
pub use GeminiMedia::{
    GeminiAudio, GeminiSpeech, GeminiVideo, InteractionVideo, ParseSpeech, ParseVideo, Speech,
    Video, VideoTokensPerSecond,
};
pub use GeminiMusicGeneration::GeminiMusic;
pub use GitLabProjects::{GitLab, GitLabProject, GitLabSnippet};
pub use Images::{
    GeminiImage, GeminiImageConfig, GeminiImageTokens, GeminiImages, Generation, OpenAiImageTokens,
    OpenAiImages, ParseGeneration,
};
pub use JmapMail::{AttachmentBytes as MailAttachmentBytes, Jmap, MailCapability};
pub use Listen::GeminiListen;
pub use MarkdownSources::{
    Markdown, NoteDriver, NoteFolders, NotePassage, NoteRoot, NoteSelection, NoteSource,
    SnippetFolder, WikiFolder,
};
pub use MediaChat::{QwenAsr, VllmVision};
pub use MediaWikiSource::MediaWiki;
pub use MiniCPMOcrDriver::MiniCpmOcr;
pub use NotionPages::{Notion, NotionEntry, NotionParent};
pub use OllamaEmbeddingDriver::OllamaEmbed;
pub use OpenAIEmbeddingDriver::OpenAiEmbeddings;
pub use OpenAIRealtimeSpeech::{OpenAiSpeech, RealtimeUrl};
pub use ProviderVoice::{Provider as RealtimeProvider, RealtimeVoice};
pub use RAGFlowSearch::RagFlow;
pub use ScreenImage::{
    Bytes as ScreenImageBytes, Reduce as ReduceScreenImage, Sketch as SketchScreenImage,
};
pub use SeedImageGeneration::SeedImages;
pub use SeedVideoGeneration::SeedVideo;
pub use Transcribe::{GeminiTranscribe, OpenAiTranscribe, WaveSeconds};
pub use Triton::Triton as TritonDriver;
pub use VoiceSynthesis::{GptSoVits, RvcVoice};

/// What a model is told of a text result. The Host takes 16 KiB of summary, and
/// the whole text stays in the result itself.
fn Preview(Text: &str) -> String {
    let mut Left = 14_000_usize;
    Text.chars()
        .take_while(|Letter| {
            let Written = if Letter.is_control() {
                6
            } else {
                Letter.len_utf8().max(2)
            };
            let Fits = Written <= Left;
            Left = Left.saturating_sub(Written);
            Fits
        })
        .collect()
}

/// Every capability driver built into this crate, for one transport.
pub fn BuiltIn(Transport: &Arc<HttpTransport>) -> Vec<Arc<dyn CapabilityDriver>> {
    vec![
        Arc::new(OpenAiEmbeddings {
            Transport: Transport.clone(),
        }),
        Arc::new(CohereRerank {
            Transport: Transport.clone(),
        }),
        Arc::new(OllamaEmbed {
            Transport: Transport.clone(),
        }),
        Arc::new(RagFlow {
            Transport: Transport.clone(),
        }),
        Arc::new(Elasticsearch {
            Transport: Transport.clone(),
        }),
        Arc::new(MediaWiki {
            Transport: Transport.clone(),
        }),
        Arc::new(Confluence {
            Transport: Transport.clone(),
        }),
        Arc::new(Jmap {
            Transport: Transport.clone(),
        }),
    ]
}

/// What one provider decides about its HTTP capability.
trait Provider: Send + Sync {
    const Id: &'static str;
    const Capability: &'static str;
    /// Server family: drivers of one family share the instance's endpoint and credential.
    const Family: &'static str = "OpenAICompatible";
    /// Statuses with which this provider documents that it did not run the request.
    const Refusals: &'static [u16];
    /// Instance parameters this provider reads.
    const InstanceParameters: &'static [&'static str] = &[];
    /// Binding parameters this provider reads.
    const BindingParameters: &'static [&'static str] = &[];
    /// Whether its requests are reads of an address, without a body.
    const Reads: bool = false;
    /// Whether a binding names the model that serves it.
    const Model: bool = true;
    fn Transport(&self) -> &HttpTransport;
    /// Checks the parameters of a binding.
    fn Parameters(&self, Parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (Key, Value) in Parameters {
            if !Self::BindingParameters.contains(&Key.as_str())
                || !Value
                    .as_u64()
                    .is_some_and(|Number| (1..=16384).contains(&Number))
            {
                return Err(UnsupportedParameter(Key));
            }
        }
        Ok(())
    }
    /// Adds the instance's credential to a request.
    fn Authorize(
        &self,
        Request: reqwest::RequestBuilder,
        Secret: String,
    ) -> reqwest::RequestBuilder {
        Request.bearer_auth(Secret)
    }
    /// A read by which a service that lists no models answers that it is up.
    fn ProbeEndpoint(&self, _Instance: &BackendInstance) -> Option<String> {
        None
    }
    /// The collections of documents a service has, as its probe lists them.
    fn Collections(&self, _Body: &Value) -> Vec<Value> {
        vec![]
    }
    /// Endpoint and body of the native request for a validated binding.
    fn Request(
        &self,
        Resolved: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)>;
    /// The request after those already answered, for a provider whose result
    /// takes more than one; all their answers then make its output.
    fn Next(
        &self,
        _Resolved: &ResolvedCapability,
        _Input: &Value,
        _Answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        Ok(None)
    }
    /// Refuses an answer that reports a failure under a successful status.
    fn Accepted(&self, _Body: &Value) -> Result<()> {
        Ok(())
    }
    /// The provider's usage fields as they appear in its response.
    fn Usage(&self, Body: &Value) -> Value;
    /// Normalized data and summary of an accepted response.
    fn Output(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)>;
}

fn InvalidInput(Message: &str) -> Fault {
    Fault::New("Capability.Input", Message)
}
fn InvalidOutput(Message: &str) -> Fault {
    Fault::New("Capability.Output", Message)
}
fn Text(Value: &Value) -> Result<&str> {
    Value
        .as_str()
        .filter(|Text| {
            !Text.is_empty() && Text.chars().count() <= crate::Limits::CapabilityTextCharacters
        })
        .ok_or_else(|| {
            InvalidInput(&format!(
                "Expected nonempty text within {} characters",
                crate::Limits::CapabilityTextCharacters
            ))
        })
}
fn TextArray(Value: &Value) -> Result<Vec<&str>> {
    Value
        .as_array()
        .filter(|Items| !Items.is_empty() && Items.len() <= crate::Limits::CapabilityTexts)
        .ok_or_else(|| {
            InvalidInput(&format!(
                "Expected 1..{} texts",
                crate::Limits::CapabilityTexts
            ))
        })?
        .iter()
        .map(Text)
        .collect()
}

fn Manifest<P: Provider>() -> DriverManifest {
    DriverManifest {
        PromptCacheSeconds: None,
        NativeTools: None,
        ModelRecipes: None,
        Id: P::Id.into(),
        Family: Some(P::Family.into()),
        Version: "1.0.0".into(),
        Protocol: P::Id.into(),
        Capabilities: vec![P::Capability.into()],
        RemoteCancellation: false,
        InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(
            P::InstanceParameters,
        )),
        ModelParametersSchema: None,
    }
}
fn ImplementationDigest<P: Provider>() -> String {
    Digest(format!("{}:armillaryCapabilities", P::Id).as_bytes())
}
fn ValidateInstance<P: Provider>(Provider: &P, Instance: &BackendInstance) -> Result<()> {
    if Instance.Driver != P::Id {
        return Err(Fault::New(
            "Driver.Missing",
            "Instance selects a different driver",
        ));
    }
    Provider
        .Transport()
        .ValidateInstance(Instance, P::InstanceParameters)
}
fn Validate<P: Provider>(Provider: &P, Resolved: &ResolvedCapability) -> Result<()> {
    ValidateInstance(Provider, &Resolved.Instance)?;
    if Resolved.Capability.Id != P::Capability
        || Resolved.Capability.Version != "1.0.0"
        || Resolved.Capability.Streaming
        || Resolved.Capability.SideEffect != SideEffect::None
    {
        return Err(Fault::New(
            "Capability.Unsupported",
            "Driver does not implement this capability version or effect",
        ));
    }
    if P::Model && Resolved.Binding.Model.as_deref().is_none_or(str::is_empty) {
        return Err(Fault::New("Binding.Model", "This driver requires a model"));
    }
    let Parameters = Resolved
        .Binding
        .Parameters
        .as_object()
        .ok_or_else(|| Fault::New("Binding.Parameters", "Parameters must be an object"))?;
    Provider.Parameters(Parameters)
}
fn UnsupportedParameter(Key: &str) -> Fault {
    Fault::New("Binding.Parameters", "Unsupported capability parameter").Param("Parameter", Key)
}
fn Request<P: Provider>(
    Provider: &P,
    Resolved: &ResolvedCapability,
    Input: &Value,
) -> Result<(String, Value)> {
    Validate(Provider, Resolved)?;
    let Model = Resolved.Binding.Model.as_ref().map_or("", String::as_str);
    Provider.Request(Resolved, Model, Input)
}
fn Preflight<P: Provider>(
    Provider: &P,
    Resolved: &ResolvedCapability,
    Input: &Value,
) -> Result<String> {
    let (Endpoint, Body) = Request(Provider, Resolved, Input)?;
    Ok(ArmillaryServerPorts::StableJson::Digest(
        &json!({"Endpoint":Endpoint,"Body":Body}),
    ))
}
/// One call. The Host owns the resource permit and the whole call deadline.
async fn Invoke<P: Provider>(
    Provider: &P,
    Cancel: &tokio_util::sync::CancellationToken,
    Resolved: &ResolvedCapability,
    Input: &Value,
) -> Result<CapabilityOutput> {
    if Cancel.is_cancelled() {
        return Err(Fault::Cancelled());
    }
    let (Endpoint, Body) = Request(Provider, Resolved, Input)?;
    let mut Answers = vec![Answer(Provider, Resolved, Endpoint, Body).await?];
    while let Some((Endpoint, Body)) = Provider.Next(Resolved, Input, &Answers)? {
        if Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        Answers.push(Answer(Provider, Resolved, Endpoint, Body).await?);
    }
    let Body = match Answers.len() {
        1 => Answers.remove(0),
        _ => Value::Array(Answers),
    };
    Conclude(Provider, Resolved, Input, &Body)
}

/// One request whose answer is the whole call.
async fn Exchange<P: Provider>(
    Provider: &P,
    Resolved: &ResolvedCapability,
    Endpoint: String,
    Body: Value,
    Input: &Value,
) -> Result<CapabilityOutput> {
    let Body = Answer(Provider, Resolved, Endpoint, Body).await?;
    Conclude(Provider, Resolved, Input, &Body)
}

fn Conclude<P: Provider>(
    Provider: &P,
    Resolved: &ResolvedCapability,
    Input: &Value,
    Body: &Value,
) -> Result<CapabilityOutput> {
    let Usage = Provider.Usage(Body);
    if ArmillaryServerPorts::StableJson::ToVec(&Usage)
        .map_err(|_| InvalidOutput("Invalid usage"))?
        .len()
        > 4096
    {
        return Err(InvalidOutput("Usage exceeds its byte limit"));
    }
    let (Data, Summary) = Provider.Output(Resolved, Input, Body)?;
    Ok(CapabilityOutput {
        Data,
        Summary,
        Usage,
        Artifacts: vec![],
    })
}

/// One request and its accepted answer.
async fn Answer<P: Provider>(
    Provider: &P,
    Resolved: &ResolvedCapability,
    Endpoint: String,
    Body: Value,
) -> Result<Value> {
    let Transport = Provider.Transport();
    let Client = Transport.ClientFor(&Endpoint);
    let mut Request = if P::Reads {
        Client.get(Endpoint)
    } else {
        Client.post(Endpoint).json(&Body)
    };
    if let Some(Secret) = Transport.Secret(&Resolved.Instance).await? {
        Request = Provider.Authorize(Request, Secret);
    }
    let Response = Request.send().await.map_err(|Error| {
        crate::Transport::RequestFailure(
            Error,
            "Capability.Unavailable",
            "Capability endpoint could not be reached",
        )
    })?;
    if !Response.status().is_success() {
        return Err(crate::Transport::ResponseFailure(
            &Response,
            P::Refusals,
            "Capability.Http",
            "Capability endpoint rejected the request",
        ));
    }
    let Bytes = BoundedBody(Response, Resolved.Binding.MaxOutputBytes as usize).await?;
    let Body: Value = serde_json::from_slice(&Bytes)
        .map_err(|_| InvalidOutput("Backend returned invalid JSON"))?;
    if let Some(Model) = Body.get("model")
        && Model.as_str() != Resolved.Binding.Model.as_deref()
    {
        return Err(InvalidOutput("Backend returned a different model identity"));
    }
    Provider.Accepted(&Body)?;
    Ok(Body)
}

/// Asks the service whether it is up.
async fn Probe<P: Provider>(Provider: &P, Instance: &BackendInstance) -> Result<Value> {
    ValidateInstance(Provider, Instance)?;
    let Transport = Provider.Transport();
    let Some(Endpoint) = Provider.ProbeEndpoint(Instance) else {
        return Transport.Probe(Instance).await;
    };
    let mut Request = Transport
        .ClientFor(&Endpoint)
        .get(&Endpoint)
        .timeout(crate::Transport::ProbeLimit);
    if let Some(Secret) = Transport.Secret(Instance).await? {
        Request = Provider.Authorize(Request, Secret);
    }
    let Response = Request.send().await.map_err(|_| {
        Fault::New(
            "Capability.Unavailable",
            "Capability endpoint is unavailable",
        )
    })?;
    if !Response.status().is_success() {
        return Err(
            Fault::New("Capability.Http", "Capability endpoint rejected the probe")
                .Param("Status", Response.status().as_u16() as u64),
        );
    }
    let Bytes = BoundedBody(Response, crate::Limits::ProbeBytes).await?;
    let Body: Value =
        serde_json::from_slice(&Bytes).map_err(|_| InvalidOutput("Probe returned invalid JSON"))?;
    Provider.Accepted(&Body)?;
    let mut Observation =
        json!({"Reachable":true,"Models":[],"CapabilitiesVerified":false,"Driver":Instance.Driver});
    let Collections = Provider.Collections(&Body);
    if !Collections.is_empty() {
        Observation["Collections"] = json!(Collections);
    }
    Ok(Observation)
}

/// The query of a retrieval and how many passages it returns.
fn Retrieval<'a>(Input: &'a Value, Parameters: &Value) -> Result<(&'a str, u64)> {
    if Input.as_object().is_none_or(|Object| {
        Object
            .keys()
            .any(|Key| !["Query", "Limit"].contains(&Key.as_str()))
    }) {
        return Err(InvalidInput("Retrieval accepts a query and a limit"));
    }
    let Query = Text(&Input["Query"])?;
    let Limit = Input
        .get("Limit")
        .or_else(|| Parameters.get("Limit"))
        .map_or(Some(DefaultPassages), Value::as_u64)
        .filter(|Limit| (1..=crate::Limits::Passages).contains(Limit))
        .ok_or_else(|| InvalidInput(&format!("limit must be 1..{}", crate::Limits::Passages)))?;
    Ok((Query, Limit))
}
/// Passages a retrieval returns when neither its call nor its binding states a count.
const DefaultPassages: u64 = 5;
/// Binding parameters of every knowledge base: what it holds and how many
/// passages it returns.
fn KnowledgeParameter(Key: &str, Value: &Value) -> bool {
    match Key {
        "Description" => Value
            .as_str()
            .is_some_and(|Text| !Text.trim().is_empty() && Text.chars().count() <= 1024),
        "Limit" => Value
            .as_u64()
            .is_some_and(|Limit| (1..=crate::Limits::Passages).contains(&Limit)),
        _ => false,
    }
}
fn BoundedText(Value: &Value, Characters: usize) -> bool {
    Value
        .as_str()
        .is_some_and(|Text| !Text.is_empty() && Text.chars().count() <= Characters)
}
/// One passage of a retrieval: its text is bounded, and what its source does
/// not state is left out.
fn Passage(
    Content: &str,
    Title: Option<&str>,
    Location: Option<&str>,
    Url: Option<&str>,
    Score: Option<f64>,
) -> Option<Value> {
    let Content = Content.trim();
    if Content.is_empty() {
        return None;
    }
    let Characters = crate::Limits::PassageCharacters;
    let mut Value = json!({"Text":Content.chars().take(Characters).collect::<String>()});
    if Content.chars().nth(Characters).is_some() {
        Value["Truncated"] = json!(true);
    }
    for (Key, Text) in [("Title", Title), ("Location", Location), ("Url", Url)] {
        if let Some(Text) = Text.filter(|Text| !Text.trim().is_empty()) {
            Value[Key] = json!(Text.chars().take(1024).collect::<String>());
        }
    }
    if let Some(Score) = Score.filter(|Score| Score.is_finite()) {
        Value["Score"] = json!(Score);
    }
    Some(Value)
}

/// The single text input of an embedding request.
fn EmbeddingTexts(Input: &Value) -> Result<Vec<&str>> {
    let Texts = TextArray(&Input["Texts"])?;
    if Input.as_object().is_none_or(|Object| Object.len() != 1) {
        return Err(InvalidInput("Embedding accepts only texts"));
    }
    Ok(Texts)
}
/// Vectors in input order become the normalized embedding result.
fn EmbeddingOutput(Resolved: &ResolvedCapability, Vectors: Vec<Value>) -> Result<(Value, Value)> {
    let mut Dimensions = None;
    for Vector in &Vectors {
        let Values = Vector
            .as_array()
            .filter(|Vector| !Vector.is_empty() && Vector.len() <= 16384)
            .ok_or_else(|| InvalidOutput("Invalid vector dimensions"))?;
        if Dimensions.is_some_and(|Expected| Expected != Values.len())
            || Values.iter().any(|Value| {
                Value
                    .as_f64()
                    .is_none_or(|Component| !Component.is_finite())
            })
        {
            return Err(InvalidOutput(
                "Embedding dimensions or values are inconsistent",
            ));
        }
        Dimensions = Some(Values.len());
    }
    if Resolved.Binding.Parameters["Dimensions"]
        .as_u64()
        .is_some_and(|Count| Some(Count as usize) != Dimensions)
    {
        return Err(InvalidOutput("Backend did not honor requested dimensions"));
    }
    let Count = Vectors.len();
    Ok((
        json!({"Vectors":Vectors,"Dimensions":Dimensions}),
        json!({"Count":Count,"Dimensions":Dimensions}),
    ))
}

/// `CapabilityDriver` for one provider. The trait belongs to the core crate,
/// so every provider states its own implementation; each method is the shared
/// function applied to that provider.
macro_rules! ImplementCapabilityDriver {
    ($Provider:ty, $Service:ident, $Usage:path) => {
        #[async_trait::async_trait]
        impl ArmillaryServerPorts::CapabilityDriver for $Provider {
            fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
                ArmillaryServerPorts::CapabilityService::$Service
            }
            fn Manifest(&self) -> ArmillaryProtocol::DriverManifest {
                super::Manifest::<Self>()
            }
            fn ImplementationDigest(&self) -> String {
                super::ImplementationDigest::<Self>()
            }
            fn ValidateInstance(
                &self,
                Instance: &ArmillaryProtocol::BackendInstance,
            ) -> ArmillaryServerPorts::Result<()> {
                super::ValidateInstance(self, Instance)
            }
            async fn Probe(
                &self,
                Instance: &ArmillaryProtocol::BackendInstance,
            ) -> ArmillaryServerPorts::Result<serde_json::Value> {
                super::Probe(self, Instance).await
            }
            fn Validate(
                &self,
                Resolved: &ArmillaryProtocol::ResolvedCapability,
            ) -> ArmillaryServerPorts::Result<()> {
                super::Validate(self, Resolved)
            }
            fn Preflight(
                &self,
                Resolved: &ArmillaryProtocol::ResolvedCapability,
                Input: &serde_json::Value,
            ) -> ArmillaryServerPorts::Result<String> {
                super::Preflight(self, Resolved, Input)
            }
            fn NativeUsage(&self, Usage: &serde_json::Value) -> ArmillaryProtocol::GatewayUsage {
                $Usage(Usage)
            }
            fn SupportsService(&self) -> bool {
                true
            }
            async fn Invoke(
                &self,
                Context: &ArmillaryServerPorts::SessionContext,
                Resolved: &ArmillaryProtocol::ResolvedCapability,
                _CallId: &str,
                Input: &serde_json::Value,
            ) -> ArmillaryServerPorts::Result<ArmillaryServerPorts::CapabilityOutput> {
                super::Invoke(self, &Context.Control.Cancel, Resolved, Input).await
            }
            async fn InvokeService(
                &self,
                Cancel: &tokio_util::sync::CancellationToken,
                Resolved: &ArmillaryProtocol::ResolvedCapability,
                _WorkId: &str,
                Input: &serde_json::Value,
            ) -> ArmillaryServerPorts::Result<ArmillaryServerPorts::CapabilityOutput> {
                super::Invoke(self, Cancel, Resolved, Input).await
            }
        }
    };
}
use ImplementCapabilityDriver;
