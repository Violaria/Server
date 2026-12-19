//! Native synthesis and voice-conversion protocols. Binary results become Session artifacts.
use super::MediaChat::ArtifactId;
use super::*;
use ArmillaryProtocol::LimitMediaAttachmentBytes;
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use reqwest::{
    RequestBuilder,
    multipart::{Form, Part},
};
use std::time::Duration;

const Wave: &[&str] = &["audio/wav"];

pub struct GptSoVits {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

pub struct RvcVoice {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn InvalidParameters() -> Fault {
    Fault::New("Binding.Parameters", "Invalid speech parameters")
}

fn Language(Value: &Value) -> Result<&str> {
    Value
        .as_str()
        .filter(|Value| matches!(*Value, "zh" | "en" | "ja" | "ko" | "auto"))
        .ok_or_else(|| InvalidInput("Choose a supported speech language"))
}

fn SynthesisText(Input: &Value) -> Result<&str> {
    Input["Text"]
        .as_str()
        .filter(|Text| !Text.trim().is_empty() && Text.chars().count() <= 4096)
        .ok_or_else(|| InvalidInput("Synthesis requires nonempty text of at most 4096 characters"))
}

fn Endpoint(Instance: &BackendInstance, Path: &str) -> String {
    format!("{}/{}", Instance.Endpoint.trim_end_matches('/'), Path)
}

#[async_trait::async_trait]
trait SpeechProvider: Send + Sync {
    const Id: &'static str;
    const Capability: &'static str;
    /// The path a probe reads: one the provider answers with success when it serves requests.
    const Health: &'static str;
    fn Transport(&self) -> &HttpTransport;
    fn Artifacts(&self) -> &dyn SessionMediaPort;
    fn Parameters(&self, Config: &Value) -> Result<()>;
    fn CheckInput(&self, Input: &Value) -> Result<()>;
    async fn ValidateSource(&self, Context: &SessionContext, Input: &Value) -> Result<()>;
    async fn Request(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        Input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)>;
}

#[async_trait::async_trait]
impl SpeechProvider for GptSoVits {
    const Id: &'static str = "GPT-SoVITS";
    const Capability: &'static str = "Audio.Synthesize";
    // The GPT-SoVITS API has no health route; its OpenAPI document is served once the API is up.
    const Health: &'static str = "openapi.json";
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Artifacts(&self) -> &dyn SessionMediaPort {
        self.Artifacts.as_ref()
    }
    fn Parameters(&self, Config: &Value) -> Result<()> {
        let Reference = Config["ReferenceAudio"]
            .as_str()
            .ok_or_else(InvalidParameters)?;
        let Transcript = Config["ReferenceText"]
            .as_str()
            .ok_or_else(InvalidParameters)?;
        if Reference.is_empty() || Reference.len() > 4096 || Transcript.chars().count() > 4096 {
            return Err(InvalidParameters());
        }
        Language(&Config["ReferenceLanguage"])?;
        Ok(())
    }
    fn CheckInput(&self, Input: &Value) -> Result<()> {
        SynthesisText(Input)?;
        Language(&Input["Language"])?;
        Ok(())
    }
    async fn ValidateSource(&self, _Context: &SessionContext, _Input: &Value) -> Result<()> {
        Ok(())
    }
    async fn Request(
        &self,
        _Context: &SessionContext,
        Binding: &ResolvedCapability,
        Input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)> {
        let Params = &Binding.Binding.Parameters;
        let Url = Endpoint(&Binding.Instance, "tts");
        Ok((
            self.Transport.ClientFor(&Url).post(Url).json(&json!({
                "text":SynthesisText(Input)?,"text_lang":Language(&Input["Language"])?,
                "ref_audio_path":Params["ReferenceAudio"],"prompt_text":Params["ReferenceText"],
                "prompt_lang":Params["ReferenceLanguage"],"media_type":"wav","streaming_mode":false
            })),
            None,
        ))
    }
}

#[async_trait::async_trait]
impl SpeechProvider for RvcVoice {
    const Id: &'static str = "RVC";
    const Capability: &'static str = "Audio.ConvertVoice";
    const Health: &'static str = "health";
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Artifacts(&self) -> &dyn SessionMediaPort {
        self.Artifacts.as_ref()
    }
    fn Parameters(&self, Config: &Value) -> Result<()> {
        let Voice = Config["Voice"].as_str().ok_or_else(InvalidParameters)?;
        if Voice.contains(['/', '\\'])
            || !Voice.ends_with(".pth")
            || !Config["Pitch"]
                .as_i64()
                .is_some_and(|Pitch| (-24..=24).contains(&Pitch))
        {
            return Err(InvalidParameters());
        }
        Ok(())
    }
    fn CheckInput(&self, Input: &Value) -> Result<()> {
        ArtifactId(Input).map(|_| ())
    }
    async fn ValidateSource(&self, Context: &SessionContext, Input: &Value) -> Result<()> {
        let Artifact = self
            .Artifacts
            .Describe(&Context.SessionId, ArtifactId(Input)?)
            .await?;
        crate::Media::Require(&Artifact, Wave)
    }
    async fn Request(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        Input: &Value,
    ) -> Result<(RequestBuilder, Option<Value>)> {
        let (Source, Bytes) = self
            .Artifacts
            .Read(
                &Context.SessionId,
                ArtifactId(Input)?,
                LimitMediaAttachmentBytes as usize,
            )
            .await?;
        crate::Media::Require(&Source, Wave)?;
        let Part = Part::bytes(Bytes)
            .file_name("source.wav")
            .mime_str("audio/wav")
            .map_err(|_| InvalidInput("Could not prepare WAV upload"))?;
        let Params = &Binding.Binding.Parameters;
        let Form = Form::new()
            .part("file", Part)
            .text(
                "voice",
                Params["Voice"]
                    .as_str()
                    .ok_or_else(InvalidParameters)?
                    .to_owned(),
            )
            .text("pitch", Params["Pitch"].to_string());
        let Url = Endpoint(&Binding.Instance, "v1/convert");
        Ok((
            self.Transport.ClientFor(&Url).post(Url).multipart(Form),
            Some(json!({"ArtifactId":Source.Id,"Sha256":Source.Sha256})),
        ))
    }
}

async fn Response<P: SpeechProvider>(
    Provider: &P,
    Context: &SessionContext,
    Binding: &ResolvedCapability,
    CallId: &str,
    Input: &Value,
) -> Result<CapabilityOutput> {
    let (mut Request, Source) = Provider.Request(Context, Binding, Input).await?;
    if let Some(Secret) = Provider.Transport().Secret(&Binding.Instance).await? {
        Request = Request.bearer_auth(Secret);
    }
    if Context.Control.Cancel.is_cancelled() {
        return Err(Fault::Cancelled());
    }
    let Response = Request.send().await.map_err(|Error| {
        crate::Transport::RequestFailure(
            Error,
            "Capability.Unavailable",
            "Speech provider is unavailable",
        )
    })?;
    if !Response.status().is_success() {
        return Err(crate::Transport::ResponseFailure(
            &Response,
            &[],
            "Capability.Http",
            "Speech provider rejected the request",
        ));
    }
    let Bound = Binding
        .Binding
        .MaxOutputBytes
        .min(LimitMediaAttachmentBytes) as usize;
    let Bytes = BoundedBody(Response, Bound).await?;
    let Media = crate::Media::Inspect(&Bytes)?;
    if Media.ContentType != "audio/wav" {
        return Err(InvalidOutput("Speech provider did not return WAV audio"));
    }
    let Reference = Provider
        .Artifacts()
        .PublishMedia(
            &Context.SessionId,
            &Bytes,
            Media.ContentType,
            json!({"Kind":"MediaResult","Provider":P::Id,"RunId":Context.RunId,"CallId":CallId,
               "Binding":Binding.Binding.Id,"Revision":Binding.Binding.Revision,
               "Source":Source,"Format":Media.Properties}),
        )
        .await?;
    let mut Data = json!({"AudioArtifactId":Reference.Id});
    if let Some(Source) = Source {
        Data["Source"] = Source;
    }
    Ok(CapabilityOutput {
        Summary: Data.clone(),
        Data,
        Usage: json!({"AudioSeconds":super::Transcribe::WaveSeconds(&Bytes)}),
        Artifacts: vec![Reference],
    })
}

macro_rules! SpeechDriver {
    ($Name:ty) => {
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
                    Family: Some(if Self::Id == "RVC" { "Voice" } else { "Speech" }.into()),
                    Capabilities: vec![Self::Capability.into()], ModelRecipes: None,
                    InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
                    ModelParametersSchema: None, RemoteCancellation: false,
                }
            }
            fn ImplementationDigest(&self) -> String { Digest(Self::Id.as_bytes()) }
            fn NativeUsage(&self, Usage: &Value) -> ArmillaryProtocol::GatewayUsage {
                crate::Usage::SpokenAudio(Usage)
            }
            fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
                if Instance.Driver != Self::Id {
                    return Err(Fault::New("Driver.Missing", "Instance selects a different speech driver"));
                }
                self.Transport.ValidateInstance(Instance, &[])
            }
            async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
                self.ValidateInstance(Instance)?;
                let Url = Endpoint(Instance, Self::Health);
                let mut Request = self.Transport.ClientFor(&Url).get(Url).timeout(Duration::from_secs(8));
                if let Some(Secret) = self.Transport.Secret(Instance).await? {
                    Request = Request.bearer_auth(Secret);
                }
                let Response = Request.send().await.map_err(|_| Fault::New("Capability.Unavailable", "Speech provider is unavailable"))?;
                if !Response.status().is_success() {
                    return Err(Fault::New("Capability.Http", "Speech provider is unhealthy"));
                }
                Ok(json!({"Ready":true}))
            }
            fn Validate(&self, Binding: &ResolvedCapability) -> Result<()> {
                self.ValidateInstance(&Binding.Instance)?;
                let Definition = &Binding.Capability;
                // Revision 2 of synthesis keeps the reference fields as optional parameters.
                let Version = Definition.Version == "1.0.0"
                    || (Self::Capability == "Audio.Synthesize" && Definition.Version == "2.0.0");
                if Definition.Id != Self::Capability || !Version
                    || Definition.Streaming || Definition.SideEffect != SideEffect::None
                {
                    return Err(Fault::New("Capability.Unsupported", "Unsupported speech capability"));
                }
                self.Parameters(&Binding.Binding.Parameters)
            }
            fn Preflight(&self, Binding: &ResolvedCapability, Input: &Value) -> Result<String> {
                self.Validate(Binding)?;
                self.CheckInput(Input)?;
                Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
                    "Profile":Self::Id,"Endpoint":Binding.Instance.Endpoint,
                    "Input":Input,"Parameters":Binding.Binding.Parameters
                })))
            }
            async fn ValidateSessionInput(&self, Context: Option<&SessionContext>, Input: &Value) -> Result<()> {
                let Context = Context.ok_or_else(|| InvalidInput("Speech needs an owning Session"))?;
                self.ValidateSource(Context, Input).await
            }
            async fn Invoke(&self, Context: &SessionContext, Binding: &ResolvedCapability, CallId: &str, Input: &Value)
                -> Result<CapabilityOutput> {
                Response(self, Context, Binding, CallId, Input).await
            }
        }
    };
}

SpeechDriver!(GptSoVits);
SpeechDriver!(RvcVoice);
