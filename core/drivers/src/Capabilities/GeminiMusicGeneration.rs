//! Gemini music generation (Lyria) through generateContent. The audio becomes
//! a Session artifact; the text the model returns with it is kept beside it.
use super::GeminiMedia::{Bounds, CheckVersion, Keyed, Publish, Send, UsageBytes};
use super::Images::{GeminiBase, GeminiModel};
use super::*;
use ArmillaryProtocol::{
    AudioGenerationInput, GatewayUsage, LimitArtifactBytes, LimitMediaAttachmentBytes,
};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

const Capability: &str = "Audio.Generate";
/// A base64 piece at the artifact limit, with room for the response around it.
const ResponseBytes: usize = (LimitArtifactBytes as usize) / 3 * 4 + 1024 * 1024;
/// The longest piece a call may ask for, and the length assumed when it names none.
const LongestSeconds: u64 = 300;
/// Output tokens of one response: the model's declared output limit.
const OutputTokens: u64 = 65_536;
/// Input tokens of one second of reference audio, with a margin.
const ReferenceTokensPerSecond: u64 = 32;

pub struct GeminiMusic {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn Parse(Input: &Value) -> Result<AudioGenerationInput> {
    let Input: AudioGenerationInput = serde_json::from_value(Input.clone())
        .map_err(|_| InvalidInput("Invalid audio generation input"))?;
    if Input.Instrumental == Some(true) && Input.Lyrics.is_some() {
        return Err(InvalidInput("An instrumental piece has no lyrics"));
    }
    if Input
        .DurationSeconds
        .is_some_and(|Seconds| !(5..=LongestSeconds).contains(&Seconds))
    {
        return Err(InvalidInput("Duration must be 5 to 300 seconds"));
    }
    Ok(Input)
}

/// The text part of the request: the prompt with the call's settings written
/// out, since the model takes length, vocals and lyrics from the prompt.
pub fn PromptText(Input: &AudioGenerationInput) -> String {
    let mut Text = Input.Prompt.clone();
    if let Some(Seconds) = Input.DurationSeconds {
        Text.push_str(&format!("\nDuration: about {Seconds} seconds."));
    }
    if Input.Instrumental == Some(true) {
        Text.push_str("\nInstrumental only, without vocals.");
    }
    if let Some(Lyrics) = &Input.Lyrics {
        Text.push_str(&format!("\nLyrics:\n{Lyrics}"));
    }
    Text
}

/// The audio and text of a response, or the refusal it states.
pub fn Piece(Response: &Value) -> Result<(Vec<u8>, String)> {
    if let Some(Reason) = Response["promptFeedback"]["blockReason"].as_str() {
        return Err(Refused(Reason));
    }
    let Candidate = &Response["candidates"][0];
    let Parts = Candidate["content"]["parts"].as_array();
    let Audio = Parts.and_then(|Parts| {
        Parts
            .iter()
            .find(|Part| Part["thought"] != true && Part["inlineData"]["data"].is_string())
    });
    let Some(Audio) = Audio else {
        return Err(Refused(crate::TextOr(
            &Candidate["finishReason"],
            "NO_AUDIO",
        )));
    };
    let Bytes = Audio["inlineData"]["data"]
        .as_str()
        .and_then(|Data| STANDARD.decode(Data).ok())
        .ok_or_else(|| InvalidOutput("Provider returned undecodable audio"))?;
    let Text = Parts
        .into_iter()
        .flatten()
        .filter(|Part| Part["thought"] != true)
        .filter_map(|Part| Part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    Ok((Bytes, Text.trim().chars().take(16384).collect()))
}

fn Refused(Reason: &str) -> Fault {
    Fault::New(
        "Audio.Refused",
        "The provider refused to generate the audio",
    )
    .Param("Reason", Reason.to_owned())
}

/// What the audio is: an MP3 or a PCM WAV.
pub fn Inspect(Bytes: &[u8]) -> Result<crate::Media::Media> {
    if Bytes.starts_with(b"RIFF") {
        return crate::Media::Inspect(Bytes)
            .map_err(|_| InvalidOutput("Provider returned an invalid WAV"));
    }
    crate::Media::InspectMpeg(Bytes)
}

impl GeminiMusic {
    pub const Id: &'static str = "Gemini-Music";

    async fn Generate(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &AudioGenerationInput,
    ) -> Result<CapabilityOutput> {
        let Model = GeminiModel(Binding.Binding.Model.as_deref().expect("validated model"))?;
        let mut Parts = vec![json!({"text":PromptText(Input)})];
        if let Some(Id) = &Input.ReferenceArtifactId {
            let (Source, Bytes) = self
                .Artifacts
                .Read(&Context.SessionId, Id, LimitMediaAttachmentBytes as usize)
                .await?;
            crate::Media::Require(&Source, &["audio/wav"])?;
            Parts
                .push(json!({"inlineData":{"mimeType":"audio/wav","data":STANDARD.encode(Bytes)}}));
        }
        let Url = format!(
            "{}/models/{Model}:generateContent",
            GeminiBase(&Binding.Instance.Endpoint)
        );
        let Secret = self.Transport.Secret(&Binding.Instance).await?;
        let Request = Keyed(
            self.Transport
                .ClientFor(&Url)
                .post(&Url)
                .json(&json!({"contents":[{"role":"user","parts":Parts}]})),
            &Secret,
        )?;
        let Limit = ResponseBytes.min(Binding.Binding.MaxOutputBytes as usize);
        let Response = Send("music", Request, Some(Context), Limit).await?;
        let (Audio, Text) = Piece(&Response)?;
        if Audio.len() > LimitArtifactBytes as usize {
            return Err(InvalidOutput("Generated audio exceeds the artifact limit"));
        }
        let Media = Inspect(&Audio)?;
        let Milliseconds = Media.Properties["DurationMs"]
            .as_u64()
            .ok_or_else(|| InvalidOutput("Missing audio duration"))?;
        let Seconds = Milliseconds as f64 / 1000.0;
        let Usage = json!({
            "usageMetadata":Response["usageMetadata"],
            "AudioSeconds":Milliseconds.div_ceil(1000)
        });
        UsageBytes(&Usage)?;
        let (SampleRate, Channels) = (
            Media.Properties["SampleRate"].clone(),
            Media.Properties["Channels"].clone(),
        );
        let Artifact = Publish(
            self.Artifacts.as_ref(),
            Self::Id,
            Context,
            Binding,
            CallId,
            &Audio,
            Media,
        )
        .await?;
        let mut Data = json!({
            "AudioArtifactId":Artifact.Id,"DurationSeconds":Seconds,
            "SampleRate":SampleRate,"Channels":Channels
        });
        if !Text.is_empty() {
            Data["Text"] = json!(Text);
        }
        Ok(CapabilityOutput {
            Summary: json!({"DurationSeconds":Seconds}),
            Data,
            Usage,
            Artifacts: vec![Artifact],
        })
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for GeminiMusic {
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
            Family: Some("Gemini".into()),
            Capabilities: vec![Capability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: false,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:music", Self::Id).as_bytes())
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
        CheckVersion(Resolved, Capability, "1.0.0")?;
        if Resolved
            .Binding
            .Parameters
            .as_object()
            .is_none_or(|Parameters| !Parameters.is_empty())
        {
            return Err(Fault::New(
                "Binding.Parameters",
                "Audio generation takes no binding parameters",
            ));
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Parse(Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input
        })))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Input = Parse(Input)?;
        let Some(Id) = &Input.ReferenceArtifactId else {
            return Ok(());
        };
        let Context = Context.ok_or_else(|| InvalidInput("Reference audio needs a Session"))?;
        let Source = self.Artifacts.Describe(&Context.SessionId, Id).await?;
        crate::Media::Require(&Source, &["audio/wav"])
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::GeneratedAudio(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self.CostBound(Resolved, Input)?.expect("music bound");
        Ok(Bounds(Bound.InputTokens, Bound.OutputTokens))
    }
    fn CostBound(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<Option<CostBound>> {
        let Input = Parse(Input)?;
        let Text = PromptText(&Input).len() as u64 + 64;
        // The reference is at most five minutes; the attachment limit bounds it as well.
        let Reference = if Input.ReferenceArtifactId.is_some() {
            LongestSeconds * ReferenceTokensPerSecond
        } else {
            0
        };
        // The model may exceed the length the prompt names, up to its longest piece.
        Ok(Some(CostBound {
            InputTokens: Text + Reference,
            OutputTokens,
            Requests: BTreeMap::from([
                ("Request".into(), 1),
                ("AudioSeconds".into(), LongestSeconds),
            ]),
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
        let Input = Parse(Input)?;
        self.Generate(Context, Resolved, CallId, &Input).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn SettingsAreWrittenIntoThePrompt() {
        let Input = Parse(&json!({"Prompt":"Calm piano","Instrumental":true,"DurationSeconds":30}))
            .expect("input");
        assert_eq!(
            PromptText(&Input),
            "Calm piano\nDuration: about 30 seconds.\nInstrumental only, without vocals."
        );
        let Input = Parse(&json!({"Prompt":"Folk","Lyrics":"Stars"})).expect("input");
        assert_eq!(PromptText(&Input), "Folk\nLyrics:\nStars");
        assert!(Parse(&json!({"Prompt":"x","Instrumental":true,"Lyrics":"y"})).is_err());
        assert!(Parse(&json!({"Prompt":"x","DurationSeconds":400})).is_err());
    }

    #[test]
    fn ResponsesYieldTheAudioAndItsTextOrTheirRefusal() {
        let Audio = STANDARD.encode([0xFF, 0xFB]);
        let Response = json!({"candidates":[{"content":{"parts":[
            {"text":"<instrumental>"},{"inlineData":{"mimeType":"audio/mpeg","data":Audio}}
        ]},"finishReason":"STOP"}]});
        let (Bytes, Text) = Piece(&Response).expect("piece");
        assert_eq!(Bytes, vec![0xFF, 0xFB]);
        assert_eq!(Text, "<instrumental>");
        let Blocked = json!({"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"}});
        assert_eq!(Piece(&Blocked).expect_err("blocked").Code, "Audio.Refused");
        let Silent =
            json!({"candidates":[{"content":{"parts":[{"text":"no"}]},"finishReason":"SAFETY"}]});
        assert_eq!(
            Piece(&Silent).expect_err("silent").Params["Reason"],
            "SAFETY"
        );
    }

    #[test]
    fn UsageCountsTheRequestAndStartedSeconds() {
        let Usage = crate::Usage::GeneratedAudio(&json!({
            "usageMetadata":{"promptTokenCount":24,"candidatesTokenCount":312},
            "AudioSeconds":31
        }));
        let Find = |Metric: &str| {
            Usage
                .Quantities
                .iter()
                .find(|Quantity| Quantity.Metric == Metric)
                .and_then(|Quantity| Quantity.Quantity.clone())
        };
        assert_eq!(Find("Request").as_deref(), Some("1"));
        assert_eq!(Find("AudioSeconds").as_deref(), Some("31"));
        assert_eq!(Find("Input").as_deref(), Some("24"));
    }
}
