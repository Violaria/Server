//! MiniMax-H3 video on a local ComfyUI. The driver builds the H3 graph, uploads the frames,
//! submits the graph under the call's own identity, follows the Job and keeps the saved MP4.
use super::GeminiMedia::{CheckImages, CheckVersion, CheckVideoParameters, ImageTypes, Publish};
use super::*;
use crate::ComfyUi::ComfyUi;
use ArmillaryProtocol::{ArtifactRef, LimitArtifactBytes, LimitMediaAttachmentBytes};
use ArmillaryServerPorts::{
    Gateway::Ledger::{CostBound, QuotaBound},
    SessionContext, SessionMediaPort,
};
use std::time::Duration;

const VideoCapability: &str = "Video.Generate";
const Poll: Duration = Duration::from_secs(2);
const Transfer: Duration = Duration::from_secs(120);
const Fps: u64 = 24;
/// The shortest length H3 was trained on: 124 frames, about 5 seconds.
const MinFrames: u64 = 124;
const OutputNode: &str = "15";
const Subfolder: &str = "armillary";

pub struct ComfyUiVideo {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

/// The weight files a model name selects, and the steps its accelerating LoRA needs.
pub struct Weights {
    pub Unet: &'static str,
    pub Clip: &'static str,
    pub VideoVae: &'static str,
    pub AudioVae: &'static str,
    pub Lora: Option<&'static str>,
    pub Steps: u64,
}

pub fn Weights(Model: &str) -> Result<Weights> {
    match Model {
        // FP8 diffusion model, NVFP4 text encoder and the 8-step LoRA: they run beside vLLM.
        "MiniMax-H3" => Ok(Weights {
            Unet: "minimax_h3_fl2va_pruned_fp8_scaled.safetensors",
            Clip: "qwen3vl_32b_minimax_h3_nvfp4_awq.safetensors",
            VideoVae: "minimax_h3_video_vae_fp16.safetensors",
            AudioVae: "minimax_h3_audio_vae_fp32.safetensors",
            Lora: Some("minimax_h3_fl2v_turbo_8step_v1.0_comfyui_bf16.safetensors"),
            Steps: 8,
        }),
        _ => Err(Fault::New(
            "Binding.Model",
            "ComfyUI video generation supports the model MiniMax-H3",
        )),
    }
}

/// Frames for a duration at 24 fps, on the model's 17k+5 grid and at least 124.
pub fn Frames(Seconds: u64) -> u64 {
    let Frames = (Seconds * Fps).max(MinFrames);
    Frames + (22 - Frames % 17) % 17
}

/// Width and height: about one megapixel at 720p, a quarter of it at 360p.
pub fn Size(Resolution: &str, Ratio: &str) -> Result<(u64, u64)> {
    let (Long, Short) = match Resolution {
        "720p" => (1344, 768),
        "360p" => (672, 384),
        _ => {
            return Err(
                InvalidInput("MiniMax-H3 renders 360p or 720p").Param("Field", "Resolution")
            );
        }
    };
    Ok(if Ratio == "9:16" {
        (Short, Long)
    } else {
        (Long, Short)
    })
}

/// The prompt in H3's format. A prompt already written in it is kept as given.
pub fn Prompt(Text: &str, Frames: usize, Seconds: f64) -> String {
    if Text.contains("integrated_multimodal_description:") {
        return Text.to_owned();
    }
    let mut Alignment = String::new();
    if Frames >= 1 {
        Alignment.push_str(
            "For the target video, at 0.00 seconds into the target video, <Picture 1> (from [Shot 1]) is fully referenced.",
        );
    }
    if Frames == 2 {
        Alignment.push_str(&format!(
            " At {Seconds:.2} seconds into the target video, <Picture 2> (from [Shot 1]) is fully referenced."
        ));
    }
    if !Alignment.is_empty() {
        Alignment.push_str("\n\n");
    }
    format!(
        "{Alignment}integrated_multimodal_description: [Shot 1] {Text}\n\noverall_soundscape: Natural ambient sound that matches the scene.\n\nnon_diegetic_music: N/A"
    )
}

/// The H3 graph in ComfyUI's API form, saving to `armillary/<id>`.
pub fn Graph(
    Weights: &Weights,
    Prompt: &str,
    (Width, Height): (u64, u64),
    Length: u64,
    Images: &[String],
    Seed: u64,
    Id: &str,
) -> Value {
    let mut Graph = json!({
        "1": {"class_type":"UNETLoader","inputs":{"unet_name":Weights.Unet,"weight_dtype":"default"}},
        "2": {"class_type":"CLIPLoader","inputs":{"clip_name":Weights.Clip,"type":"minimax","device":"default"}},
        "3": {"class_type":"VAELoader","inputs":{"vae_name":Weights.VideoVae}},
        "4": {"class_type":"VAELoader","inputs":{"vae_name":Weights.AudioVae}},
        "6": {"class_type":"MiniMaxH3ImageToVideo","inputs":{"clip":["2",0],"vae":["3",0],"prompt":Prompt,
            "width":Width,"height":Height,"length":Length}},
        "7": {"class_type":"RandomNoise","inputs":{"noise_seed":Seed}},
        "8": {"class_type":"KSamplerSelect","inputs":{"sampler_name":"res_multistep"}},
        "12": {"class_type":"VAEDecode","inputs":{"samples":["11",0],"vae":["3",0]}},
        "13": {"class_type":"VAEDecodeAudio","inputs":{"samples":["11",0],"vae":["4",0]}},
        "14": {"class_type":"CreateVideo","inputs":{"images":["12",0],"audio":["13",0],"fps":Fps}},
        "15": {"class_type":"SaveVideo","inputs":{"video":["14",0],"filename_prefix":format!("{Subfolder}/{Id}"),
            "format":"auto","codec":"auto"}}
    });
    let Model = match Weights.Lora {
        Some(Lora) => {
            Graph["16"] = json!({"class_type":"LoraLoaderModelOnly",
                "inputs":{"model":["1",0],"lora_name":Lora,"strength_model":1.0}});
            json!(["16", 0])
        }
        None => json!(["1", 0]),
    };
    Graph["9"] = json!({"class_type":"BasicScheduler",
        "inputs":{"model":Model,"scheduler":"simple","steps":Weights.Steps,"denoise":1.0}});
    Graph["10"] =
        json!({"class_type":"BasicGuider","inputs":{"model":Model,"conditioning":["6",0]}});
    Graph["11"] = json!({"class_type":"SamplerCustomAdvanced","inputs":{"noise":["7",0],"guider":["10",0],
        "sampler":["8",0],"sigmas":["9",0],"latent_image":["6",1]}});
    for (Index, Image) in Images.iter().enumerate().take(2) {
        let (Node, Input) = [("5", "first_frame"), ("17", "last_frame")][Index];
        Graph[Node] = json!({"class_type":"LoadImage","inputs":{"image":Image}});
        Graph["6"]["inputs"][Input] = json!([Node, 0]);
    }
    Graph
}

fn Unavailable(Message: &str) -> Fault {
    Fault::New("Render.Unavailable", Message)
}

impl ComfyUiVideo {
    pub const Id: &'static str = "ComfyUI-Video";

    fn Url(Instance: &BackendInstance, Path: &str) -> String {
        format!("{}/{Path}", Instance.Endpoint.trim_end_matches('/'))
    }

    async fn Authorized(
        &self,
        Instance: &BackendInstance,
        Request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        Ok(match self.Transport.Secret(Instance).await? {
            Some(Secret) => Request.bearer_auth(Secret),
            None => Request,
        })
    }

    /// Puts a frame into ComfyUI's input folder; the name `LoadImage` reads it under.
    async fn Upload(
        &self,
        Instance: &BackendInstance,
        Name: String,
        Reference: &ArtifactRef,
        Bytes: Vec<u8>,
    ) -> Result<String> {
        let Url = Self::Url(Instance, "upload/image");
        let Part = reqwest::multipart::Part::bytes(Bytes)
            .file_name(Name)
            .mime_str(&Reference.MediaType)
            .map_err(|_| InvalidInput("Frame has an invalid media type"))?;
        let Form = reqwest::multipart::Form::new()
            .part("image", Part)
            .text("subfolder", Subfolder)
            .text("type", "input")
            .text("overwrite", "true");
        let Request = self
            .Transport
            .ClientFor(&Url)
            .post(&Url)
            .timeout(Transfer)
            .multipart(Form);
        let Response = self
            .Authorized(Instance, Request)
            .await?
            .send()
            .await
            .map_err(|_| Unavailable("ComfyUI did not accept the frame"))?;
        if !Response.status().is_success() {
            return Err(Unavailable("ComfyUI did not accept the frame"));
        }
        let Body: Value = serde_json::from_slice(&BoundedBody(Response, 64 * 1024).await?)
            .map_err(|_| InvalidOutput("ComfyUI returned an invalid upload receipt"))?;
        let Stored = Body["name"]
            .as_str()
            .filter(|Name| !Name.is_empty() && !Name.contains(['/', '\\']))
            .ok_or_else(|| InvalidOutput("ComfyUI returned an invalid upload receipt"))?;
        Ok(format!("{Subfolder}/{Stored}"))
    }

    /// The saved MP4 of a finished Job, which must carry the Job's own prefix.
    async fn Download(
        &self,
        Instance: &BackendInstance,
        Id: &str,
        Status: &Value,
    ) -> Result<Vec<u8>> {
        let Item = Status["outputs"][OutputNode]["images"]
            .as_array()
            .and_then(|Items| Items.first())
            .ok_or_else(|| InvalidOutput("ComfyUI saved no video"))?;
        let Filename = Item["filename"]
            .as_str()
            .filter(|Name| {
                !Name.contains(['/', '\\'])
                    && Name.starts_with(&format!("{Id}_"))
                    && Name.ends_with(".mp4")
            })
            .ok_or_else(|| InvalidOutput("ComfyUI output does not belong to this video"))?;
        if Item["subfolder"] != Subfolder || Item["type"] != "output" {
            return Err(InvalidOutput(
                "ComfyUI output does not belong to this video",
            ));
        }
        let Url = Self::Url(Instance, "view");
        let Request = self
            .Transport
            .ClientFor(&Url)
            .get(&Url)
            .timeout(Transfer)
            .query(&[
                ("filename", Filename),
                ("subfolder", Subfolder),
                ("type", "output"),
            ]);
        let Response = self
            .Authorized(Instance, Request)
            .await?
            .send()
            .await
            .map_err(|_| Unavailable("ComfyUI video could not be retrieved"))?;
        if !Response.status().is_success() {
            return Err(Unavailable("ComfyUI video could not be retrieved"));
        }
        BoundedBody(Response, LimitArtifactBytes as usize).await
    }

    async fn Generate(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Request = Request(&Binding.Binding.Parameters, Input)?;
        let Weights = Weights(Binding.Binding.Model.as_deref().expect("validated model"))?;
        let Id = uuid::Uuid::new_v4().to_string();
        let Length = Frames(Request.Seconds);
        let Seconds = Length as f64 / Fps as f64;
        let Instance = &Binding.Instance;
        let mut Images = Vec::with_capacity(Request.Images.len());
        for (Index, Artifact) in Request.Images.iter().enumerate() {
            let (Reference, Bytes) = self
                .Artifacts
                .Read(
                    &Context.SessionId,
                    Artifact,
                    LimitMediaAttachmentBytes as usize,
                )
                .await?;
            crate::Media::Require(&Reference, ImageTypes)?;
            let Extension = if Reference.MediaType == "image/png" {
                "png"
            } else {
                "jpg"
            };
            Images.push(
                self.Upload(
                    Instance,
                    format!("{Id}_{Index}.{Extension}"),
                    &Reference,
                    Bytes,
                )
                .await?,
            );
        }
        let Seed = u64::from_str_radix(&Id.replace('-', "")[..12], 16).unwrap_or(1);
        let Graph = Graph(
            &Weights,
            &Prompt(Request.Prompt, Images.len(), Seconds),
            Request.Size,
            Length,
            &Images,
            Seed,
            &Id,
        );
        let Comfy = ComfyUi(self.Transport.clone());
        Comfy
            .Submit(
                Binding,
                &Id,
                &json!({"prompt":Graph,"prompt_id":Id,"client_id":Id}),
            )
            .await?;
        let Status = loop {
            tokio::select! {
                () = Context.Control.Cancel.cancelled() => {
                    let _ = Comfy.Cancel(Binding, &Id).await;
                    return Err(Fault::Cancelled());
                }
                () = tokio::time::sleep(Poll) => {}
            }
            let Status = match Comfy.Status(Binding, &Id).await {
                Ok(Status) => Status,
                Err(Error)
                    if matches!(Error.Code.as_str(), "Render.Unavailable" | "Render.Unknown") =>
                {
                    continue;
                }
                Err(Error) => return Err(Error),
            };
            match Status["status"].as_str() {
                Some("completed") => break Status,
                Some("pending" | "in_progress") => {}
                Some("cancelled") => return Err(Fault::Cancelled()),
                Some("failed") => {
                    let Detail =
                        crate::OptionalText(&Status["execution_error"]["exception_message"])
                            .chars()
                            .take(300)
                            .collect::<String>();
                    return Err(
                        Fault::New("Render.Failed", "ComfyUI could not render the video")
                            .Param("Detail", Detail),
                    );
                }
                _ => {
                    return Err(Fault::New(
                        "Render.Protocol",
                        "ComfyUI returned an unknown Job status",
                    ));
                }
            }
        };
        let Bytes = self.Download(Instance, &Id, &Status).await?;
        let Media = crate::Media::InspectVideo(&Bytes)?;
        let Duration = Media.Properties["DurationMs"]
            .as_u64()
            .map_or(Seconds, |Ms| Ms as f64 / 1000.0);
        let Artifact = Publish(
            self.Artifacts.as_ref(),
            Self::Id,
            Context,
            Binding,
            CallId,
            &Bytes,
            Media,
        )
        .await?;
        Ok(CapabilityOutput {
            Summary: json!({"DurationSeconds":Duration}),
            Data: json!({"VideoArtifactId":Artifact.Id,"DurationSeconds":Duration}),
            Usage: json!({"Frames":Length,"Fps":Fps}),
            Artifacts: vec![Artifact],
        })
    }
}

/// One local video request: the shared video input, narrowed to what H3 takes.
pub struct Request<'a> {
    pub Prompt: &'a str,
    pub Seconds: u64,
    pub Size: (u64, u64),
    pub Images: Vec<&'a str>,
}

pub fn Request<'a>(Parameters: &'a Value, Input: &'a Value) -> Result<Request<'a>> {
    let Video = super::ParseVideo(Parameters, Input)?;
    if !Input["References"].is_null() {
        return Err(InvalidInput(
            "MiniMax-H3 takes a first frame and a last frame, not references",
        ));
    }
    Ok(Request {
        Prompt: Video.Prompt,
        Seconds: Video.Seconds,
        Size: Size(Video.Resolution, Video.Ratio)?,
        Images: Video.Images,
    })
}

#[async_trait::async_trait]
impl CapabilityDriver for ComfyUiVideo {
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
            Family: Some("ComfyUI".into()),
            Capabilities: vec![VideoCapability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: false,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:video", Self::Id).as_bytes())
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
        CheckVersion(Resolved, VideoCapability, "1.0.0")?;
        Weights(Resolved.Binding.Model.as_ref().map_or("", String::as_str))?;
        CheckVideoParameters(&Resolved.Binding.Parameters)
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Request(&Resolved.Binding.Parameters, Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":Self::Id,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input,"Parameters":Resolved.Binding.Parameters
        })))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Video = super::ParseVideo(&Value::Null, Input)?;
        CheckImages(self.Artifacts.as_ref(), Context, &Video.Images).await
    }
    fn NativeUsage(&self, Raw: &Value) -> ArmillaryProtocol::GatewayUsage {
        crate::Usage::LocalVideo(Raw)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Video = Request(&Resolved.Binding.Parameters, Input)?;
        Ok(vec![QuotaBound {
            Metric: "VideoSeconds".into(),
            Unit: "Second".into(),
            Currency: None,
            Quantity: Frames(Video.Seconds).div_ceil(Fps).to_string(),
        }])
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Video = Request(&Resolved.Binding.Parameters, Input)?;
        Ok(Some(CostBound {
            Quantities: std::collections::BTreeMap::from([(
                ("VideoSeconds".into(), "Second".into()),
                Frames(Video.Seconds).div_ceil(Fps),
            )]),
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
        self.Generate(Context, Resolved, CallId, Input).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn FramesSnapToTheGrid() {
        assert_eq!(Frames(3), 124);
        assert_eq!(Frames(5), 124);
        assert_eq!(Frames(10), 243);
        assert_eq!(Frames(15), 362);
    }

    #[test]
    fn GraphWiresFramesAndLora() {
        let Weights = Weights("MiniMax-H3").unwrap();
        let Graph = Graph(
            &Weights,
            "p",
            (1344, 768),
            124,
            &["armillary/a.png".into()],
            7,
            "id",
        );
        assert_eq!(Graph["6"]["inputs"]["first_frame"], json!(["5", 0]));
        assert!(Graph["6"]["inputs"]["last_frame"].is_null());
        assert_eq!(Graph["9"]["inputs"]["model"], json!(["16", 0]));
        assert_eq!(Graph["15"]["inputs"]["filename_prefix"], "armillary/id");
    }

    #[test]
    fn PromptTakesTheModelFormat() {
        let Text = Prompt("A cat blinks.", 1, 5.0);
        assert!(Text.starts_with("For the target video, at 0.00 seconds"));
        assert!(Text.contains("integrated_multimodal_description: [Shot 1] A cat blinks."));
        assert_eq!(
            Prompt("integrated_multimodal_description: x", 0, 5.0),
            "integrated_multimodal_description: x"
        );
    }
}
