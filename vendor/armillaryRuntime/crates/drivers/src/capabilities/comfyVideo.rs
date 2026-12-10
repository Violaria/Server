//! MiniMax-H3 video on a local ComfyUI. The driver builds the H3 graph, uploads the frames,
//! submits the graph under the call's own identity, follows the Job and keeps the saved MP4.
use super::geminiMedia::{IMAGES, checkImages, checkVersion, checkVideoParameters, publish};
use super::*;
use crate::comfyUi::ComfyUi;
use armillaryCore::{SessionContext, SessionMediaPort};
use armillaryProtocol::{ArtifactRef, LIMIT_ARTIFACT_BYTES, LIMIT_MEDIA_ATTACHMENT_BYTES};
use std::time::Duration;

const VIDEO: &str = "video.generate";
const POLL: Duration = Duration::from_secs(2);
const TRANSFER: Duration = Duration::from_secs(120);
const FPS: u64 = 24;
/// The shortest length H3 was trained on: 124 frames, about 5 seconds.
const MIN_FRAMES: u64 = 124;
const OUTPUT_NODE: &str = "15";
const SUBFOLDER: &str = "armillary";

pub struct ComfyUiVideo {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

/// The weight files a model name selects, and the steps its accelerating LoRA needs.
pub struct Weights {
    pub unet: &'static str,
    pub clip: &'static str,
    pub videoVae: &'static str,
    pub audioVae: &'static str,
    pub lora: Option<&'static str>,
    pub steps: u64,
}

pub fn weights(model: &str) -> Result<Weights> {
    match model {
        // FP8 diffusion model, NVFP4 text encoder and the 8-step LoRA: they run beside vLLM.
        "MiniMax-H3" => Ok(Weights {
            unet: "minimax_h3_fl2va_pruned_fp8_scaled.safetensors",
            clip: "qwen3vl_32b_minimax_h3_nvfp4_awq.safetensors",
            videoVae: "minimax_h3_video_vae_fp16.safetensors",
            audioVae: "minimax_h3_audio_vae_fp32.safetensors",
            lora: Some("minimax_h3_fl2v_turbo_8step_v1.0_comfyui_bf16.safetensors"),
            steps: 8,
        }),
        _ => Err(Fault::new(
            "binding.model",
            "ComfyUI video generation supports the model MiniMax-H3",
        )),
    }
}

/// Frames for a duration at 24 fps, on the model's 17k+5 grid and at least 124.
pub fn frames(seconds: u64) -> u64 {
    let frames = (seconds * FPS).max(MIN_FRAMES);
    frames + (22 - frames % 17) % 17
}

/// Width and height: about one megapixel at 720p, a quarter of it at 360p.
pub fn size(resolution: &str, ratio: &str) -> Result<(u64, u64)> {
    let (long, short) = match resolution {
        "720p" => (1344, 768),
        "360p" => (672, 384),
        _ => {
            return Err(
                invalidInput("MiniMax-H3 renders 360p or 720p").param("field", "resolution")
            );
        }
    };
    Ok(if ratio == "9:16" {
        (short, long)
    } else {
        (long, short)
    })
}

/// The prompt in H3's format. A prompt already written in it is kept as given.
pub fn prompt(text: &str, frames: usize, seconds: f64) -> String {
    if text.contains("integrated_multimodal_description:") {
        return text.to_owned();
    }
    let mut alignment = String::new();
    if frames >= 1 {
        alignment.push_str(
            "For the target video, at 0.00 seconds into the target video, <Picture 1> (from [Shot 1]) is fully referenced.",
        );
    }
    if frames == 2 {
        alignment.push_str(&format!(
            " At {seconds:.2} seconds into the target video, <Picture 2> (from [Shot 1]) is fully referenced."
        ));
    }
    if !alignment.is_empty() {
        alignment.push_str("\n\n");
    }
    format!(
        "{alignment}integrated_multimodal_description: [Shot 1] {text}\n\noverall_soundscape: Natural ambient sound that matches the scene.\n\nnon_diegetic_music: N/A"
    )
}

/// The H3 graph in ComfyUI's API form, saving to `armillary/<id>`.
#[allow(clippy::too_many_arguments)]
pub fn graph(
    weights: &Weights,
    prompt: &str,
    (width, height): (u64, u64),
    length: u64,
    images: &[String],
    seed: u64,
    id: &str,
) -> Value {
    let mut graph = json!({
        "1": {"class_type":"UNETLoader","inputs":{"unet_name":weights.unet,"weight_dtype":"default"}},
        "2": {"class_type":"CLIPLoader","inputs":{"clip_name":weights.clip,"type":"minimax","device":"default"}},
        "3": {"class_type":"VAELoader","inputs":{"vae_name":weights.videoVae}},
        "4": {"class_type":"VAELoader","inputs":{"vae_name":weights.audioVae}},
        "6": {"class_type":"MiniMaxH3ImageToVideo","inputs":{"clip":["2",0],"vae":["3",0],"prompt":prompt,
            "width":width,"height":height,"length":length}},
        "7": {"class_type":"RandomNoise","inputs":{"noise_seed":seed}},
        "8": {"class_type":"KSamplerSelect","inputs":{"sampler_name":"res_multistep"}},
        "12": {"class_type":"VAEDecode","inputs":{"samples":["11",0],"vae":["3",0]}},
        "13": {"class_type":"VAEDecodeAudio","inputs":{"samples":["11",0],"vae":["4",0]}},
        "14": {"class_type":"CreateVideo","inputs":{"images":["12",0],"audio":["13",0],"fps":FPS}},
        "15": {"class_type":"SaveVideo","inputs":{"video":["14",0],"filename_prefix":format!("{SUBFOLDER}/{id}"),
            "format":"auto","codec":"auto"}}
    });
    let model = match weights.lora {
        Some(lora) => {
            graph["16"] = json!({"class_type":"LoraLoaderModelOnly",
                "inputs":{"model":["1",0],"lora_name":lora,"strength_model":1.0}});
            json!(["16", 0])
        }
        None => json!(["1", 0]),
    };
    graph["9"] = json!({"class_type":"BasicScheduler",
        "inputs":{"model":model,"scheduler":"simple","steps":weights.steps,"denoise":1.0}});
    graph["10"] =
        json!({"class_type":"BasicGuider","inputs":{"model":model,"conditioning":["6",0]}});
    graph["11"] = json!({"class_type":"SamplerCustomAdvanced","inputs":{"noise":["7",0],"guider":["10",0],
        "sampler":["8",0],"sigmas":["9",0],"latent_image":["6",1]}});
    for (index, image) in images.iter().enumerate().take(2) {
        let (node, input) = [("5", "first_frame"), ("17", "last_frame")][index];
        graph[node] = json!({"class_type":"LoadImage","inputs":{"image":image}});
        graph["6"]["inputs"][input] = json!([node, 0]);
    }
    graph
}

fn unavailable(message: &str) -> Fault {
    Fault::new("render.unavailable", message)
}

impl ComfyUiVideo {
    pub const ID: &'static str = "ComfyUI-Video";

    fn url(instance: &BackendInstance, path: &str) -> String {
        format!("{}/{path}", instance.endpoint.trim_end_matches('/'))
    }

    async fn authorized(
        &self,
        instance: &BackendInstance,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        Ok(match self.transport.secret(instance).await? {
            Some(secret) => request.bearer_auth(secret),
            None => request,
        })
    }

    /// Puts a frame into ComfyUI's input folder; the name `LoadImage` reads it under.
    async fn upload(
        &self,
        instance: &BackendInstance,
        name: String,
        reference: &ArtifactRef,
        bytes: Vec<u8>,
    ) -> Result<String> {
        let url = Self::url(instance, "upload/image");
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(name)
            .mime_str(&reference.mediaType)
            .map_err(|_| invalidInput("Frame has an invalid media type"))?;
        let form = reqwest::multipart::Form::new()
            .part("image", part)
            .text("subfolder", SUBFOLDER)
            .text("type", "input")
            .text("overwrite", "true");
        let request = self
            .transport
            .clientFor(&url)
            .post(&url)
            .timeout(TRANSFER)
            .multipart(form);
        let response = self
            .authorized(instance, request)
            .await?
            .send()
            .await
            .map_err(|_| unavailable("ComfyUI did not accept the frame"))?;
        if !response.status().is_success() {
            return Err(unavailable("ComfyUI did not accept the frame"));
        }
        let body: Value = serde_json::from_slice(&boundedBody(response, 64 * 1024).await?)
            .map_err(|_| invalidOutput("ComfyUI returned an invalid upload receipt"))?;
        let stored = body["name"]
            .as_str()
            .filter(|name| !name.is_empty() && !name.contains(['/', '\\']))
            .ok_or_else(|| invalidOutput("ComfyUI returned an invalid upload receipt"))?;
        Ok(format!("{SUBFOLDER}/{stored}"))
    }

    /// The saved MP4 of a finished Job, which must carry the Job's own prefix.
    async fn download(
        &self,
        instance: &BackendInstance,
        id: &str,
        status: &Value,
    ) -> Result<Vec<u8>> {
        let item = status["outputs"][OUTPUT_NODE]["images"]
            .as_array()
            .and_then(|items| items.first())
            .ok_or_else(|| invalidOutput("ComfyUI saved no video"))?;
        let filename = item["filename"]
            .as_str()
            .filter(|name| {
                !name.contains(['/', '\\'])
                    && name.starts_with(&format!("{id}_"))
                    && name.ends_with(".mp4")
            })
            .ok_or_else(|| invalidOutput("ComfyUI output does not belong to this video"))?;
        if item["subfolder"] != SUBFOLDER || item["type"] != "output" {
            return Err(invalidOutput(
                "ComfyUI output does not belong to this video",
            ));
        }
        let url = Self::url(instance, "view");
        let request = self
            .transport
            .clientFor(&url)
            .get(&url)
            .timeout(TRANSFER)
            .query(&[
                ("filename", filename),
                ("subfolder", SUBFOLDER),
                ("type", "output"),
            ]);
        let response = self
            .authorized(instance, request)
            .await?
            .send()
            .await
            .map_err(|_| unavailable("ComfyUI video could not be retrieved"))?;
        if !response.status().is_success() {
            return Err(unavailable("ComfyUI video could not be retrieved"));
        }
        boundedBody(response, LIMIT_ARTIFACT_BYTES as usize).await
    }

    async fn generate(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        let request = request(&binding.binding.parameters, input)?;
        let weights = weights(binding.binding.model.as_deref().expect("validated model"))?;
        let id = uuid::Uuid::new_v4().to_string();
        let length = frames(request.seconds);
        let seconds = length as f64 / FPS as f64;
        let instance = &binding.instance;
        let mut images = Vec::with_capacity(request.images.len());
        for (index, artifact) in request.images.iter().enumerate() {
            let (reference, bytes) = self
                .artifacts
                .read(
                    &context.sessionId,
                    artifact,
                    LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
                )
                .await?;
            crate::media::require(&reference, IMAGES)?;
            let extension = if reference.mediaType == "image/png" {
                "png"
            } else {
                "jpg"
            };
            images.push(
                self.upload(
                    instance,
                    format!("{id}_{index}.{extension}"),
                    &reference,
                    bytes,
                )
                .await?,
            );
        }
        let seed = u64::from_str_radix(&id.replace('-', "")[..12], 16).unwrap_or(1);
        let graph = graph(
            &weights,
            &prompt(request.prompt, images.len(), seconds),
            request.size,
            length,
            &images,
            seed,
            &id,
        );
        let comfy = ComfyUi(self.transport.clone());
        comfy
            .submit(
                binding,
                &id,
                &json!({"prompt":graph,"prompt_id":id,"client_id":id}),
            )
            .await?;
        let status = loop {
            tokio::select! {
                () = context.control.cancel.cancelled() => {
                    let _ = comfy.cancel(binding, &id).await;
                    return Err(Fault::cancelled());
                }
                () = tokio::time::sleep(POLL) => {}
            }
            let status = match comfy.status(binding, &id).await {
                Ok(status) => status,
                Err(error)
                    if matches!(error.code.as_str(), "render.unavailable" | "render.unknown") =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            match status["status"].as_str() {
                Some("completed") => break status,
                Some("pending" | "in_progress") => {}
                Some("cancelled") => return Err(Fault::cancelled()),
                Some("failed") => {
                    let detail = status["execution_error"]["exception_message"]
                        .as_str()
                        .unwrap_or("")
                        .chars()
                        .take(300)
                        .collect::<String>();
                    return Err(
                        Fault::new("render.failed", "ComfyUI could not render the video")
                            .param("detail", detail),
                    );
                }
                _ => {
                    return Err(Fault::new(
                        "render.protocol",
                        "ComfyUI returned an unknown Job status",
                    ));
                }
            }
        };
        let bytes = self.download(instance, &id, &status).await?;
        let media = crate::media::inspectVideo(&bytes)?;
        let duration = media.properties["durationMs"]
            .as_u64()
            .map_or(seconds, |ms| ms as f64 / 1000.0);
        let artifact = publish(
            self.artifacts.as_ref(),
            Self::ID,
            context,
            binding,
            callId,
            &bytes,
            media.contentType,
            media.properties,
        )
        .await?;
        Ok(CapabilityOutput {
            summary: json!({"durationSeconds":duration}),
            data: json!({"videoArtifactId":artifact.id,"durationSeconds":duration}),
            usage: json!({}),
            artifacts: vec![artifact],
        })
    }
}

/// One local video request: the shared video input, narrowed to what H3 takes.
pub struct Request<'a> {
    pub prompt: &'a str,
    pub seconds: u64,
    pub size: (u64, u64),
    pub images: Vec<&'a str>,
}

pub fn request<'a>(parameters: &'a Value, input: &'a Value) -> Result<Request<'a>> {
    let video = super::video(parameters, input)?;
    if !input["references"].is_null() {
        return Err(invalidInput(
            "MiniMax-H3 takes a first frame and a last frame, not references",
        ));
    }
    Ok(Request {
        prompt: video.prompt,
        seconds: video.seconds,
        size: size(video.resolution, video.ratio)?,
        images: video.images,
    })
}

#[async_trait::async_trait]
impl CapabilityDriver for ComfyUiVideo {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            id: Self::ID.into(),
            version: "1.0.0".into(),
            protocol: Self::ID.into(),
            family: Some("comfyUi".into()),
            capabilities: vec![VIDEO.into()],
            modelRecipes: None,
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            remoteCancellation: false,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(format!("{}:video", Self::ID).as_bytes())
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != Self::ID {
            return Err(Fault::new(
                "driver.missing",
                "Instance selects a different driver",
            ));
        }
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        checkVersion(resolved, VIDEO, "1.0.0")?;
        weights(resolved.binding.model.as_deref().unwrap_or(""))?;
        checkVideoParameters(&resolved.binding.parameters)
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        request(&resolved.binding.parameters, input)?;
        Ok(armillaryCore::stableJson::digest(&json!({
            "driver":Self::ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,
            "input":input,"parameters":resolved.binding.parameters
        })))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        let video = super::video(&Value::Null, input)?;
        checkImages(self.artifacts.as_ref(), context, &video.images).await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(resolved)?;
        self.generate(context, resolved, callId, input).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn framesSnapToTheGrid() {
        assert_eq!(frames(3), 124);
        assert_eq!(frames(5), 124);
        assert_eq!(frames(10), 243);
        assert_eq!(frames(15), 362);
    }

    #[test]
    fn graphWiresFramesAndLora() {
        let weights = weights("MiniMax-H3").unwrap();
        let graph = graph(
            &weights,
            "p",
            (1344, 768),
            124,
            &["armillary/a.png".into()],
            7,
            "id",
        );
        assert_eq!(graph["6"]["inputs"]["first_frame"], json!(["5", 0]));
        assert!(graph["6"]["inputs"]["last_frame"].is_null());
        assert_eq!(graph["9"]["inputs"]["model"], json!(["16", 0]));
        assert_eq!(graph["15"]["inputs"]["filename_prefix"], "armillary/id");
    }

    #[test]
    fn promptTakesTheModelFormat() {
        let text = prompt("A cat blinks.", 1, 5.0);
        assert!(text.starts_with("For the target video, at 0.00 seconds"));
        assert!(text.contains("integrated_multimodal_description: [Shot 1] A cat blinks."));
        assert_eq!(
            prompt("integrated_multimodal_description: x", 0, 5.0),
            "integrated_multimodal_description: x"
        );
    }
}
