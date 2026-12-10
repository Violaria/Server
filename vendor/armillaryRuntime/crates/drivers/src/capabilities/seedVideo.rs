//! BytePlus ModelArk video tasks. The Host checkpoints the ID between submit and retrieve.
use super::*;
use armillaryCore::{
    RemoteCapabilityDriver, SessionContext, SessionMediaPort,
    gateway::ledger::{CostBound, QuotaBound},
};
use armillaryProtocol::{
    GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity, LIMIT_ARTIFACT_BYTES,
    LIMIT_MEDIA_ATTACHMENT_BYTES,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::time::Duration;

pub struct SeedVideo {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}
const ID: &str = "Seed-Video";
const TIERS: [&str; 3] = [
    "video720pOutputTokens",
    "video1080pOutputTokens",
    "video4kOutputTokens",
];

fn tier(spec: &Video<'_>, model: &str) -> Result<(usize, u64)> {
    if spec.seconds < 4 {
        return Err(invalidInput("Seedance requires at least four seconds"));
    }
    let (index, pixels) = match spec.resolution {
        "720p" => (0, 1280 * 720),
        "1080p" if !model.contains("-flash-") => (1, 1920 * 1080),
        "4k" if !model.contains("-flash-") => (2, 3840 * 2160),
        _ => {
            return Err(invalidInput(
                "Unsupported Seedance resolution for this model",
            ));
        }
    };
    // Reference frames may determine the output ratio. Cover every ratio in the
    // provider's resolution table and round up to the next complete second.
    let pixels = u64::max(pixels, [1112 * 834, 2206 * 946, 3326 * 2494][index]);
    Ok((index, ((spec.seconds + 1) * pixels * 24).div_ceil(1024)))
}

fn ratio<'a>(spec: &Video<'a>, input: &Value, parameters: &Value) -> Result<&'a str> {
    if input
        .get("firstFrame")
        .is_some_and(|frame| !frame.is_null())
    {
        if input.get("aspectRatio").is_some() || parameters.get("aspectRatio").is_some() {
            return Err(invalidInput(
                "Seedance derives the aspect ratio from the first frame",
            ));
        }
        return Ok("adaptive");
    }
    Ok(spec.ratio)
}

fn taskId(id: &str) -> Result<&str> {
    if id.is_empty()
        || id.len() > 256
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalidOutput("Invalid Seedance task ID"));
    }
    Ok(id)
}

fn mediaUrl(endpoint: &str, value: &Value) -> Result<reqwest::Url> {
    let invalid = || invalidOutput("Unexpected Seedance download URL");
    let url = reqwest::Url::parse(value.as_str().ok_or_else(invalid)?).map_err(|_| invalid())?;
    let base = reqwest::Url::parse(endpoint).map_err(|_| invalid())?;
    let provider = url.host_str().is_some_and(|host| {
        [".bytepluscdn.com", ".bytepluses.com", ".volces.com"]
            .iter()
            .any(|suffix| host.ends_with(suffix))
    });
    if (url.origin() != base.origin()
        && !(provider && url.scheme() == "https" && url.port().is_none()))
        || !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url)
}

impl SeedVideo {
    async fn request(
        &self,
        instance: &BackendInstance,
        method: reqwest::Method,
        id: Option<&str>,
    ) -> Result<reqwest::RequestBuilder> {
        let mut url =
            crate::native::seed::endpoint(&instance.endpoint, "contents/generations/tasks");
        if let Some(id) = id {
            url.push('/');
            url.push_str(taskId(id)?);
        }
        let mut request = self
            .transport
            .clientFor(&url)
            .request(method, &url)
            .timeout(Duration::from_secs(60));
        if let Some(key) = self.transport.secret(instance).await? {
            request = request.bearer_auth(key);
        }
        Ok(request)
    }
    async fn exchange(request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let response = request.send().await.map_err(|error| {
            crate::transport::requestFailure(
                error,
                "capability.unavailable",
                "Seedance task request failed",
            )
        })?;
        if !response.status().is_success() {
            return Err(crate::native::seed::rejection(response, "capability.http").await);
        }
        Ok(response)
    }
    async fn json(request: reqwest::RequestBuilder) -> Result<Value> {
        let response = Self::exchange(request).await?;
        serde_json::from_slice(&boundedBody(response, 128 * 1024).await?)
            .map_err(|_| invalidOutput("Invalid Seedance task response"))
    }
}
#[async_trait::async_trait]
impl RemoteCapabilityDriver for SeedVideo {
    async fn submit(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        input: &Value,
    ) -> Result<String> {
        let spec = video(&resolved.binding.parameters, input)?;
        tier(&spec, resolved.binding.model.as_deref().unwrap_or(""))?;
        let mut content = vec![json!({"type":"text","text":spec.prompt})];
        for (i, id) in spec.images.iter().enumerate() {
            let (artifact, bytes) = self
                .artifacts
                .read(
                    &context.sessionId,
                    id,
                    LIMIT_MEDIA_ATTACHMENT_BYTES as usize,
                )
                .await?;
            crate::media::require(&artifact, &["image/png", "image/jpeg"])?;
            let role = if !input["references"].is_null() {
                "reference_image"
            } else if i == 0 {
                "first_frame"
            } else {
                "last_frame"
            };
            content.push(json!({"type":"image_url","role":role,"image_url":{"url":format!("data:{};base64,{}",artifact.mediaType,STANDARD.encode(bytes))}}));
        }
        let ratio = ratio(&spec, input, &resolved.binding.parameters)?;
        let request = self
            .request(&resolved.instance, reqwest::Method::POST, None)
            .await?;
        let response=Self::json(request.json(&json!({"model":resolved.binding.model,"content":content,"duration":spec.seconds,"resolution":spec.resolution,"ratio":ratio}))).await?;
        Ok(taskId(response["id"].as_str().unwrap_or(""))?.into())
    }
    async fn retrieve(
        &self,
        context: &SessionContext,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
        id: &str,
        observer: &dyn armillaryCore::CapabilityUsageSink,
    ) -> Result<CapabilityOutput> {
        let spec = video(&resolved.binding.parameters, input)?;
        let snapshot = loop {
            let reply = Self::json(
                self.request(&resolved.instance, reqwest::Method::GET, Some(id))
                    .await?,
            )
            .await?;
            if reply["id"] != id || reply["model"] != json!(resolved.binding.model) {
                return Err(invalidOutput("Seedance task identity changed"));
            }
            match reply["status"].as_str() {
                Some("succeeded") => break reply,
                Some("queued" | "running") => {
                    tokio::select! {_=context.control.cancel.cancelled()=>return Err(Fault::cancelled()),_=tokio::time::sleep(Duration::from_secs(2))=>{}}
                }
                Some("expired") => {
                    return Err(Fault::new(
                        "capability.remoteExpired",
                        "Seedance task expired",
                    ));
                }
                Some("cancelled") => {
                    return Err(Fault::new(
                        "capability.remoteCancelled",
                        "Seedance task was cancelled",
                    ));
                }
                Some("failed") => {
                    // The provider's code says why, such as a content policy on the audio track.
                    let message = match reply["error"]["code"].as_str() {
                        Some(code) if code.len() <= 128 => format!("Seedance task failed: {code}"),
                        _ => "Seedance task failed".to_owned(),
                    };
                    return Err(Fault::new("capability.remoteFailed", message));
                }
                _ => return Err(invalidOutput("Unknown Seedance task state")),
            }
        };
        let (index, _) = tier(&spec, resolved.binding.model.as_deref().unwrap_or(""))?;
        let usage = json!({"tier":TIERS[index],"provider":snapshot["usage"]});
        geminiMedia::usageBytes(&usage)?;
        observer.observe(&self.nativeUsage(&usage)).await?;
        let url = mediaUrl(
            &resolved.instance.endpoint,
            &snapshot["content"]["video_url"],
        )?;
        // Signed object URLs carry their own authorization. Never forward the instance key.
        let download = self
            .transport
            .clientFor(url.as_str())
            .get(url)
            .send()
            .await
            .map_err(|_| Fault::new("capability.download", "Seedance video download failed"))?;
        if !download.status().is_success() {
            return Err(Fault::new(
                "capability.download",
                "Seedance video download was refused or expired",
            ));
        }
        // Signed object storage can be slow from the Host: the capability
        // deadline bounds the download, and a stall of a minute ends it.
        let bytes = crate::slowDownload(
            download,
            LIMIT_ARTIFACT_BYTES as usize,
            Duration::from_secs(60),
            &context.control.cancel,
        )
        .await?;
        let media = crate::media::inspectVideo(&bytes)?;
        if !media.properties["width"].as_u64().is_some_and(|n| n > 0)
            || !media.properties["durationMs"]
                .as_u64()
                .is_some_and(|n| n > 0)
        {
            return Err(invalidOutput(
                "Seedance MP4 has no readable video track or duration",
            ));
        }
        let duration = media.properties["durationMs"]
            .as_u64()
            .map(|ms| ms as f64 / 1000.0)
            .unwrap_or(spec.seconds as f64);
        let artifact = geminiMedia::publish(
            self.artifacts.as_ref(),
            ID,
            context,
            resolved,
            callId,
            &bytes,
            media.contentType,
            media.properties,
        )
        .await?;
        Ok(CapabilityOutput {
            summary: json!({"durationSeconds":duration}),
            data: json!({"videoArtifactId":artifact.id,"durationSeconds":duration}),
            usage,
            artifacts: vec![artifact],
        })
    }
    async fn cancel(&self, resolved: &ResolvedCapability, id: &str) -> Result<()> {
        // ModelArk only cancels queued tasks. Deleting a completed task would discard its result.
        let status = Self::json(
            self.request(&resolved.instance, reqwest::Method::GET, Some(id))
                .await?,
        )
        .await?;
        if status["id"] != id || status["model"] != json!(resolved.binding.model) {
            return Err(invalidOutput("Seedance task identity changed"));
        }
        match status["status"].as_str() {
            Some("queued") => {
                Self::exchange(
                    self.request(&resolved.instance, reqwest::Method::DELETE, Some(id))
                        .await?,
                )
                .await?;
                Ok(())
            }
            Some("cancelled" | "expired" | "failed") => Ok(()),
            _ => Err(Fault::new(
                "capability.cancelUnavailable",
                "Seedance task is no longer queued",
            )),
        }
    }
}
#[async_trait::async_trait]
impl CapabilityDriver for SeedVideo {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            id: ID.into(),
            family: Some("seed".into()),
            version: "1.0.0".into(),
            protocol: "arkVideoTasks".into(),
            capabilities: vec!["video.generate".into()],
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            modelRecipes: None,
            remoteCancellation: true,
            promptCacheSeconds: None,
            nativeTools: None,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(b"Seed-Video@1")
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != ID {
            return Err(Fault::new("driver.missing", "Unexpected video driver"));
        }
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        geminiMedia::checkVersion(resolved, "video.generate", "1.0.0")?;
        if !resolved
            .binding
            .model
            .as_deref()
            .is_some_and(crate::native::seed::seedance)
        {
            return Err(Fault::new(
                "binding.model",
                "Expected a Dreamina-Seedance 2.5 model",
            ));
        }
        geminiMedia::checkVideoParameters(&resolved.binding.parameters)
    }
    fn preflight(&self, resolved: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(resolved)?;
        let spec = video(&resolved.binding.parameters, input)?;
        tier(&spec, resolved.binding.model.as_deref().unwrap_or(""))?;
        ratio(&spec, input, &resolved.binding.parameters)?;
        Ok(armillaryCore::stableJson::digest(
            &json!({"driver":ID,"endpoint":resolved.instance.endpoint,"model":resolved.binding.model,"parameters":resolved.binding.parameters,"input":input}),
        ))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        geminiMedia::checkImages(
            self.artifacts.as_ref(),
            context,
            &video(&Value::Null, input)?.images,
        )
        .await
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        let mut result = armillaryCore::gateway::accounting::opaqueUsage(usage);
        for metric in TIERS {
            let value = if usage["tier"] == metric {
                usage["provider"]["completion_tokens"].as_u64()
            } else {
                Some(0)
            };
            result.quantities.push(GatewayUsageQuantity {
                metric: metric.into(),
                unit: "token".into(),
                quantity: value.map(|n| n.to_string()),
                includedIn: None,
                provenance: if value.is_some() {
                    GatewayUsageProvenance::Reported
                } else {
                    GatewayUsageProvenance::Unavailable
                },
            });
        }
        result
    }
    fn costBound(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
        let spec = video(&resolved.binding.parameters, input)?;
        let (index, n) = tier(&spec, resolved.binding.model.as_deref().unwrap_or(""))?;
        Ok(Some(CostBound {
            quantities: TIERS
                .into_iter()
                .enumerate()
                .map(|(i, key)| ((key.into(), "token".into()), if i == index { n } else { 0 }))
                .collect(),
            ..Default::default()
        }))
    }
    fn quotaBounds(&self, resolved: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        Ok(self
            .costBound(resolved, input)?
            .expect("video bound")
            .quantities
            .into_iter()
            .map(|((metric, unit), quantity)| QuotaBound {
                metric,
                unit,
                quantity: quantity.to_string(),
                currency: None,
            })
            .collect())
    }
    fn remote(&self) -> Option<&dyn RemoteCapabilityDriver> {
        Some(self)
    }
    async fn invoke(
        &self,
        _: &SessionContext,
        _: &ResolvedCapability,
        _: &str,
        _: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::new(
            "gateway.dispatchRequired",
            "Seedance requires a checkpointed gateway attempt",
        ))
    }
}
