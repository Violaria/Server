//! BytePlus ModelArk video tasks. The Host checkpoints the ID between submit and retrieve.
use super::*;
use ArmillaryProtocol::{
    GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity, LimitArtifactBytes,
    LimitMediaAttachmentBytes,
};
use ArmillaryServerPorts::{
    Gateway::Ledger::{CostBound, QuotaBound},
    RemoteCapabilityDriver, SessionContext, SessionMediaPort,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::time::Duration;

pub struct SeedVideo {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}
const DriverId: &str = "Seed-Video";
const Tiers: [&str; 3] = [
    "Video720pOutputTokens",
    "Video1080pOutputTokens",
    "Video4kOutputTokens",
];

fn Tier(Spec: &Video<'_>, Model: &str) -> Result<(usize, u64)> {
    if Spec.Seconds < 4 {
        return Err(InvalidInput("Seedance requires at least four seconds"));
    }
    let (Index, Pixels) = match Spec.Resolution {
        "720p" => (0, 1280 * 720),
        "1080p" if !Model.contains("-flash-") => (1, 1920 * 1080),
        "4k" if !Model.contains("-flash-") => (2, 3840 * 2160),
        _ => {
            return Err(InvalidInput(
                "Unsupported Seedance resolution for this model",
            ));
        }
    };
    // Reference frames may determine the output ratio. Cover every ratio in the
    // provider's resolution table and round up to the next complete second.
    let Pixels = u64::max(Pixels, [1112 * 834, 2206 * 946, 3326 * 2494][Index]);
    Ok((Index, ((Spec.Seconds + 1) * Pixels * 24).div_ceil(1024)))
}

fn Ratio<'a>(Spec: &Video<'a>, Input: &Value, Parameters: &Value) -> Result<&'a str> {
    if Input
        .get("FirstFrame")
        .is_some_and(|Frame| !Frame.is_null())
    {
        if Input.get("AspectRatio").is_some() || Parameters.get("AspectRatio").is_some() {
            return Err(InvalidInput(
                "Seedance derives the aspect ratio from the first frame",
            ));
        }
        return Ok("adaptive");
    }
    Ok(Spec.Ratio)
}

fn TaskId(Id: &str) -> Result<&str> {
    if Id.is_empty()
        || Id.len() > 256
        || !Id
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || matches!(B, b'-' | b'_'))
    {
        return Err(InvalidOutput("Invalid Seedance task ID"));
    }
    Ok(Id)
}

fn MediaUrl(Endpoint: &str, Value: &Value) -> Result<reqwest::Url> {
    let Invalid = || InvalidOutput("Unexpected Seedance download URL");
    let Url = reqwest::Url::parse(Value.as_str().ok_or_else(Invalid)?).map_err(|_| Invalid())?;
    let Base = reqwest::Url::parse(Endpoint).map_err(|_| Invalid())?;
    let Provider = Url.host_str().is_some_and(|Host| {
        [".bytepluscdn.com", ".bytepluses.com", ".volces.com"]
            .iter()
            .any(|Suffix| Host.ends_with(Suffix))
    });
    if (Url.origin() != Base.origin()
        && !(Provider && Url.scheme() == "https" && Url.port().is_none()))
        || !matches!(Url.scheme(), "http" | "https")
        || !Url.username().is_empty()
        || Url.password().is_some()
        || Url.fragment().is_some()
    {
        return Err(Invalid());
    }
    Ok(Url)
}

impl SeedVideo {
    async fn Request(
        &self,
        Instance: &BackendInstance,
        Method: reqwest::Method,
        Id: Option<&str>,
    ) -> Result<reqwest::RequestBuilder> {
        let mut Url =
            crate::Native::Seed::Endpoint(&Instance.Endpoint, "contents/generations/tasks");
        if let Some(Id) = Id {
            Url.push('/');
            Url.push_str(TaskId(Id)?);
        }
        let mut Request = self
            .Transport
            .ClientFor(&Url)
            .request(Method, &Url)
            .timeout(Duration::from_secs(60));
        if let Some(Key) = self.Transport.Secret(Instance).await? {
            Request = Request.bearer_auth(Key);
        }
        Ok(Request)
    }
    async fn Exchange(Request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let Response = Request.send().await.map_err(|Error| {
            crate::Transport::RequestFailure(
                Error,
                "Capability.Unavailable",
                "Seedance task request failed",
            )
        })?;
        if !Response.status().is_success() {
            return Err(crate::Native::Seed::Rejection(Response, "Capability.Http").await);
        }
        Ok(Response)
    }
    async fn Json(Request: reqwest::RequestBuilder) -> Result<Value> {
        let Response = Self::Exchange(Request).await?;
        serde_json::from_slice(&BoundedBody(Response, 128 * 1024).await?)
            .map_err(|_| InvalidOutput("Invalid Seedance task response"))
    }
}
#[async_trait::async_trait]
impl RemoteCapabilityDriver for SeedVideo {
    async fn Submit(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<String> {
        let Spec = ParseVideo(&Resolved.Binding.Parameters, Input)?;
        Tier(
            &Spec,
            Resolved
                .Binding
                .Model
                .as_deref()
                .ok_or_else(|| InvalidOutput("Missing Seedance model"))?,
        )?;
        let mut Content = vec![json!({"type":"text","text":Spec.Prompt})];
        for (I, Id) in Spec.Images.iter().enumerate() {
            let (Artifact, Bytes) = self
                .Artifacts
                .Read(&Context.SessionId, Id, LimitMediaAttachmentBytes as usize)
                .await?;
            crate::Media::Require(&Artifact, &["image/png", "image/jpeg"])?;
            let Role = if !Input["References"].is_null() {
                "reference_image"
            } else if I == 0 {
                "first_frame"
            } else {
                "last_frame"
            };
            Content.push(json!({"type":"image_url","role":Role,"image_url":{"url":format!("data:{};base64,{}",Artifact.MediaType,STANDARD.encode(Bytes))}}));
        }
        let Ratio = Ratio(&Spec, Input, &Resolved.Binding.Parameters)?;
        let Request = self
            .Request(&Resolved.Instance, reqwest::Method::POST, None)
            .await?;
        let Response=Self::Json(Request.json(&json!({"model":Resolved.Binding.Model,"content":Content,"duration":Spec.Seconds,"resolution":Spec.Resolution,"ratio":Ratio}))).await?;
        Ok(TaskId(crate::OptionalText(&Response["id"]))?.into())
    }
    async fn Retrieve(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
        Id: &str,
        Observer: &dyn ArmillaryServerPorts::CapabilityUsageSink,
    ) -> Result<CapabilityOutput> {
        let Spec = ParseVideo(&Resolved.Binding.Parameters, Input)?;
        let Snapshot = loop {
            let Reply = Self::Json(
                self.Request(&Resolved.Instance, reqwest::Method::GET, Some(Id))
                    .await?,
            )
            .await?;
            if Reply["id"] != Id || Reply["model"] != json!(Resolved.Binding.Model) {
                return Err(InvalidOutput("Seedance task identity changed"));
            }
            match Reply["status"].as_str() {
                Some("succeeded") => break Reply,
                Some("queued" | "running") => {
                    tokio::select! {_=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled()),_=tokio::time::sleep(Duration::from_secs(2))=>{}}
                }
                Some("expired") => {
                    return Err(Fault::New(
                        "Capability.RemoteExpired",
                        "Seedance task expired",
                    ));
                }
                Some("cancelled") => {
                    return Err(Fault::New(
                        "Capability.RemoteCancelled",
                        "Seedance task was cancelled",
                    ));
                }
                Some("failed") => {
                    // The provider's code says why, such as a content policy on the audio track.
                    let Message = match Reply["error"]["code"].as_str() {
                        Some(Code) if Code.len() <= 128 => format!("Seedance task failed: {Code}"),
                        _ => "Seedance task failed".to_owned(),
                    };
                    return Err(Fault::New("Capability.RemoteFailed", Message));
                }
                _ => return Err(InvalidOutput("Unknown Seedance task state")),
            }
        };
        let (Index, _) = Tier(
            &Spec,
            Resolved
                .Binding
                .Model
                .as_deref()
                .ok_or_else(|| InvalidOutput("Missing Seedance model"))?,
        )?;
        let Usage = json!({"Tier":Tiers[Index],"Provider":Snapshot["usage"]});
        GeminiMedia::UsageBytes(&Usage)?;
        Observer.Observe(&self.NativeUsage(&Usage)).await?;
        let Url = MediaUrl(
            &Resolved.Instance.Endpoint,
            &Snapshot["content"]["video_url"],
        )?;
        // Signed object URLs carry their own authorization. Never forward the instance key.
        let Download = self
            .Transport
            .ClientFor(Url.as_str())
            .get(Url)
            .send()
            .await
            .map_err(|_| Fault::New("Capability.Download", "Seedance video download failed"))?;
        if !Download.status().is_success() {
            return Err(Fault::New(
                "Capability.Download",
                "Seedance video download was refused or expired",
            ));
        }
        // Signed object storage can be slow from the Host: the capability
        // deadline bounds the download, and a stall of a minute ends it.
        let Bytes = crate::SlowDownload(
            Download,
            LimitArtifactBytes as usize,
            Duration::from_secs(60),
            &Context.Control.Cancel,
        )
        .await?;
        let Media = crate::Media::InspectVideo(&Bytes)?;
        if !Media.Properties["Width"].as_u64().is_some_and(|N| N > 0)
            || !Media.Properties["DurationMs"]
                .as_u64()
                .is_some_and(|N| N > 0)
        {
            return Err(InvalidOutput(
                "Seedance MP4 has no readable video track or duration",
            ));
        }
        let Duration = Media.Properties["DurationMs"]
            .as_u64()
            .map_or(Spec.Seconds as f64, |Ms| Ms as f64 / 1000.0);
        let Artifact = GeminiMedia::Publish(
            self.Artifacts.as_ref(),
            DriverId,
            Context,
            Resolved,
            CallId,
            &Bytes,
            Media,
        )
        .await?;
        Ok(CapabilityOutput {
            Summary: json!({"DurationSeconds":Duration}),
            Data: json!({"VideoArtifactId":Artifact.Id,"DurationSeconds":Duration}),
            Usage,
            Artifacts: vec![Artifact],
        })
    }
    async fn Cancel(&self, Resolved: &ResolvedCapability, Id: &str) -> Result<()> {
        // ModelArk only cancels queued tasks. Deleting a completed task would discard its result.
        let Status = Self::Json(
            self.Request(&Resolved.Instance, reqwest::Method::GET, Some(Id))
                .await?,
        )
        .await?;
        if Status["id"] != Id || Status["model"] != json!(Resolved.Binding.Model) {
            return Err(InvalidOutput("Seedance task identity changed"));
        }
        match Status["status"].as_str() {
            Some("queued") => {
                Self::Exchange(
                    self.Request(&Resolved.Instance, reqwest::Method::DELETE, Some(Id))
                        .await?,
                )
                .await?;
                Ok(())
            }
            Some("cancelled" | "expired" | "failed") => Ok(()),
            _ => Err(Fault::New(
                "Capability.CancelUnavailable",
                "Seedance task is no longer queued",
            )),
        }
    }
}
#[async_trait::async_trait]
impl CapabilityDriver for SeedVideo {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            Id: DriverId.into(),
            Family: Some("Seed".into()),
            Version: "1.0.0".into(),
            Protocol: "arkVideoTasks".into(),
            Capabilities: vec!["Video.Generate".into()],
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            ModelRecipes: None,
            RemoteCancellation: true,
            PromptCacheSeconds: None,
            NativeTools: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"Seed-Video@1")
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != DriverId {
            return Err(Fault::New("Driver.Missing", "Unexpected video driver"));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        GeminiMedia::CheckVersion(Resolved, "Video.Generate", "1.0.0")?;
        if !Resolved
            .Binding
            .Model
            .as_deref()
            .is_some_and(crate::Native::Seed::Seedance)
        {
            return Err(Fault::New(
                "Binding.Model",
                "Expected a Dreamina-Seedance 2.5 model",
            ));
        }
        GeminiMedia::CheckVideoParameters(&Resolved.Binding.Parameters)
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        let Spec = ParseVideo(&Resolved.Binding.Parameters, Input)?;
        Tier(
            &Spec,
            Resolved
                .Binding
                .Model
                .as_deref()
                .ok_or_else(|| InvalidOutput("Missing Seedance model"))?,
        )?;
        Ratio(&Spec, Input, &Resolved.Binding.Parameters)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(
            &json!({"Driver":DriverId,"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,"Parameters":Resolved.Binding.Parameters,"Input":Input}),
        ))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        GeminiMedia::CheckImages(
            self.Artifacts.as_ref(),
            Context,
            &ParseVideo(&Value::Null, Input)?.Images,
        )
        .await
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        let mut Result = ArmillaryServerPorts::Gateway::Accounting::OpaqueUsage(Usage);
        for Metric in Tiers {
            let Value = if Usage["Tier"] == Metric {
                Usage["Provider"]["completion_tokens"].as_u64()
            } else {
                Some(0)
            };
            Result.Quantities.push(GatewayUsageQuantity {
                Metric: Metric.into(),
                Unit: "Token".into(),
                Quantity: Value.map(|N| N.to_string()),
                IncludedIn: None,
                Provenance: if Value.is_some() {
                    GatewayUsageProvenance::Reported
                } else {
                    GatewayUsageProvenance::Unavailable
                },
            });
        }
        Result
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Spec = ParseVideo(&Resolved.Binding.Parameters, Input)?;
        let (Index, N) = Tier(
            &Spec,
            Resolved
                .Binding
                .Model
                .as_deref()
                .ok_or_else(|| InvalidOutput("Missing Seedance model"))?,
        )?;
        Ok(Some(CostBound {
            Quantities: Tiers
                .into_iter()
                .enumerate()
                .map(|(I, Key)| ((Key.into(), "Token".into()), if I == Index { N } else { 0 }))
                .collect(),
            ..Default::default()
        }))
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        Ok(self
            .CostBound(Resolved, Input)?
            .expect("video bound")
            .Quantities
            .into_iter()
            .map(|((Metric, Unit), Quantity)| QuotaBound {
                Metric,
                Unit,
                Quantity: Quantity.to_string(),
                Currency: None,
            })
            .collect())
    }
    fn Remote(&self) -> Option<&dyn RemoteCapabilityDriver> {
        Some(self)
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        _: &ResolvedCapability,
        _: &str,
        _: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::New(
            "Gateway.DispatchRequired",
            "Seedance requires a checkpointed gateway attempt",
        ))
    }
}
