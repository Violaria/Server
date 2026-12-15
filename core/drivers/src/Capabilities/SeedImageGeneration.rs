//! BytePlus Seedream 5.5 single-image generation and reference edits.
use super::*;
use ArmillaryProtocol::{GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity};
use ArmillaryServerPorts::{
    Gateway::Ledger::{CostBound, QuotaBound},
    SessionContext, SessionMediaPort,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

pub struct SeedImages {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

const Id: &str = "Seed-Images";
const ImageInput: &str = "ImageInput";
const Tiers: [&str; 3] = ["ImageOutputSmall", "ImageOutputMedium", "ImageOutputLarge"];

fn OutputTier(Width: u32, Height: u32) -> Result<&'static str> {
    let Pixels = u64::from(Width) * u64::from(Height);
    if Width.max(Height) > Width.min(Height).saturating_mul(16) {
        return Err(InvalidInput("Seedream aspect ratio exceeds 16:1"));
    }
    match Pixels {
        921_600..=2_601_123 => Ok(Tiers[0]),
        2_601_124..=4_624_220 => Ok(Tiers[1]),
        4_624_221..=8_294_400 => Ok(Tiers[2]),
        _ => Err(InvalidInput(
            "Seedream dimensions exceed the supported pixel range",
        )),
    }
}
fn Shape(Request: &Generation<'_>) -> Result<(u32, u32)> {
    if Request.Count != 1
        || Request.References.len() > 10
        || Request.Quality != "auto"
        || (Request.Background == Some("transparent") && Request.Format != "png")
    {
        return Err(InvalidInput(
            "Seedream 5.5 requires one image, up to ten references, native quality and PNG for transparency",
        ));
    }
    let (Width, Height) = match Request.Size {
        Some(Explicit) => Explicit,
        // Use the driver preset only for omitted image options.
        None => (2048, 2048),
    };
    OutputTier(Width, Height)?;
    Ok((Width, Height))
}
fn Counts(References: usize, Tier: &str) -> BTreeMap<String, u64> {
    let mut Counts = BTreeMap::from([(ImageInput.to_owned(), References as u64)]);
    Counts.extend(Tiers.map(|Metric| (Metric.to_owned(), u64::from(Metric == Tier))));
    Counts
}

impl SeedImages {
    async fn References(
        &self,
        Context: &SessionContext,
        Spec: &Generation<'_>,
    ) -> Result<Vec<(ArmillaryProtocol::ArtifactRef, Vec<u8>)>> {
        let References = Images::References(self.Artifacts.as_ref(), Context, Spec).await?;
        for (_, Bytes) in &References {
            let Media = crate::Media::Inspect(Bytes)?;
            let (W, H) = (
                Media.Properties["Width"]
                    .as_u64()
                    .ok_or_else(|| InvalidInput("Missing reference dimensions"))?,
                Media.Properties["Height"]
                    .as_u64()
                    .ok_or_else(|| InvalidInput("Missing reference dimensions"))?,
            );
            if W.min(H) <= 14
                || W.max(H) > W.min(H) * 16
                || W * H > 36_000_000
                || Bytes.len() > 30_000_000
            {
                return Err(InvalidInput(
                    "Seedream reference image exceeds its supported dimensions or byte limit",
                ));
            }
        }
        Ok(References)
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for SeedImages {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            Id: Id.into(),
            Family: Some("Seed".into()),
            Version: "1.0.0".into(),
            Protocol: "arkImages".into(),
            Capabilities: vec!["Image.Generate".into()],
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            RemoteCancellation: false,
            PromptCacheSeconds: None,
            NativeTools: None,
            ModelParametersSchema: None,
            ModelRecipes: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"Seed-Images@1")
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != Id {
            return Err(Fault::New("Driver.Missing", "Unexpected image driver"));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Binding: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Binding.Instance)?;
        Images::CheckCapability(Binding)?;
        if !Binding
            .Binding
            .Model
            .as_deref()
            .is_some_and(crate::Native::Seed::Seedream)
        {
            return Err(Fault::New(
                "Binding.Model",
                "Expected a Dola-Seedream 5.5 model",
            ));
        }
        Ok(())
    }
    fn Preflight(&self, Binding: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Binding)?;
        Shape(&ParseGeneration(&Binding.Binding.Parameters, Input)?)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(
            &json!({"Driver":Id,"Endpoint":Binding.Instance.Endpoint,
            "Model":Binding.Binding.Model,"Input":Input,"Parameters":Binding.Binding.Parameters}),
        ))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Request = ParseGeneration(&Value::Null, Input)?;
        let Context =
            Context.ok_or_else(|| InvalidInput("Image generation needs an owning Session"))?;
        self.References(Context, &Request).await?;
        Ok(())
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        let mut Result = ArmillaryServerPorts::Gateway::Accounting::OpaqueUsage(Usage);
        for Metric in std::iter::once(ImageInput).chain(Tiers) {
            let Value = Usage["Images"][Metric].as_u64();
            Result.Quantities.push(GatewayUsageQuantity {
                Metric: Metric.into(),
                Unit: "Image".into(),
                Quantity: Value.map(|V| V.to_string()),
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
    fn CostBound(&self, Binding: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        let Request = ParseGeneration(&Binding.Binding.Parameters, Input)?;
        let (Width, Height) = Shape(&Request)?;
        Ok(Some(CostBound {
            Quantities: Counts(Request.References.len(), OutputTier(Width, Height)?)
                .into_iter()
                .map(|(Metric, N)| ((Metric, "Image".into()), N))
                .collect(),
            ..Default::default()
        }))
    }
    fn QuotaBounds(&self, Binding: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        Ok(self
            .CostBound(Binding, Input)?
            .expect("image count")
            .Quantities
            .into_iter()
            .map(|((Metric, Unit), Quantity)| QuotaBound {
                Metric,
                Unit,
                Currency: None,
                Quantity: Quantity.to_string(),
            })
            .collect())
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Binding)?;
        let Spec = ParseGeneration(&Binding.Binding.Parameters, Input)?;
        let (Width, Height) = Shape(&Spec)?;
        let mut Body = json!({"model":Binding.Binding.Model,"prompt":Spec.Prompt,"size":format!("{Width}x{Height}"),
            "response_format":"b64_json","output_format":Spec.Format});
        if let Some(Background) = Spec.Background {
            Body["background"] = json!(Background);
        }
        let References = self.References(Context, &Spec).await?;
        if !References.is_empty() {
            Body["image"] = json!(
                References
                    .iter()
                    .map(|(R, Bytes)| format!(
                        "data:{};base64,{}",
                        R.MediaType,
                        STANDARD.encode(Bytes)
                    ))
                    .collect::<Vec<_>>()
            );
        }
        let Endpoint =
            crate::Native::Seed::Endpoint(&Binding.Instance.Endpoint, "images/generations");
        let mut Request = self
            .Transport
            .ClientFor(&Endpoint)
            .post(&Endpoint)
            .json(&Body);
        if let Some(Secret) = self.Transport.Secret(&Binding.Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        let Response = Request.send().await.map_err(|Error| {
            crate::Transport::RequestFailure(
                Error,
                "Capability.Unavailable",
                "Seedream request failed",
            )
        })?;
        if !Response.status().is_success() {
            return Err(crate::Native::Seed::Rejection(Response, "Capability.Http").await);
        }
        let Bytes = BoundedBody(Response, Binding.Binding.MaxOutputBytes as usize).await?;
        let Response: Value = serde_json::from_slice(&Bytes)
            .map_err(|_| InvalidOutput("Invalid Seedream response"))?;
        let Data = Response["data"]
            .as_array()
            .filter(|Items| Items.len() == 1)
            .ok_or_else(|| InvalidOutput("Expected exactly one Seedream result"))?;
        let Bytes = Images::Decode(&Data[0]["b64_json"])?;
        if Bytes.len() > ArmillaryProtocol::LimitMediaAttachmentBytes as usize {
            return Err(InvalidOutput("Seedream image exceeds the media size limit"));
        }
        let Media = crate::Media::Inspect(&Bytes)?;
        if Media.ContentType != format!("image/{}", Spec.Format) {
            return Err(InvalidOutput("Seedream returned the wrong image format"));
        }
        if Media.Properties["Width"] != Width || Media.Properties["Height"] != Height {
            return Err(InvalidOutput("Seedream returned unexpected dimensions"));
        }
        if Spec.Background == Some("transparent") {
            use image::ImageDecoder;
            let Decoder = image::codecs::png::PngDecoder::new(std::io::Cursor::new(&Bytes))
                .map_err(|_| InvalidOutput("Could not read Seedream PNG transparency"))?;
            if !Decoder.color_type().has_alpha() {
                return Err(InvalidOutput(
                    "Seedream returned a PNG without an alpha channel",
                ));
            }
        }
        let Usage = json!({"Provider":Response["usage"],"Images":Counts(References.len(),OutputTier(Width,Height)?)});
        GeminiMedia::UsageBytes(&Usage)?;
        let Artifact = GeminiMedia::Publish(
            self.Artifacts.as_ref(),
            Id,
            Context,
            Binding,
            CallId,
            &Bytes,
            Media,
        )
        .await?;
        Images::Output(vec![Artifact], None, Usage)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn ReferenceEditsReserveTheImageAndItsPixelTier() {
        let Got = Counts(1, OutputTier(2048, 2048).unwrap());
        assert_eq!(Got["ImageInput"], 1);
        assert_eq!(Got["ImageOutputMedium"], 1);
        assert_eq!(Got["ImageOutputLarge"], 0);
        assert!(OutputTier(512, 512).is_err());
    }
}
