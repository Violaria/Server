//! BytePlus Seedream 5.5 single-image generation and reference edits.
use super::*;
use armillaryCore::{
    SessionContext, SessionMediaPort,
    gateway::ledger::{CostBound, QuotaBound},
};
use armillaryProtocol::{GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeMap;

pub struct SeedImages {
    pub transport: Arc<HttpTransport>,
    pub artifacts: Arc<dyn SessionMediaPort>,
}

const ID: &str = "Seed-Images";
const INPUT: &str = "imageInput";
const TIERS: [&str; 3] = ["imageOutputSmall", "imageOutputMedium", "imageOutputLarge"];

fn outputTier(width: u32, height: u32) -> Result<&'static str> {
    let pixels = u64::from(width) * u64::from(height);
    if width.max(height) > width.min(height).saturating_mul(16) {
        return Err(invalidInput("Seedream aspect ratio exceeds 16:1"));
    }
    match pixels {
        921_600..=2_601_123 => Ok(TIERS[0]),
        2_601_124..=4_624_220 => Ok(TIERS[1]),
        4_624_221..=8_294_400 => Ok(TIERS[2]),
        _ => Err(invalidInput(
            "Seedream dimensions exceed the supported pixel range",
        )),
    }
}
fn shape(request: &Generation<'_>) -> Result<(u32, u32)> {
    if request.count != 1
        || request.references.len() > 10
        || request.quality != "auto"
        || (request.background == Some("transparent") && request.format != "png")
    {
        return Err(invalidInput(
            "Seedream 5.5 requires one image, up to ten references, native quality and PNG for transparency",
        ));
    }
    let (width, height) = request.size.unwrap_or((2048, 2048));
    outputTier(width, height)?;
    Ok((width, height))
}
fn counts(references: usize, tier: &str) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::from([(INPUT.to_owned(), references as u64)]);
    counts.extend(TIERS.map(|metric| (metric.to_owned(), u64::from(metric == tier))));
    counts
}

impl SeedImages {
    async fn references(
        &self,
        context: &SessionContext,
        spec: &Generation<'_>,
    ) -> Result<Vec<(armillaryProtocol::ArtifactRef, Vec<u8>)>> {
        let references = images::references(self.artifacts.as_ref(), context, spec).await?;
        for (_, bytes) in &references {
            let media = crate::media::inspect(bytes)?;
            let (w, h) = (
                media.properties["width"].as_u64().unwrap_or(0),
                media.properties["height"].as_u64().unwrap_or(0),
            );
            if w.min(h) <= 14
                || w.max(h) > w.min(h) * 16
                || w * h > 36_000_000
                || bytes.len() > 30_000_000
            {
                return Err(invalidInput(
                    "Seedream reference image exceeds its supported dimensions or byte limit",
                ));
            }
        }
        Ok(references)
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for SeedImages {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            id: ID.into(),
            family: Some("seed".into()),
            version: "1.0.0".into(),
            protocol: "arkImages".into(),
            capabilities: vec!["image.generate".into()],
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            remoteCancellation: false,
            promptCacheSeconds: None,
            nativeTools: None,
            modelParametersSchema: None,
            modelRecipes: None,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(b"Seed-Images@1")
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != ID {
            return Err(Fault::new("driver.missing", "Unexpected image driver"));
        }
        self.transport.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, binding: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&binding.instance)?;
        images::checkCapability(binding)?;
        if !binding
            .binding
            .model
            .as_deref()
            .is_some_and(crate::native::seed::seedream)
        {
            return Err(Fault::new(
                "binding.model",
                "Expected a Dola-Seedream 5.5 model",
            ));
        }
        Ok(())
    }
    fn preflight(&self, binding: &ResolvedCapability, input: &Value) -> Result<String> {
        self.validate(binding)?;
        shape(&generation(&binding.binding.parameters, input)?)?;
        Ok(armillaryCore::stableJson::digest(
            &json!({"driver":ID,"endpoint":binding.instance.endpoint,
            "model":binding.binding.model,"input":input,"parameters":binding.binding.parameters}),
        ))
    }
    async fn validateSessionInput(
        &self,
        context: Option<&SessionContext>,
        input: &Value,
    ) -> Result<()> {
        let request = generation(&Value::Null, input)?;
        let context =
            context.ok_or_else(|| invalidInput("Image generation needs an owning Session"))?;
        self.references(context, &request).await?;
        Ok(())
    }
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        let mut result = armillaryCore::gateway::accounting::opaqueUsage(usage);
        for metric in std::iter::once(INPUT).chain(TIERS) {
            let value = usage["images"][metric].as_u64();
            result.quantities.push(GatewayUsageQuantity {
                metric: metric.into(),
                unit: "image".into(),
                quantity: value.map(|v| v.to_string()),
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
    fn costBound(&self, binding: &ResolvedCapability, input: &Value) -> Result<Option<CostBound>> {
        let request = generation(&binding.binding.parameters, input)?;
        let (width, height) = shape(&request)?;
        Ok(Some(CostBound {
            quantities: counts(request.references.len(), outputTier(width, height)?)
                .into_iter()
                .map(|(metric, n)| ((metric, "image".into()), n))
                .collect(),
            ..Default::default()
        }))
    }
    fn quotaBounds(&self, binding: &ResolvedCapability, input: &Value) -> Result<Vec<QuotaBound>> {
        Ok(self
            .costBound(binding, input)?
            .expect("image count")
            .quantities
            .into_iter()
            .map(|((metric, unit), quantity)| QuotaBound {
                metric,
                unit,
                currency: None,
                quantity: quantity.to_string(),
            })
            .collect())
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validate(binding)?;
        let spec = generation(&binding.binding.parameters, input)?;
        let (width, height) = shape(&spec)?;
        let mut body = json!({"model":binding.binding.model,"prompt":spec.prompt,"size":format!("{width}x{height}"),
            "response_format":"b64_json","output_format":spec.format});
        if let Some(background) = spec.background {
            body["background"] = json!(background);
        }
        let references = self.references(context, &spec).await?;
        if !references.is_empty() {
            body["image"] = json!(
                references
                    .iter()
                    .map(|(r, bytes)| format!(
                        "data:{};base64,{}",
                        r.mediaType,
                        STANDARD.encode(bytes)
                    ))
                    .collect::<Vec<_>>()
            );
        }
        let endpoint =
            crate::native::seed::endpoint(&binding.instance.endpoint, "images/generations");
        let mut request = self
            .transport
            .clientFor(&endpoint)
            .post(&endpoint)
            .json(&body);
        if let Some(secret) = self.transport.secret(&binding.instance).await? {
            request = request.bearer_auth(secret);
        }
        let response = request.send().await.map_err(|error| {
            crate::transport::requestFailure(
                error,
                "capability.unavailable",
                "Seedream request failed",
            )
        })?;
        if !response.status().is_success() {
            return Err(crate::native::seed::rejection(response, "capability.http").await);
        }
        let bytes = boundedBody(response, binding.binding.maxOutputBytes as usize).await?;
        let response: Value = serde_json::from_slice(&bytes)
            .map_err(|_| invalidOutput("Invalid Seedream response"))?;
        let data = response["data"]
            .as_array()
            .filter(|items| items.len() == 1)
            .ok_or_else(|| invalidOutput("Expected exactly one Seedream result"))?;
        let bytes = images::decode(&data[0]["b64_json"])?;
        if bytes.len() > armillaryProtocol::LIMIT_MEDIA_ATTACHMENT_BYTES as usize {
            return Err(invalidOutput("Seedream image exceeds the media size limit"));
        }
        let media = crate::media::inspect(&bytes)?;
        if media.contentType != format!("image/{}", spec.format) {
            return Err(invalidOutput("Seedream returned the wrong image format"));
        }
        if media.properties["width"] != width || media.properties["height"] != height {
            return Err(invalidOutput("Seedream returned unexpected dimensions"));
        }
        if spec.background == Some("transparent") {
            use image::ImageDecoder;
            let decoder = image::codecs::png::PngDecoder::new(std::io::Cursor::new(&bytes))
                .map_err(|_| invalidOutput("Could not read Seedream PNG transparency"))?;
            if !decoder.color_type().has_alpha() {
                return Err(invalidOutput(
                    "Seedream returned a PNG without an alpha channel",
                ));
            }
        }
        let usage = json!({"provider":response["usage"],"images":counts(references.len(),outputTier(width,height)?)});
        geminiMedia::usageBytes(&usage)?;
        let artifact = geminiMedia::publish(
            self.artifacts.as_ref(),
            ID,
            context,
            binding,
            callId,
            &bytes,
            media.contentType,
            media.properties,
        )
        .await?;
        images::output(vec![artifact], None, usage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn referenceEditsReserveTheImageAndItsPixelTier() {
        let got = counts(1, outputTier(2048, 2048).unwrap());
        assert_eq!(got["imageInput"], 1);
        assert_eq!(got["imageOutputMedium"], 1);
        assert_eq!(got["imageOutputLarge"], 0);
        assert!(outputTier(512, 512).is_err());
    }
}
