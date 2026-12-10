//! BytePlus ModelArk's stateless Responses API and regional model catalog.
use super::*;
use crate::Recipes::FieldConstraint;
use ArmillaryCore::{
    ModelOutcome, ToolSpec, ModelControls::ControlValues, Native::NativeResponses,
};
use ArmillaryProtocol::{Message, ModelBinding};
use async_trait::async_trait;
use std::{collections::BTreeSet, sync::Arc};

pub struct SeedDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}

pub(crate) fn endpoint(base: &str, resource: &str) -> String {
    format!("{}/{}", base.trim_end_matches('/'), resource)
}

/// Keep the operator-actionable provider code without retaining account IDs or echoed inputs.
pub(crate) async fn rejection(response: reqwest::Response, code: &str) -> Fault {
    let status = response.status().as_u16();
    let mut fault = crate::Transport::responseFailure(
        &response,
        &[401, 403],
        code,
        "BytePlus ModelArk rejected the request",
    );
    if let Ok(bytes) = crate::boundedBody(response, 64 * 1024).await
        && let Ok(body) = serde_json::from_slice::<Value>(&bytes)
        && let Some(reason) = body["error"]["code"].as_str().filter(|s| {
            !s.is_empty()
                && s.len() <= 96
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        })
    {
        if status == 404 && reason == "ModelNotOpen" {
            fault.message = "Activate the selected model in this region's ModelArk console".into();
            if let Some(evidence) = fault.inference.as_mut() {
                evidence.kind =
                    ArmillaryCore::Gateway::Health::FailureKind::RejectedBeforeExecution;
            }
        }
        fault = fault.param("providerCode", reason.to_owned());
    }
    fault
}
pub(crate) fn seedream(model: &str) -> bool {
    model.starts_with("dola-seedream-5-5-")
}
pub(crate) fn seedance(model: &str) -> bool {
    model.starts_with("dreamina-seedance-2-5-")
}

fn roster(body: &Value) -> Result<Value> {
    let entries = body["data"]
        .as_array()
        .filter(|_| body["object"] == "list")
        .ok_or_else(|| error("ModelArk returned an invalid model list"))?;
    let mut models = Vec::new();
    let mut details = serde_json::Map::new();
    let mut seen = BTreeSet::new();
    for entry in entries {
        let id = entry["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256 && seen.insert(*id))
            .ok_or_else(|| error("ModelArk returned an invalid or duplicate model ID"))?;
        let mut tags = Vec::new();
        match entry["domain"].as_str() {
            Some("LLM" | "VLM")
                if id.starts_with("dola-seed-2-1-turbo-")
                    && entry["api_supported"]["responses"] == true =>
            {
                tags.push("chat");
                if entry.pointer("/features/tools/function_calling") == Some(&Value::Bool(true)) {
                    tags.push("tools");
                }
                if entry
                    .pointer("/features/thinking/types")
                    .and_then(Value::as_array)
                    .is_some_and(|types| types.iter().any(|t| t == "enabled"))
                    || entry
                        .pointer("/features/thinking/type")
                        .and_then(Value::as_str)
                        == Some("enabled")
                {
                    tags.push("reasoning");
                }
                if entry
                    .pointer("/modalities/input_modalities")
                    .and_then(Value::as_array)
                    .is_some_and(|list| list.iter().any(|value| value == "image"))
                {
                    tags.push("imageInput");
                }
            }
            Some("ImageGeneration")
                if seedream(id)
                    && entry["api_supported"]
                        .get("images/generations")
                        .is_some_and(|v| v == true) =>
            {
                tags.push("image.generate")
            }
            Some("VideoGeneration")
                if seedance(id)
                    && entry["api_supported"]
                        .get("contents/generations")
                        .is_some_and(|v| v == true) =>
            {
                tags.push("video.generate")
            }
            _ => {}
        }
        models.push(id);
        let limits = &entry["token_limits"];
        let limit = |name: &str, fallback: &str| {
            limits
                .get(name)
                .unwrap_or(&entry[fallback])
                .as_u64()
                .filter(|value| (1..=9_007_199_254_740_991).contains(value))
        };
        details.insert(
            id.into(),
            json!(ArmillaryProtocol::GatewayDiscoveredModel {
                capabilities: tags.into_iter().map(str::to_owned).collect(),
                contextTokens: limit("context_window", "context_window"),
                maxOutputTokens: limit("max_output_token_length", "max_output_tokens"),
            }),
        );
    }
    Ok(
        json!({"driver":"Seed","reachable":true,"capabilitiesVerified":false,"models":models,"modelDetails":details}),
    )
}

#[async_trait]
impl NativeApi for SeedDriver {
    const ID: &'static str = "Seed";
    const FAMILY: &'static str = "seed";
    const PROTOCOL: &'static str = "responses";
    const FORMAT: &'static str = "seed.responses";
    const REFUSALS: &'static [u16] = &[401, 403];
    const IMPLEMENTATION_DIGEST: &'static str =
        "e70622267803ef9590be1b01166478d65961c4483b8582f87aa882d397c8f6a6";
    const MEDIA: &'static [&'static str] = &["imageInput"];

    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn responses(&self) -> &NativeResponses {
        &self.responses
    }

    fn prepare(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
        controls: Option<&ControlValues>,
        tools: &[ToolSpec],
        remaining: u64,
        context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        Responses::prepare(
            self,
            instance,
            binding,
            controls,
            tools,
            remaining,
            context,
            vec![
                FieldConstraint {
                    pointer: "/store",
                    value: json!(false),
                },
                FieldConstraint {
                    pointer: "/include",
                    value: json!(["reasoning.encrypted_content"]),
                },
            ],
        )
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        Responses::validateResponsesHistory(Self::FORMAT, context, messages)
    }
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()> {
        Responses::encode(self, context, messages, request).await
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        Responses::send(
            self,
            context,
            &endpoint(&context.instance.endpoint, "responses"),
            request,
            sink,
        )
        .await
    }
    async fn responseError(&self, response: reqwest::Response) -> Fault {
        rejection(response, "model.http").await
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        let url = endpoint(&instance.endpoint, "models");
        let mut request = self
            .transport
            .clientFor(&url)
            .get(&url)
            .timeout(crate::Transport::PROBE_LIMIT);
        if let Some(key) = self.transport.secret(instance).await? {
            request = request.bearer_auth(key);
        }
        let response = request.send().await.map_err(|e| {
            crate::Transport::requestFailure(
                e,
                "model.unavailable",
                "ModelArk model discovery failed",
            )
        })?;
        if !response.status().is_success() {
            return Err(rejection(response, "model.http").await);
        }
        let bytes = crate::boundedBody(response, MAX_FRAME).await?;
        roster(&serde_json::from_slice(&bytes).map_err(|_| error("Invalid ModelArk catalog JSON"))?)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn discoveryPreservesMetadataAndUnknownModalities() {
        let value = roster(&json!({"object":"list","data":[
            {"id":"dola-seed","domain":"VLM","token_limits":{"context_window":12345},"features":{"tools":{"function_calling":true}}},
            {"id":"future","domain":"Other"}]})).unwrap();
        assert_eq!(value["models"], json!(["dola-seed", "future"]));
        assert_eq!(value["modelDetails"]["dola-seed"]["contextTokens"], 12345);
        assert_eq!(value["modelDetails"]["future"]["capabilities"], json!([]));
        assert_eq!(
            roster(&json!({"object":"list","data":[]})).unwrap()["models"],
            json!([])
        );
        assert!(roster(&json!({"object":"list","data":[{}]})).is_err());
    }
}
