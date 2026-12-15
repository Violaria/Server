//! BytePlus ModelArk's stateless Responses API and regional model catalog.
use super::*;
use crate::Recipes::FieldConstraint;
use ArmillaryProtocol::{Message, ModelBinding};
use ArmillaryServerPorts::{
    ModelControls::ControlValues, ModelOutcome, Native::NativeResponses, ToolSpec,
};
use async_trait::async_trait;
use std::{collections::BTreeSet, sync::Arc};

pub struct SeedDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}

pub(crate) fn Endpoint(Base: &str, Resource: &str) -> String {
    format!("{}/{}", Base.trim_end_matches('/'), Resource)
}

/// Keep the operator-actionable provider code without retaining account IDs or echoed inputs.
pub(crate) async fn Rejection(Response: reqwest::Response, Code: &str) -> Fault {
    let Status = Response.status().as_u16();
    let mut Fault = crate::Transport::ResponseFailure(
        &Response,
        &[401, 403],
        Code,
        "BytePlus ModelArk rejected the request",
    );
    if let Ok(Bytes) = crate::BoundedBody(Response, 64 * 1024).await
        && let Ok(Body) = serde_json::from_slice::<Value>(&Bytes)
        && let Some(Reason) = Body["error"]["code"].as_str().filter(|S| {
            !S.is_empty()
                && S.len() <= 96
                && S.bytes()
                    .all(|B| B.is_ascii_alphanumeric() || matches!(B, b'_' | b'.' | b'-'))
        })
    {
        if Status == 404 && Reason == "ModelNotOpen" {
            Fault.Message = "Activate the selected model in this region's ModelArk console".into();
            if let Some(Evidence) = Fault.Inference.as_mut() {
                Evidence.Kind =
                    ArmillaryServerPorts::Gateway::Health::FailureKind::RejectedBeforeExecution;
            }
        }
        Fault = Fault.Param("ProviderCode", Reason.to_owned());
    }
    Fault
}
pub(crate) fn Seedream(Model: &str) -> bool {
    Model.starts_with("dola-seedream-5-5-")
}
pub(crate) fn Seedance(Model: &str) -> bool {
    Model.starts_with("dreamina-seedance-2-5-")
}

fn Roster(Body: &Value) -> Result<Value> {
    let Entries = Body["data"]
        .as_array()
        .filter(|_| Body["object"] == "list")
        .ok_or_else(|| Error("ModelArk returned an invalid model list"))?;
    let mut Models = Vec::new();
    let mut Details = serde_json::Map::new();
    let mut Seen = BTreeSet::new();
    for Entry in Entries {
        let Id = Entry["id"]
            .as_str()
            .filter(|Id| !Id.is_empty() && Id.len() <= 256 && Seen.insert(*Id))
            .ok_or_else(|| Error("ModelArk returned an invalid or duplicate model ID"))?;
        let mut Tags = Vec::new();
        match Entry["domain"].as_str() {
            Some("LLM" | "VLM")
                if Id.starts_with("dola-seed-2-1-turbo-")
                    && Entry["api_supported"]["responses"] == true =>
            {
                Tags.push("Chat");
                if Entry.pointer("/features/tools/function_calling") == Some(&Value::Bool(true)) {
                    Tags.push("Tools");
                }
                if Entry
                    .pointer("/features/thinking/types")
                    .and_then(Value::as_array)
                    .is_some_and(|Types| Types.iter().any(|T| T == "enabled"))
                    || Entry
                        .pointer("/features/thinking/type")
                        .and_then(Value::as_str)
                        == Some("enabled")
                {
                    Tags.push("Reasoning");
                }
                if Entry
                    .pointer("/modalities/input_modalities")
                    .and_then(Value::as_array)
                    .is_some_and(|List| List.iter().any(|Value| Value == "image"))
                {
                    Tags.push("ImageInput");
                }
            }
            Some("ImageGeneration")
                if Seedream(Id)
                    && Entry["api_supported"]
                        .get("images/generations")
                        .is_some_and(|V| V == true) =>
            {
                Tags.push("Image.Generate")
            }
            Some("VideoGeneration")
                if Seedance(Id)
                    && Entry["api_supported"]
                        .get("contents/generations")
                        .is_some_and(|V| V == true) =>
            {
                Tags.push("Video.Generate")
            }
            _ => {}
        }
        Models.push(Id);
        let Limits = &Entry["token_limits"];
        let Limit = |Name: &str, Fallback: &str| {
            (match Limits.get(Name) {
                Some(Explicit) => Explicit,
                // Use the catalog entry for an unspecified limit.
                None => &Entry[Fallback],
            })
            .as_u64()
            .filter(|Value| (1..=9_007_199_254_740_991).contains(Value))
        };
        Details.insert(
            Id.into(),
            json!(ArmillaryProtocol::GatewayDiscoveredModel {
                Tensor: None,
                Contract: None,
                Capabilities: Tags.into_iter().map(str::to_owned).collect(),
                ContextTokens: Limit("context_window", "context_window"),
                MaxOutputTokens: Limit("max_output_token_length", "max_output_tokens"),
            }),
        );
    }
    Ok(
        json!({"Driver":"Seed","Reachable":true,"CapabilitiesVerified":false,"Models":Models,"ModelDetails":Details}),
    )
}

#[async_trait]
impl NativeApi for SeedDriver {
    const Id: &'static str = "Seed";
    const Family: &'static str = "Seed";
    const Protocol: &'static str = "responses";
    const Format: &'static str = "seed.responses";
    const Refusals: &'static [u16] = &[401, 403];
    const ImplementationDigest: &'static str =
        "e70622267803ef9590be1b01166478d65961c4483b8582f87aa882d397c8f6a6";
    const Media: &'static [&'static str] = &["ImageInput"];
    // ModelArk publishes no Responses prompt cache key or retention.
    const PromptCacheKey: bool = false;

    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }

    fn Prepare(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        Responses::Prepare(
            self,
            Instance,
            Binding,
            Controls,
            Tools,
            Remaining,
            Responses::Options {
                Context,
                Constraints: vec![
                    FieldConstraint {
                        Pointer: "/store",
                        Value: json!(false),
                    },
                    FieldConstraint {
                        Pointer: "/include",
                        Value: json!(["reasoning.encrypted_content"]),
                    },
                ],
            },
        )
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        Responses::ValidateResponsesHistory(Self::Format, Context, Messages)
    }
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()> {
        Responses::Encode(self, Context, Messages, Request).await
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        Responses::Send(
            self,
            Context,
            &Endpoint(&Context.Instance.Endpoint, "responses"),
            Request,
            Sink,
        )
        .await
    }
    async fn ResponseError(&self, Response: reqwest::Response) -> Fault {
        Rejection(Response, "Model.Http").await
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Url = Endpoint(&Instance.Endpoint, "models");
        let mut Request = self
            .Transport
            .ClientFor(&Url)
            .get(&Url)
            .timeout(crate::Transport::ProbeLimit);
        if let Some(Key) = self.Transport.Secret(Instance).await? {
            Request = Request.bearer_auth(Key);
        }
        let Response = Request.send().await.map_err(|E| {
            crate::Transport::RequestFailure(
                E,
                "Model.Unavailable",
                "ModelArk model discovery failed",
            )
        })?;
        if !Response.status().is_success() {
            return Err(Rejection(Response, "Model.Http").await);
        }
        let Bytes = crate::BoundedBody(Response, MaxFrame).await?;
        Roster(&serde_json::from_slice(&Bytes).map_err(|_| Error("Invalid ModelArk catalog JSON"))?)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn DiscoveryPreservesMetadataAndUnknownModalities() {
        let Value = Roster(&json!({"object":"list","data":[
            {"id":"dola-seed","domain":"VLM","token_limits":{"context_window":12345},"features":{"tools":{"function_calling":true}}},
            {"id":"future","domain":"Other"}]})).unwrap();
        assert_eq!(Value["Models"], json!(["dola-seed", "future"]));
        assert_eq!(Value["ModelDetails"]["dola-seed"]["ContextTokens"], 12345);
        assert_eq!(Value["ModelDetails"]["future"]["Capabilities"], json!([]));
        assert_eq!(
            Roster(&json!({"object":"list","data":[]})).unwrap()["Models"],
            json!([])
        );
        assert!(Roster(&json!({"object":"list","data":[{}]})).is_err());
    }
}
