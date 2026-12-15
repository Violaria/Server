//! Provider-specific Responses controls, consent, routing and catalog.
use super::*;
use crate::Recipes::FieldConstraint;
use ArmillaryProtocol::{GatewayDiscoveredModel, Message, ModelBinding};
use ArmillaryServerPorts::{
    ModelControls::ControlValues, ModelOutcome, Native::NativeResponses, ToolSpec,
};
use async_trait::async_trait;
use std::sync::Arc;

#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum ResponsesDialect {
    #[default]
    OpenAI,
    Seed,
    Grok,
    Meta,
}
impl ResponsesDialect {
    pub(super) fn For(Id: &str) -> Self {
        match Id {
            "Grok" => Self::Grok,
            "Meta" => Self::Meta,
            "Seed" => Self::Seed,
            _ => Self::OpenAI,
        }
    }
    pub(super) fn Usage(self, Response: &Value) -> ArmillaryProtocol::GatewayUsage {
        match self {
            Self::Grok => crate::Usage::Grok(Response),
            Self::Meta => crate::Usage::Meta(Response),
            _ => crate::Usage::ResponsesWithTools(Response),
        }
    }
}

pub struct Platform<const IsGrok: bool> {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
pub type GrokDriver = Platform<true>;
pub type MetaDriver = Platform<false>;

fn Us(I: &BackendInstance) -> bool {
    I.Parameters["Region"] == "us"
}
fn Allowed(I: &BackendInstance, Model: &str) -> bool {
    match I.Driver.as_str() {
        "Meta" => {
            !Model.to_ascii_lowercase().contains("contributor")
                || I.Parameters["Contributor"] == true
        }
        "Grok" => !Us(I) || matches!(Model, "grok-4.7" | "grok-4.6"),
        _ => false,
    }
}
fn Base(I: &BackendInstance) -> Result<String> {
    let Url = reqwest::Url::parse(&I.Endpoint).map_err(|_| Error("Invalid Responses endpoint"))?;
    if I.Driver == "Grok" {
        if Url.host_str() == Some("us.api.x.ai") && !Us(I) {
            return Err(Error("US endpoint requires the US region"));
        }
        if Us(I) && Url.host_str() == Some("api.x.ai") {
            let mut Url = Url;
            Url.set_host(Some("us.api.x.ai"))
                .map_err(|_| Error("Invalid US endpoint"))?;
            return Ok(Url.to_string());
        }
    }
    Ok(I.Endpoint.clone())
}
fn Effort(Model: &str, Effort: &str) -> bool {
    match Model {
        "grok-4.3" => matches!(Effort, "none" | "low" | "medium"),
        "grok-4.5" => matches!(Effort, "low" | "medium" | "high"),
        "grok-4.6" | "grok-4.7" => matches!(Effort, "low" | "medium" | "high" | "xhigh"),
        _ if Model.starts_with("muse-") => {
            matches!(Effort, "minimal" | "low" | "medium" | "high" | "xhigh")
                || Effort == "max"
                    && matches!(
                        Model,
                        "muse-wonder-1.0" | "muse-spark-1.3" | "muse-ember-1.0" | "muse-ember-1.1"
                    )
        }
        _ => false,
    }
}
pub(super) fn Controls(Driver: &str, Model: &str, P: &mut Value) -> Result<()> {
    if !matches!(Driver, "Grok" | "Meta") {
        return Ok(());
    }
    if let Some(Value) = P.pointer("/reasoning/effort")
        && !Value.as_str().is_some_and(|Choice| Effort(Model, Choice))
    {
        return Err(Fault::New(
            "Model.Parameter",
            "Unsupported reasoning effort for the selected model",
        ));
    }
    for Key in [
        "frequency_penalty",
        "presence_penalty",
        "logprobs",
        "top_logprobs",
        "stop",
        "compact_threshold",
        "context_management",
    ] {
        if P.get(Key).is_some() {
            return Err(
                Fault::New("Model.Parameter", "Unsupported Responses field").Param("Path", Key)
            );
        }
    }
    if Driver == "Grok" {
        for (Key, Max, Cap) in [("temperature", 2.0, 1.0), ("top_p", 1.0, 0.95)] {
            if let Some(V) = P.get_mut(Key) {
                let N = V
                    .as_f64()
                    .filter(|N| *N >= 0. && *N <= Max && (Key != "top_p" || *N > 0.))
                    .ok_or_else(|| Error("Invalid sampling parameter"))?;
                if N > Cap {
                    *V = json!(Cap)
                }
            }
        }
    }
    Ok(())
}

fn Roster(I: &BackendInstance, mut Response: Value) -> Result<Value> {
    let Book = ArmillaryServerPorts::Gateway::PriceBook::Read(&I.Driver)?;
    let List = Response["Models"]
        .as_array_mut()
        .ok_or_else(|| Error("Missing model list"))?;
    List.retain(|M| M.as_str().is_some_and(|Id| Allowed(I, Id)));
    let mut Details = serde_json::Map::new();
    for M in List {
        let Id = M.as_str().ok_or_else(|| Error("Invalid model ID"))?;
        if !Book.Models.iter().any(|Row| Row.Model == Id) {
            continue;
        }
        let mut Tags = vec!["Chat", "Tools", "Reasoning", "ImageInput"];
        let Window = if I.Driver == "Meta" {
            Tags.push("DocumentInput");
            1048576
        } else if Id == "grok-4.3" {
            1000000
        } else {
            500000
        };
        Details.insert(
            Id.into(),
            json!(GatewayDiscoveredModel {
                Tensor: None,
                Contract: None,
                Capabilities: Tags.into_iter().map(str::to_owned).collect(),
                ContextTokens: Some(Window),
                MaxOutputTokens: None
            }),
        );
    }
    Response["ModelDetails"] = Value::Object(Details);
    Ok(Response)
}

#[async_trait]
impl<const IsGrok: bool> NativeApi for Platform<IsGrok> {
    const Id: &'static str = if IsGrok { "Grok" } else { "Meta" };
    const Family: &'static str = Self::Id;
    const Protocol: &'static str = "responses";
    const Format: &'static str = if IsGrok {
        "grok.responses"
    } else {
        "meta.responses"
    };
    const ImplementationDigest: &'static str = if IsGrok {
        "8c2c2143e5a72e1efaeef5e787d47ae0fcad550ceb1c6f8477cbd38a5b2c306d"
    } else {
        "e27800a6369a991bfc002a7b13fbbb924fc6e7e0cdb8b7f616d7c8d1001c4f99"
    };
    const Refusals: &'static [u16] = &[401, 403, 429];
    const Profiles: &'static [&'static str] = &["NativeTools"];
    const Media: &'static [&'static str] = if IsGrok {
        &["ImageInput"]
    } else {
        &["ImageInput", "DocumentInput"]
    };
    const Meters: &'static [&'static str] = if IsGrok {
        &["Utf8Estimate"]
    } else {
        &["Utf8Estimate", "ProviderCount"]
    };
    const Choices: &'static [Choice] = if IsGrok {
        &[Choice {
            Name: "Region",
            Values: &["global", "us"],
            Default: Some("global"),
        }]
    } else {
        &[]
    };
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    fn Manifest(&self) -> DriverManifest {
        let mut M = Manifest(
            Self::Id,
            Self::Family,
            Self::Protocol,
            Self::Version,
            Self::Meters,
            Self::Profiles,
            Self::Media,
        );
        DeclareChoices(&mut M, Self::Choices);
        if !IsGrok && let Some(S) = M.InstanceParametersSchema.as_mut() {
            S["properties"]["Contributor"] = json!({"type":"boolean","default":false});
        }
        M
    }
    fn ValidateInstance(&self, I: &BackendInstance) -> Result<()> {
        Base(I)?;
        let mut Clean = WithoutChoices(I, Self::Choices)?;
        if !IsGrok
            && let Some(V) = Clean
                .Parameters
                .as_object_mut()
                .and_then(|P| P.remove("Contributor"))
            && !V.is_boolean()
        {
            return Err(Error("Contributor consent must be boolean"));
        }
        ValidateInstance(&self.Transport, &Clean, Self::Id, Self::Meters)
    }
    fn Prepare(
        &self,
        I: &BackendInstance,
        B: &ModelBinding,
        C: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        if !Allowed(I, &B.ProviderModel) {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Model requires another region or explicit contributor consent",
            ));
        }
        let mut Constraints = vec![FieldConstraint {
            Pointer: "/store",
            Value: json!(false),
        }];
        if !IsGrok {
            Constraints.push(FieldConstraint {
                Pointer: "/include",
                Value: json!(["reasoning.encrypted_content"]),
            });
        }
        Responses::Prepare(
            self,
            I,
            B,
            C,
            Tools,
            Remaining,
            Responses::Options {
                Context,
                Constraints,
            },
        )
    }
    fn ValidateHistory(&self, C: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        Responses::ValidateResponsesHistory(Self::Format, C, Messages)
    }
    async fn Encode(
        &self,
        C: &InferenceContext<'_>,
        Messages: &[Message],
        R: &mut EffectiveRequest,
    ) -> Result<()> {
        Responses::Encode(self, C, Messages, R).await?;
        if !IsGrok {
            for Item in R.Body["input"].as_array_mut().into_iter().flatten() {
                if Item["type"] == "reasoning" && Item.get("summary").is_none() {
                    Item["summary"] = json!([]);
                }
            }
        }
        Ok(())
    }
    async fn Measure(
        &self,
        C: &InferenceContext<'_>,
        R: &EffectiveRequest,
    ) -> Result<ArmillaryProtocol::ContextMeasurement> {
        if IsGrok || C.Instance.Parameters["ContextMeter"] != "ProviderCount" {
            return Estimate(C, R, Output(R));
        }
        let Body = Fields(
            &R.Body,
            &[
                "model",
                "input",
                "tools",
                "tool_choice",
                "reasoning",
                "text",
            ],
        );
        let Url = crate::ApiUrl(&C.Instance.Endpoint, "responses/input_tokens");
        let Count = ProviderCount(
            &self.Transport,
            C,
            &Url,
            R,
            Value::Object(Body),
            None,
            "/input_tokens",
        )
        .await;
        Counted(C, R, Count)
    }
    async fn Send(
        &self,
        C: &InferenceContext<'_>,
        R: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        Responses::Send(
            self,
            C,
            &crate::ApiUrl(&Base(C.Instance)?, "responses"),
            R,
            Sink,
        )
        .await
    }
    async fn Probe(&self, I: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(I)?;
        let Url = crate::ApiUrl(&Base(I)?, "models");
        Roster(I, self.Transport.ProbeModels(I, &Url).await?)
    }
}
