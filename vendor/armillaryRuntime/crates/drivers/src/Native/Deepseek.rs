use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryCore::{ModelOutcome, ToolSpec, Native::NativeResponses};
use ArmillaryProtocol::{Message, ModelBinding};
use async_trait::async_trait;
use std::sync::Arc;

/// DeepSeek Chat Completions: reasoning returns as `reasoning_content`.
pub struct DeepSeekDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
const WIRE: History::ChatWire = History::ChatWire {
    reasoning: "reasoning_content",
    responseReasoning: "reasoning",
    calls: History::CallWire::Identified,
};
fn endpoint(base: &str, path: &str) -> String {
    format!("{}/{}", base.trim_end_matches('/'), path)
}
/// The media a model list entry reports in `input_modalities`. An image it
/// leaves out is unsupported; files and audio are only ever reported present.
pub(super) fn modelCapabilities(model: &Value) -> Option<Value> {
    let inputs: Vec<&str> = model["input_modalities"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let mut media = json!({"imageInput": inputs.contains(&"image")});
    if inputs.contains(&"file") {
        media["documentInput"] = json!(true);
    }
    if inputs.contains(&"audio") {
        media["audioInput"] = json!(true);
    }
    Some(json!({"nativeTools":{},"media":media}))
}
/// The grant name of a DeepSeek web tool, which is its type.
fn webTool(tool: &Value) -> Option<String> {
    let kind = tool["type"].as_str()?;
    (ProviderTools::known("DeepSeek", kind)
        && tool.as_object().is_some_and(|fields| fields.len() == 1))
    .then(|| kind.to_owned())
}
#[async_trait]
impl NativeApi for DeepSeekDriver {
    const ID: &'static str = "DeepSeek";
    const FAMILY: &'static str = "deepseek";
    /// The disk cache usually lasts hours.
    const PROMPT_CACHE_SECONDS: Option<u64> = Some(3600);
    const IMPLEMENTATION_DIGEST: &'static str =
        "bda14ce8edb89547c5e3e3c588149a4e377957e012f7faf1b14f922515b1812a";
    const FORMAT: &'static str = "deepseek.chat";
    const PROTOCOL: &'static str = "chatCompletions";
    /// DeepSeek API "Error Codes" page: 401 authentication fails, 402
    /// insufficient balance and 429 rate limit reached. Each rejects the
    /// request before inference.
    const REFUSALS: &'static [u16] = &[401, 402, 429];
    const MEDIA: &'static [&'static str] = &["imageInput"];
    const PROFILES: &'static [&'static str] = &[HostedTools::PROFILE];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn responses(&self) -> &NativeResponses {
        &self.responses
    }
    fn namedTools(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        ChatApi::namedTools(self, instance, binding)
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
        let (mut recipe, hosted) = ChatApi::resolvedHosted(
            self,
            instance,
            binding,
            controls,
            tools,
            Some((context, webTool)),
        )?;
        // Keep thinking/reasoning_effort, sampling (including provider-ignored
        // settings), response_format and future fields exactly as configured.
        if recipe.parameters.get("n").is_some_and(|value| value != 1) {
            return Err(Fault::new(
                "model.profileUnsupported",
                "Multiple candidates require another profile",
            ));
        }
        let stream = streamParameter(&recipe.parameters);
        requestStreamUsage(&mut recipe.parameters);
        recipe.finish(
            {
                let mut definitions = History::tools(tools);
                definitions
                    .as_array_mut()
                    .expect("tool array")
                    .extend(hosted);
                json!({"model":binding.providerModel,"messages":[],"tools":definitions})
            },
            &[FieldConstraint {
                pointer: "/stream",
                value: stream,
            }],
            OutputBudget {
                pointer: "/max_tokens",
                maximum: binding.maxOutputTokens,
                remaining,
            },
        )
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        History::validate(context, messages, Self::FORMAT, &WIRE)
    }
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()> {
        ChatApi::encode(self, context, messages, &WIRE, request).await
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let url = endpoint(&context.instance.endpoint, "chat/completions");
        ChatApi::send(
            self,
            context,
            &url,
            &request,
            crate::Usage::deepseek,
            &WIRE,
            sink,
        )
        .await
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.transport
            .probeModelsWith(
                instance,
                &endpoint(&instance.endpoint, "models"),
                modelCapabilities,
            )
            .await
    }
}
