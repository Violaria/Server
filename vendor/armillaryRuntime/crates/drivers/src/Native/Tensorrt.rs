use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryCore::{ModelOutcome, ToolSpec, Native::NativeResponses};
use ArmillaryProtocol::{Message, ModelBinding};
use async_trait::async_trait;
use std::sync::Arc;

/// TensorRT-LLM `trtllm-serve` Chat Completions.
pub struct TensorRtDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
const WIRE: History::ChatWire = History::ChatWire {
    reasoning: "reasoning_content",
    responseReasoning: "reasoning",
    calls: History::CallWire::Identified,
};
fn endpoint(base: &str, path: &str) -> String {
    crate::apiUrl(base, path)
}
#[async_trait]
impl NativeApi for TensorRtDriver {
    const ID: &'static str = "TensorRT-LLM";
    const FAMILY: &'static str = "openaiCompatible";
    const IMPLEMENTATION_DIGEST: &'static str =
        "a79858e9e880893506ecfbce38075a81c10ba601741aa7a619fd5ec46ec9009b";
    const FORMAT: &'static str = "tensorrtLlm.chat";
    const PROTOCOL: &'static str = "chatCompletions";
    /// trtllm-serve publishes no error contract, so no status proves that a
    /// request was not executed.
    const REFUSALS: &'static [u16] = &[];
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
        _context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        let mut recipe = ChatApi::resolved(self, instance, binding, controls, tools)?;
        let parameters = &recipe.parameters;
        for name in ["n", "best_of", "beam_width"] {
            if parameters.get(name).is_some_and(|value| value != 1) {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Multiple candidates or beams require another profile",
                )
                .param("path", name));
            }
        }
        if parameters["chat_template_kwargs"]
            .as_object()
            .is_some_and(|object| object.contains_key("messages") || object.contains_key("tools"))
        {
            return Err(Fault::new(
                "model.parameterOwned",
                "Template arguments cannot replace history or tools",
            ));
        }
        for name in ["prompt_embeds", "multi_modal_data", "mm_processor_kwargs"] {
            if parameters.get(name).is_some_and(|value| !value.is_null()) {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Media input requires an implemented profile",
                )
                .param("path", name));
            }
        }
        let path = if parameters
            .get("max_completion_tokens")
            .is_some_and(|value| !value.is_null())
        {
            "/max_completion_tokens"
        } else {
            "/max_tokens"
        };
        if path == "/max_completion_tokens"
            && parameters.get("max_tokens").is_some_and(|value| {
                !value.is_null()
                    && !value.as_u64().is_some_and(|number| {
                        number > 0 && number <= remaining.min(binding.maxOutputTokens)
                    })
            })
        {
            return Err(Fault::new(
                "model.budgetConflict",
                "Conflicting native output budget",
            ));
        }
        let stream = streamParameter(parameters);
        requestStreamUsage(&mut recipe.parameters);
        recipe.finish(
            json!({"model":binding.providerModel,"messages":[],"tools":History::tools(tools)}),
            &[FieldConstraint {
                pointer: "/stream",
                value: stream,
            }],
            OutputBudget {
                pointer: path,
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
            crate::Usage::chat,
            &WIRE,
            sink,
        )
        .await
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.transport
            .probeModels(instance, &endpoint(&instance.endpoint, "models"))
            .await
    }
}
