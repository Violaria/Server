use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryProtocol::{Message, ModelBinding};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{ModelOutcome, Native::NativeResponses, ToolSpec};
use async_trait::async_trait;
use std::sync::Arc;

/// TensorRT-LLM `trtllm-serve` Chat Completions.
pub struct TensorRtDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
const Wire: History::ChatWire = History::ChatWire {
    Reasoning: "reasoning_content",
    ResponseReasoning: "reasoning",
    Calls: History::CallWire::Identified,
};
fn Endpoint(Base: &str, Path: &str) -> String {
    crate::ApiUrl(Base, Path)
}
#[async_trait]
impl NativeApi for TensorRtDriver {
    const Id: &'static str = "TensorRT-LLM";
    const Family: &'static str = "OpenAICompatible";
    const ImplementationDigest: &'static str =
        "a79858e9e880893506ecfbce38075a81c10ba601741aa7a619fd5ec46ec9009b";
    const Format: &'static str = "tensorrtLlm.chat";
    const Protocol: &'static str = "chatCompletions";
    /// trtllm-serve publishes no error contract, so no status proves that a
    /// request was not executed.
    const Refusals: &'static [u16] = &[];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    fn NamedTools(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        ChatApi::NamedTools(self, Instance, Binding)
    }
    fn Prepare(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        _Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        let mut Recipe = ChatApi::Resolved(self, Instance, Binding, Controls, Tools)?;
        let Parameters = &Recipe.Parameters;
        for Name in ["n", "best_of", "beam_width"] {
            if Parameters.get(Name).is_some_and(|Value| Value != 1) {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Multiple candidates or beams require another profile",
                )
                .Param("Path", Name));
            }
        }
        if Parameters["chat_template_kwargs"]
            .as_object()
            .is_some_and(|Object| Object.contains_key("messages") || Object.contains_key("tools"))
        {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Template arguments cannot replace history or tools",
            ));
        }
        for Name in ["prompt_embeds", "multi_modal_data", "mm_processor_kwargs"] {
            if Parameters.get(Name).is_some_and(|Value| !Value.is_null()) {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Media input requires an implemented profile",
                )
                .Param("Path", Name));
            }
        }
        let Path = if Parameters
            .get("max_completion_tokens")
            .is_some_and(|Value| !Value.is_null())
        {
            "/max_completion_tokens"
        } else {
            "/max_tokens"
        };
        if Path == "/max_completion_tokens"
            && Parameters.get("max_tokens").is_some_and(|Value| {
                !Value.is_null()
                    && !Value.as_u64().is_some_and(|Number| {
                        Number > 0 && Number <= Remaining.min(Binding.MaxOutputTokens)
                    })
            })
        {
            return Err(Fault::New(
                "Model.BudgetConflict",
                "Conflicting native output budget",
            ));
        }
        let Stream = StreamParameter(Parameters);
        RequestStreamUsage(&mut Recipe.Parameters);
        Recipe.Finish(
            json!({"model":Binding.ProviderModel,"messages":[],"tools":History::Tools(Tools)}),
            &[FieldConstraint {
                Pointer: "/stream",
                Value: Stream,
            }],
            OutputBudget {
                Pointer: Path,
                Maximum: Binding.MaxOutputTokens,
                Remaining,
            },
        )
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        History::Validate(Context, Messages, Self::Format, &Wire)
    }
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()> {
        ChatApi::Encode(self, Context, Messages, &Wire, Request).await
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Url = Endpoint(&Context.Instance.Endpoint, "chat/completions");
        ChatApi::Send(
            self,
            Context,
            &Url,
            &Request,
            crate::Usage::Chat,
            &Wire,
            Sink,
        )
        .await
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Transport
            .ProbeModels(Instance, &Endpoint(&Instance.Endpoint, "models"))
            .await
    }
}
