use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryProtocol::{Message, ModelBinding};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{ModelOutcome, Native::NativeResponses, ToolSpec};
use async_trait::async_trait;
use std::sync::Arc;

/// DeepSeek Chat Completions: reasoning returns as `reasoning_content`.
pub struct DeepSeekDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
const Wire: History::ChatWire = History::ChatWire {
    Reasoning: "reasoning_content",
    ResponseReasoning: "reasoning",
    Calls: History::CallWire::Identified,
};
fn Endpoint(Base: &str, Path: &str) -> String {
    format!("{}/{}", Base.trim_end_matches('/'), Path)
}
/// The media a model list entry reports in `input_modalities`. An image it
/// leaves out is unsupported; files and audio are only ever reported present.
pub(super) fn ModelCapabilities(Model: &Value) -> Option<Value> {
    let Inputs: Vec<&str> = Model["input_modalities"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let mut Media = json!({"ImageInput": Inputs.contains(&"image")});
    if Inputs.contains(&"file") {
        Media["DocumentInput"] = json!(true);
    }
    if Inputs.contains(&"audio") {
        Media["AudioInput"] = json!(true);
    }
    Some(json!({"NativeTools":{},"Media":Media}))
}
/// The grant name of a DeepSeek web tool, which is its type.
fn WebTool(Tool: &Value) -> Option<String> {
    let Kind = Tool["type"].as_str()?;
    (ProviderTools::Known("DeepSeek", Kind)
        && Tool.as_object().is_some_and(|Fields| Fields.len() == 1))
    .then(|| Kind.to_owned())
}
#[async_trait]
impl NativeApi for DeepSeekDriver {
    const Id: &'static str = "DeepSeek";
    const Family: &'static str = "DeepSeek";
    /// The disk cache usually lasts hours.
    const PromptCacheSeconds: Option<u64> = Some(3600);
    const ImplementationDigest: &'static str =
        "bda14ce8edb89547c5e3e3c588149a4e377957e012f7faf1b14f922515b1812a";
    const Format: &'static str = "deepseek.chat";
    const Protocol: &'static str = "chatCompletions";
    /// DeepSeek API "Error Codes" page: 401 authentication fails, 402
    /// insufficient balance and 429 rate limit reached. Each rejects the
    /// request before inference.
    const Refusals: &'static [u16] = &[401, 402, 429];
    const Media: &'static [&'static str] = &["ImageInput"];
    const Profiles: &'static [&'static str] = &[HostedTools::Profile];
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
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        let (mut Recipe, Hosted) = ChatApi::ResolvedHosted(
            self,
            Instance,
            Binding,
            Controls,
            Tools,
            Some((Context, WebTool)),
        )?;
        // Keep thinking/reasoning_effort, sampling (including provider-ignored
        // settings), response_format and future fields exactly as configured.
        if Recipe.Parameters.get("n").is_some_and(|Value| Value != 1) {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Multiple candidates require another profile",
            ));
        }
        let Stream = StreamParameter(&Recipe.Parameters);
        RequestStreamUsage(&mut Recipe.Parameters);
        Recipe.Finish(
            {
                let mut Definitions = History::Tools(Tools);
                Definitions
                    .as_array_mut()
                    .expect("tool array")
                    .extend(Hosted);
                json!({"model":Binding.ProviderModel,"messages":[],"tools":Definitions})
            },
            &[FieldConstraint {
                Pointer: "/stream",
                Value: Stream,
            }],
            OutputBudget {
                Pointer: "/max_tokens",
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
            crate::Usage::Deepseek,
            &Wire,
            Sink,
        )
        .await
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Transport
            .ProbeModelsWith(
                Instance,
                &Endpoint(&Instance.Endpoint, "models"),
                ModelCapabilities,
            )
            .await
    }
}
