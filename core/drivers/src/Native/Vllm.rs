use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryProtocol::{ContextMeasurement, Message, ModelBinding};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{ModelOutcome, Native::NativeResponses, ToolSpec};
use async_trait::async_trait;
use std::sync::Arc;

pub struct VllmDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
pub(super) const Wire: History::ChatWire = History::ChatWire {
    Reasoning: "reasoning",
    ResponseReasoning: "reasoning",
    Calls: History::CallWire::Identified,
};
#[async_trait]
impl NativeApi for VllmDriver {
    fn OutputSchema(&self, Schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![(
            "/response_format",
            json!({"type":"json_schema","json_schema":{"name":"output","schema":Schema}}),
        )])
    }
    const Id: &'static str = "vLLM";
    const Family: &'static str = "OpenAICompatible";
    const ImplementationDigest: &'static str =
        "0b70239fc9791ea3b0b46ed7c9e5908b5fd1044278620d4615ed63d90e12173c";
    const Format: &'static str = "vllm.chat";
    const Protocol: &'static str = "chatCompletions";
    const Meters: &'static [&'static str] = &["Utf8Estimate", "VllmRender"];
    const Media: &'static [&'static str] = &["ImageInput"];
    const Profiles: &'static [&'static str] = &["Candidates"];
    /// vLLM OpenAI-compatible server: its `--api-key` check answers 401 and its
    /// served-model lookup answers 404, both before a request reaches the engine.
    const Refusals: &'static [u16] = &[401, 404];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    /// Tool-choice authority is checked with actual tools at call preflight.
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
        self.ValidateInstance(Instance)?;
        let mut Resolved =
            crate::Recipes::Resolve(&self.Manifest(), Instance, Binding, Controls, |Plan| {
                Plan.Finish(&Default::default(), json!({}), vec![])
            })?;
        RequestStreamUsage(&mut Resolved.Parameters);
        let Candidates = Binding
            .Recipe
            .as_ref()
            .is_some_and(|Recipe| Recipe.Profile == "Candidates");
        let Count = if Candidates {
            Resolved.Parameters["n"]
                .as_u64()
                .filter(|Number| (1..=32).contains(Number))
                .ok_or_else(|| {
                    Fault::New(
                        "Model.Parameter",
                        "Candidates require explicit n within 1..32",
                    )
                })?
        } else {
            1
        };
        if Candidates
            && let Some(ArmillaryProtocol::ModelCandidateSelection::Index(Policy)) = Binding
                .Recipe
                .as_ref()
                .and_then(|Recipe| Recipe.CandidateSelection.as_ref())
            && Policy.Index >= Count
        {
            return Err(Fault::New(
                "Model.SelectionIndex",
                "Selection index exceeds the requested candidate count",
            ));
        }
        let PerSequence = Remaining.min(Binding.MaxOutputTokens) / Count;
        if PerSequence == 0 {
            return Err(Fault::New(
                "Model.BudgetConflict",
                "Candidate count exceeds aggregate output allowance",
            ));
        }
        let Parameters = &Resolved.Parameters;
        if Parameters.get("messages").is_some()
            || Parameters.get("tools").is_some()
            || Parameters.get("model").is_some()
        {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Model, messages and tools belong to the Runtime",
            ));
        }
        if Parameters
            .get("stream")
            .is_some_and(|Value| !Value.is_boolean())
        {
            return Err(Fault::New("Model.Parameter", "stream must be boolean"));
        }
        for Field in ["prompt_embeds", "multi_modal_data", "mm_processor_kwargs"] {
            if Parameters.get(Field).is_some_and(|Value| !Value.is_null()) {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Media input requires an implemented native profile",
                )
                .Param("Path", Field));
            }
        }
        if Parameters["chat_template_kwargs"]
            .as_object()
            .is_some_and(|Object| Object.contains_key("messages") || Object.contains_key("tools"))
        {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Template arguments cannot replace authorized history or tools",
            ));
        }
        if let Some(Choice) = Parameters
            .get("tool_choice")
            .filter(|Value| Value.is_object())
        {
            let Name = Choice["function"]["name"]
                .as_str()
                .ok_or_else(|| Error("Invalid named tool choice"))?;
            if Choice["type"] != "function" || !Tools.iter().any(|Tool| Tool.Name == Name) {
                return Err(Fault::New(
                    "Model.ToolAuthority",
                    "Named tool choice is outside the supplied tools",
                ));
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
            && let Some(Max) = Parameters
                .get("max_tokens")
                .filter(|Value| !Value.is_null())
            && !Max
                .as_u64()
                .is_some_and(|Number| Number > 0 && Number <= PerSequence)
        {
            return Err(Fault::New(
                "Model.BudgetConflict",
                "Conflicting native output budget",
            ));
        }
        let Schema = SchemaConstraints(self, Context)?;
        let Stream = StreamParameter(Parameters);
        let mut Owned = json!({"model":Binding.ProviderModel,"messages":[]});
        // vLLM rejects an explicit empty tool array even for text-only calls.
        if !Tools.is_empty() {
            Owned["tools"] = History::Tools(Tools);
        }
        let mut Constraints = vec![
            FieldConstraint {
                Pointer: "/n",
                Value: json!(Count),
            },
            FieldConstraint {
                Pointer: "/stream",
                Value: Stream,
            },
            FieldConstraint {
                Pointer: "/use_beam_search",
                Value: json!(false),
            },
        ];
        for (Pointer, Value) in &Schema {
            Constraints.push(FieldConstraint {
                Pointer,
                Value: Value.clone(),
            });
        }
        let mut Effective = Resolved.Finish(
            Owned,
            &Constraints,
            OutputBudget {
                Pointer: Path,
                Maximum: Binding.MaxOutputTokens / Count,
                Remaining: Remaining / Count,
            },
        )?;
        if Effective
            .Body
            .get("best_of")
            .is_some_and(|Value| !Value.is_null() && Value != Count)
        {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Best-of sampling requires a different profile",
            ));
        }
        if !Effective.Betas.is_empty() {
            return Err(Fault::New(
                "Model.Parameter",
                "Unexpected beta requirements for vLLM",
            ));
        }
        if Candidates {
            let Single = Output(&Effective);
            Effective.Evidence["OutputBudget"]["Sequence"] = json!(Single);
            Effective.Evidence["OutputBudget"]["Count"] = json!(Count);
            Effective.Evidence["OutputBudget"]["Effective"] = json!(Single * Count);
            Effective.Evidence["OutputBudget"]["Maximum"] = json!(Binding.MaxOutputTokens);
            Effective.Evidence["OutputBudget"]["Remaining"] = json!(Remaining);
        }
        Ok(Effective)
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
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        let Output = SequenceOutput(Request);
        if Context.Instance.Parameters["ContextMeter"] == "Utf8Estimate" {
            return Measured(Request, Estimate(Context, Request, Output)?);
        }
        let Endpoint = crate::ApiUrl(&Context.Instance.Endpoint, "chat/completions/render");
        let Response = super::Request(
            &self.Transport,
            Context,
            &Endpoint,
            Request,
            HeaderWait::Idle,
        )
        .await?;
        let Status = Response.status();
        let Failure = crate::Transport::ResponseFailure(
            &Response,
            Self::Refusals,
            "Model.RenderHttp",
            "Native renderer rejected the request",
        );
        let Raw = Wire::New(Context, Response).Text().await?;
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid render response"))?;
        if !Status.is_success() {
            if Status == reqwest::StatusCode::BAD_REQUEST
                && let Some((Input, Window)) = Overflow(&Value)
            {
                return Measured(
                    Request,
                    ArmillaryServerPorts::Context::Measurement(
                        Context.Binding,
                        "VllmRenderLowerBound",
                        Input,
                        Some(Window),
                        Output,
                    )?,
                );
            }
            return Err(Failure);
        }
        let Tokens = Value["token_ids"]
            .as_array()
            .filter(|Items| !Items.is_empty() && Items.iter().all(|Value| Value.as_u64().is_some()))
            .ok_or_else(|| Error("Renderer omitted valid token IDs"))?;
        let RenderedOutput = Value["sampling_params"]["max_tokens"]
            .as_u64()
            .filter(|Number| *Number > 0)
            .ok_or_else(|| Error("Renderer omitted its output limit"))?;
        // The backend can reserve less output because of its actual window. Never
        // present such a request as fitting the larger configured output reservation.
        let Window = (RenderedOutput < Output).then_some(Tokens.len() as u64 + RenderedOutput);
        Measured(
            Request,
            ArmillaryServerPorts::Context::Measurement(
                Context.Binding,
                "VllmRender",
                Tokens.len() as u64,
                Window,
                Output,
            )?,
        )
    }
    fn SingleMessage(&self, Context: &InferenceContext<'_>) -> Result<()> {
        if Context
            .Binding
            .Recipe
            .as_ref()
            .is_some_and(|Recipe| Recipe.Profile == "Candidates")
        {
            return Err(Fault::New(
                "Model.SelectionRequired",
                "Use the candidate result execution path",
            ));
        }
        Ok(())
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Url = crate::ApiUrl(&Context.Instance.Endpoint, "chat/completions");
        if Request.Evidence["OutputBudget"].get("Count").is_none() {
            return ChatApi::Send(
                self,
                Context,
                &Url,
                &Request,
                crate::Usage::Chat,
                &Wire,
                Sink,
            )
            .await;
        }
        let Response = ChatApi::Dispatch(self, Context, &Url, &Request, Sink).await?;
        let mut Parser = super::VllmCandidates::Candidates::New(
            Context.Binding,
            Request.Body["n"].as_u64().expect("checked count"),
            super::Stream::NamedChoice(&Request.Body),
        );
        if Request.Body["stream"] == true {
            Parser.Read(Context, Response, Sink).await?;
        } else {
            Parser
                .Response(Wire::New(Context, Response).Text().await?, Sink)
                .await?;
        }
        Parser.Finish(Context, &self.Responses).await
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Transport.Probe(Instance).await
    }
}
/// Output tokens one sequence may produce: the per-sequence budget of a
/// request that samples several candidates, else the whole output budget.
fn SequenceOutput(Request: &EffectiveRequest) -> u64 {
    Request.Evidence["OutputBudget"]["Sequence"]
        .as_u64()
        .unwrap_or_else(|| Output(Request))
}
fn Measured(Request: &EffectiveRequest, Value: ContextMeasurement) -> Result<ContextMeasurement> {
    if Request.Evidence["OutputBudget"].get("Count").is_some() {
        ArmillaryServerPorts::Context::Sequences(Value, SequenceOutput(Request), Output(Request))
    } else {
        Ok(Value)
    }
}

/// vLLM 0.32 TokenizeParams intentionally bounds tokenization to window+1.
/// Accept only its exact overflow grammar, label the count as a lower bound,
/// and keep other backend errors out of the automatic-compaction path.
fn Overflow(Value: &Value) -> Option<(u64, u64)> {
    let Error = &Value["error"];
    if ![Some("input_tokens"), Some("input_text")].contains(&Error["param"].as_str()) {
        return None;
    }
    let Message = Error["message"].as_str()?;
    let Rest = Message.strip_prefix("This model's maximum context length is ")?;
    let (Window, Rest) = Rest.split_once(" tokens. However, your prompt contains ")?;
    let Window: u64 = Window.parse().ok()?;
    if Window == 0 || Window > 9_007_199_254_740_000 {
        return None;
    }
    if Error["param"] == "input_tokens" {
        // vLLM words the lower bound with an optional `at least`.
        let Rest = Rest.strip_prefix("at least ").unwrap_or(Rest);
        let (Count, Suffix) = Rest.split_once(
            " input tokens, which exceeds this limit even without any output tokens. ",
        )?;
        if Suffix != "Please reduce the length of the input prompt." {
            return None;
        }
        let Count: u64 = Count.parse().ok()?;
        if Count <= Window || Count > ArmillaryServerPorts::Limits::ExactInteger {
            return None;
        }
        Some((Count, Window))
    } else {
        let (Count, Rest) = Rest.split_once(" characters (more than ")?;
        Count.parse::<u64>().ok()?;
        let (Bound, Rest) = Rest.split_once(" characters, which is the upper bound for ")?;
        Bound.parse::<u64>().ok()?;
        let Tokens = Rest
            .strip_suffix(" input tokens). Please reduce the length of the input prompt.")?
            .parse::<u64>()
            .ok()?;
        (Tokens == Window).then_some((Window + 1, Window))
    }
}
