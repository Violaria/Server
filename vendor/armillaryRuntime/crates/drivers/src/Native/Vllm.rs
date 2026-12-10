use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryCore::{ModelOutcome, ToolSpec, Native::NativeResponses};
use ArmillaryProtocol::{ContextMeasurement, Message, ModelBinding};
use async_trait::async_trait;
use std::sync::Arc;

pub struct VllmDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
pub(super) const WIRE: History::ChatWire = History::ChatWire {
    reasoning: "reasoning",
    responseReasoning: "reasoning",
    calls: History::CallWire::Identified,
};
#[async_trait]
impl NativeApi for VllmDriver {
    fn outputSchema(&self, schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![(
            "/response_format",
            json!({"type":"json_schema","json_schema":{"name":"output","schema":schema}}),
        )])
    }
    const ID: &'static str = "vLLM";
    const FAMILY: &'static str = "openaiCompatible";
    const IMPLEMENTATION_DIGEST: &'static str =
        "0b70239fc9791ea3b0b46ed7c9e5908b5fd1044278620d4615ed63d90e12173c";
    const FORMAT: &'static str = "vllm.chat";
    const PROTOCOL: &'static str = "chatCompletions";
    const METERS: &'static [&'static str] = &["utf8Estimate", "vllmRender"];
    const MEDIA: &'static [&'static str] = &["imageInput"];
    const PROFILES: &'static [&'static str] = &["candidates"];
    /// vLLM OpenAI-compatible server: its `--api-key` check answers 401 and its
    /// served-model lookup answers 404, both before a request reaches the engine.
    const REFUSALS: &'static [u16] = &[401, 404];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn responses(&self) -> &NativeResponses {
        &self.responses
    }
    /// Tool-choice authority is checked with actual tools at call preflight.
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
        self.validateInstance(instance)?;
        let mut resolved =
            crate::Recipes::resolve(&self.manifest(), instance, binding, controls, |plan| {
                plan.finish(&Default::default(), json!({}), vec![])
            })?;
        requestStreamUsage(&mut resolved.parameters);
        let candidates = binding
            .recipe
            .as_ref()
            .is_some_and(|recipe| recipe.profile == "candidates");
        let count = if candidates {
            resolved.parameters["n"]
                .as_u64()
                .filter(|number| (1..=32).contains(number))
                .ok_or_else(|| {
                    Fault::new(
                        "model.parameter",
                        "Candidates require explicit n within 1..32",
                    )
                })?
        } else {
            1
        };
        if candidates
            && let Some(ArmillaryProtocol::ModelCandidateSelection::Index(policy)) = binding
                .recipe
                .as_ref()
                .and_then(|recipe| recipe.candidateSelection.as_ref())
            && policy.index >= count
        {
            return Err(Fault::new(
                "model.selectionIndex",
                "Selection index exceeds the requested candidate count",
            ));
        }
        let perSequence = remaining.min(binding.maxOutputTokens) / count;
        if perSequence == 0 {
            return Err(Fault::new(
                "model.budgetConflict",
                "Candidate count exceeds aggregate output allowance",
            ));
        }
        let parameters = &resolved.parameters;
        if parameters.get("messages").is_some()
            || parameters.get("tools").is_some()
            || parameters.get("model").is_some()
        {
            return Err(Fault::new(
                "model.parameterOwned",
                "Model, messages and tools belong to the Runtime",
            ));
        }
        if parameters
            .get("stream")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(Fault::new("model.parameter", "stream must be boolean"));
        }
        for field in ["prompt_embeds", "multi_modal_data", "mm_processor_kwargs"] {
            if parameters.get(field).is_some_and(|value| !value.is_null()) {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Media input requires an implemented native profile",
                )
                .param("path", field));
            }
        }
        if parameters["chat_template_kwargs"]
            .as_object()
            .is_some_and(|object| object.contains_key("messages") || object.contains_key("tools"))
        {
            return Err(Fault::new(
                "model.parameterOwned",
                "Template arguments cannot replace authorized history or tools",
            ));
        }
        if let Some(choice) = parameters
            .get("tool_choice")
            .filter(|value| value.is_object())
        {
            let name = choice["function"]["name"]
                .as_str()
                .ok_or_else(|| error("Invalid named tool choice"))?;
            if choice["type"] != "function" || !tools.iter().any(|tool| tool.name == name) {
                return Err(Fault::new(
                    "model.toolAuthority",
                    "Named tool choice is outside the supplied tools",
                ));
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
            && let Some(max) = parameters
                .get("max_tokens")
                .filter(|value| !value.is_null())
            && !max
                .as_u64()
                .is_some_and(|number| number > 0 && number <= perSequence)
        {
            return Err(Fault::new(
                "model.budgetConflict",
                "Conflicting native output budget",
            ));
        }
        let schema = schemaConstraints(self, context)?;
        let stream = streamParameter(parameters);
        let mut owned = json!({"model":binding.providerModel,"messages":[]});
        // vLLM rejects an explicit empty tool array even for text-only calls.
        if !tools.is_empty() {
            owned["tools"] = History::tools(tools);
        }
        let mut constraints = vec![
            FieldConstraint {
                pointer: "/n",
                value: json!(count),
            },
            FieldConstraint {
                pointer: "/stream",
                value: stream,
            },
            FieldConstraint {
                pointer: "/use_beam_search",
                value: json!(false),
            },
        ];
        for (pointer, value) in &schema {
            constraints.push(FieldConstraint {
                pointer,
                value: value.clone(),
            });
        }
        let mut effective = resolved.finish(
            owned,
            &constraints,
            OutputBudget {
                pointer: path,
                maximum: binding.maxOutputTokens / count,
                remaining: remaining / count,
            },
        )?;
        if effective
            .body
            .get("best_of")
            .is_some_and(|value| !value.is_null() && value != count)
        {
            return Err(Fault::new(
                "model.profileUnsupported",
                "Best-of sampling requires a different profile",
            ));
        }
        if !effective.betas.is_empty() {
            return Err(Fault::new(
                "model.parameter",
                "Unexpected beta requirements for vLLM",
            ));
        }
        if candidates {
            let single = output(&effective);
            effective.evidence["outputBudget"]["sequence"] = json!(single);
            effective.evidence["outputBudget"]["count"] = json!(count);
            effective.evidence["outputBudget"]["effective"] = json!(single * count);
            effective.evidence["outputBudget"]["maximum"] = json!(binding.maxOutputTokens);
            effective.evidence["outputBudget"]["remaining"] = json!(remaining);
        }
        Ok(effective)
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
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        let output = sequenceOutput(request);
        if context.instance.parameters["contextMeter"] == "utf8Estimate" {
            return measured(request, estimate(context, request, output)?);
        }
        let endpoint = crate::apiUrl(&context.instance.endpoint, "chat/completions/render");
        let response = super::request(
            &self.transport,
            context,
            &endpoint,
            request,
            HeaderWait::Idle,
        )
        .await?;
        let status = response.status();
        let failure = crate::Transport::responseFailure(
            &response,
            Self::REFUSALS,
            "model.renderHttp",
            "Native renderer rejected the request",
        );
        let raw = Wire::new(context, response).text().await?;
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid render response"))?;
        if !status.is_success() {
            if status == reqwest::StatusCode::BAD_REQUEST
                && let Some((input, window)) = overflow(&value)
            {
                return measured(
                    request,
                    ArmillaryCore::Context::measurement(
                        context.binding,
                        "vllmRenderLowerBound",
                        input,
                        Some(window),
                        output,
                    )?,
                );
            }
            return Err(failure);
        }
        let tokens = value["token_ids"]
            .as_array()
            .filter(|items| !items.is_empty() && items.iter().all(|value| value.as_u64().is_some()))
            .ok_or_else(|| error("Renderer omitted valid token IDs"))?;
        let renderedOutput = value["sampling_params"]["max_tokens"]
            .as_u64()
            .filter(|number| *number > 0)
            .ok_or_else(|| error("Renderer omitted its output limit"))?;
        // The backend can reserve less output because of its actual window. Never
        // present such a request as fitting the larger configured output reservation.
        let window = (renderedOutput < output).then_some(tokens.len() as u64 + renderedOutput);
        measured(
            request,
            ArmillaryCore::Context::measurement(
                context.binding,
                "vllmRender",
                tokens.len() as u64,
                window,
                output,
            )?,
        )
    }
    fn singleMessage(&self, context: &InferenceContext<'_>) -> Result<()> {
        if context
            .binding
            .recipe
            .as_ref()
            .is_some_and(|recipe| recipe.profile == "candidates")
        {
            return Err(Fault::new(
                "model.selectionRequired",
                "Use the candidate result execution path",
            ));
        }
        Ok(())
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let url = crate::apiUrl(&context.instance.endpoint, "chat/completions");
        if request.evidence["outputBudget"].get("count").is_none() {
            return ChatApi::send(
                self,
                context,
                &url,
                &request,
                crate::Usage::chat,
                &WIRE,
                sink,
            )
            .await;
        }
        let response = ChatApi::dispatch(self, context, &url, &request, sink).await?;
        let mut parser = super::VllmCandidates::Candidates::new(
            context.binding,
            request.body["n"].as_u64().expect("checked count"),
            super::Stream::namedChoice(&request.body),
        );
        if request.body["stream"] == true {
            parser.read(context, response, sink).await?;
        } else {
            parser
                .response(Wire::new(context, response).text().await?, sink)
                .await?;
        }
        parser.finish(context, &self.responses).await
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.transport.probe(instance).await
    }
}
/// Output tokens one sequence may produce: the per-sequence budget of a
/// request that samples several candidates, else the whole output budget.
fn sequenceOutput(request: &EffectiveRequest) -> u64 {
    request.evidence["outputBudget"]["sequence"]
        .as_u64()
        .unwrap_or_else(|| output(request))
}
fn measured(request: &EffectiveRequest, value: ContextMeasurement) -> Result<ContextMeasurement> {
    if request.evidence["outputBudget"].get("count").is_some() {
        ArmillaryCore::Context::sequences(value, sequenceOutput(request), output(request))
    } else {
        Ok(value)
    }
}

/// vLLM 0.32 TokenizeParams intentionally bounds tokenization to window+1.
/// Accept only its exact overflow grammar, label the count as a lower bound,
/// and keep other backend errors out of the automatic-compaction path.
fn overflow(value: &Value) -> Option<(u64, u64)> {
    let error = &value["error"];
    if ![Some("input_tokens"), Some("input_text")].contains(&error["param"].as_str()) {
        return None;
    }
    let message = error["message"].as_str()?;
    let rest = message.strip_prefix("This model's maximum context length is ")?;
    let (window, rest) = rest.split_once(" tokens. However, your prompt contains ")?;
    let window: u64 = window.parse().ok()?;
    if window == 0 || window > 9_007_199_254_740_000 {
        return None;
    }
    if error["param"] == "input_tokens" {
        // vLLM words the lower bound with an optional `at least`.
        let rest = rest.strip_prefix("at least ").unwrap_or(rest);
        let (count, suffix) = rest.split_once(
            " input tokens, which exceeds this limit even without any output tokens. ",
        )?;
        if suffix != "Please reduce the length of the input prompt." {
            return None;
        }
        let count: u64 = count.parse().ok()?;
        if count <= window || count > ArmillaryCore::Limits::EXACT_INTEGER {
            return None;
        }
        Some((count, window))
    } else {
        let (count, rest) = rest.split_once(" characters (more than ")?;
        count.parse::<u64>().ok()?;
        let (bound, rest) = rest.split_once(" characters, which is the upper bound for ")?;
        bound.parse::<u64>().ok()?;
        let tokens = rest
            .strip_suffix(" input tokens). Please reduce the length of the input prompt.")?
            .parse::<u64>()
            .ok()?;
        (tokens == window).then_some((window + 1, window))
    }
}
