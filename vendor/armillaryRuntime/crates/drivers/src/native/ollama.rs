use super::*;
use crate::recipes::{FieldConstraint, OutputBudget};
use armillaryCore::modelControls::ControlValues;
use armillaryCore::{ModelOutcome, ModelOutput, ToolSpec, native::NativeResponses};
use armillaryProtocol::{
    ContextMeasurement, Message, ModelBinding, NativeResponsePayload, NativeStreamEvent,
};
use async_trait::async_trait;
use std::sync::Arc;

/// Longest wait for the complete local model roster, including a cold daemon.
const ROSTER_LIMIT: Duration = Duration::from_secs(30);
pub struct OllamaDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
const WIRE: history::ChatWire = history::ChatWire {
    reasoning: "thinking",
    responseReasoning: "thinking",
    calls: history::CallWire::Named,
};
fn url(endpoint: &str, suffix: &str) -> String {
    let base = endpoint.trim_end_matches('/');
    // An endpoint may be configured with or without the `/api` suffix.
    format!("{}/api/{suffix}", base.strip_suffix("/api").unwrap_or(base))
}
#[async_trait]
impl NativeApi for OllamaDriver {
    fn outputSchema(&self, schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![("/format", schema.clone())])
    }
    const ID: &'static str = "Ollama";
    const FAMILY: &'static str = "ollama";
    const IMPLEMENTATION_DIGEST: &'static str =
        "7ba452f5b28fa1c499ba1e250c2e3e9bd58263afef7b230fd96e269111a097c8";
    const FORMAT: &'static str = "ollama.chat";
    const PROTOCOL: &'static str = "chat";
    /// Ollama API "Errors" page: 404 reports a model that does not exist locally,
    /// so nothing was loaded or run.
    const REFUSALS: &'static [u16] = &[404];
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
        self.validateInstance(instance)?;
        let mut resolved =
            crate::recipes::resolve(&self.manifest(), instance, binding, controls, |plan| {
                plan.finish(&Default::default(), json!({}), vec![])
            })?;
        if resolved
            .parameters
            .get("stream")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(Fault::new("model.parameter", "stream must be boolean"));
        }
        if resolved
            .parameters
            .get("_debug_render_only")
            .is_some_and(|value| value != false)
        {
            return Err(Fault::new(
                "model.profileUnsupported",
                "Render-only response requires another profile",
            ));
        }
        if resolved
            .parameters
            .get("think")
            .is_some_and(|value| !value.is_boolean() && !value.is_string() && !value.is_null())
        {
            return Err(Fault::new(
                "model.parameter",
                "think must be boolean, string or null",
            ));
        }
        if resolved.parameters.get("options").is_none() {
            resolved.parameters["options"] = json!({});
        }
        if !resolved.parameters["options"].is_object() {
            return Err(Fault::new(
                "model.parameter",
                "Ollama options must be an object",
            ));
        }
        if resolved.parameters["options"].get("num_ctx").is_none() {
            resolved.parameters["options"]["num_ctx"] = json!(binding.contextTokens);
        }
        if !resolved.parameters["options"]["num_ctx"]
            .as_u64()
            .is_some_and(|number| number > 0 && number <= armillaryCore::limits::EXACT_INTEGER)
        {
            return Err(Fault::new(
                "model.parameter",
                "Ollama context size must be positive",
            ));
        }
        // Defaults are visible in request evidence; an explicit provider truncation/
        // shifting setting is retained. The Runtime itself never drops transcript here.
        for key in ["truncate", "shift"] {
            if resolved.parameters.get(key).is_none() {
                resolved.parameters[key] = json!(false);
            }
        }
        let stream = streamParameter(&resolved.parameters);
        let mut constraints = vec![FieldConstraint {
            pointer: "/stream",
            value: stream,
        }];
        let schema = schemaConstraints(self, context)?;
        for (pointer, value) in &schema {
            constraints.push(FieldConstraint {
                pointer,
                value: value.clone(),
            });
        }
        resolved.finish(
            json!({"model":binding.providerModel,"messages":[],"tools":history::tools(tools)}),
            &constraints,
            OutputBudget {
                pointer: "/options/num_predict",
                maximum: binding.maxOutputTokens,
                remaining,
            },
        )
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        history::validate(context, messages, Self::FORMAT, &WIRE)
    }
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()> {
        request.body["messages"] = json!(
            history::encode(
                context,
                messages,
                &self.responses,
                Self::FORMAT,
                &WIRE,
                Self::MEDIA
            )
            .await?
        );
        Ok(())
    }
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        let mut binding = context.binding.clone();
        binding.contextTokens = binding.contextTokens.min(
            request.body["options"]["num_ctx"]
                .as_u64()
                .expect("validated context"),
        );
        let input = armillaryCore::stableJson::toVec(&request.body)
            .expect("JSON")
            .len() as u64;
        let mut measurement = armillaryCore::context::measurement(
            &binding,
            "utf8Estimate",
            input,
            None,
            output(request),
        )?;
        measurement.configuredContextTokens = context.binding.contextTokens;
        Ok(measurement)
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        sink.emit("extension.model.request", request.evidence.clone())
            .await?;
        let streaming = request.body["stream"] != false;
        let response = super::request(
            &self.transport,
            context,
            &url(&context.instance.endpoint, "chat"),
            &request,
            inferenceWait(streaming, &request),
        )
        .await?;
        if !response.status().is_success() {
            return Err(crate::transport::responseFailure(
                &response,
                Self::REFUSALS,
                "model.http",
                "Native Ollama endpoint rejected the request",
            ));
        }
        let mut parser = OllamaStream::new(&context.binding.providerModel);
        let wire = Wire::new(context, response);
        if streaming {
            parser.read(wire, sink).await?;
        } else {
            let raw = wire.text().await?;
            parser.frame(raw.clone(), sink, false).await?;
            parser.payload.response = Some(raw);
        }
        if !parser.done {
            return Err(error("Ollama response ended without done=true"));
        }
        let message = stream::projection(&parser.message, &WIRE)?;
        // A response that reports no output count is charged the size estimate of what it returned.
        let count = parser.usage["eval_count"].as_u64().unwrap_or_else(|| {
            (armillaryCore::stableJson::toVec(&parser.message)
                .expect("JSON")
                .len() as u64)
                .div_ceil(4)
                .max(1)
        });
        parser.payload.continuation = json!({"message":parser.message});
        let message = self
            .responses
            .capture(context, message, Self::FORMAT, &parser.payload)
            .await?;
        Ok(ModelOutput {
            message,
            outputTokens: count,
        }
        .into())
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        let endpoint = url(&instance.endpoint, "tags");
        let operation = async {
            let mut request = self.transport.clientFor(&endpoint).get(&endpoint);
            if let Some(secret) = self.transport.secret(instance).await? {
                request = request.bearer_auth(secret);
            }
            let response = request.send().await.map_err(|error| {
                crate::transport::requestFailure(
                    error,
                    "model.unavailable",
                    "Ollama endpoint could not be reached",
                )
            })?;
            if !response.status().is_success() {
                return Err(crate::transport::responseFailure(
                    &response,
                    Self::REFUSALS,
                    "model.http",
                    "Ollama probe was rejected",
                ));
            }
            let value: Value =
                serde_json::from_slice(&crate::boundedBody(response, MAX_FRAME).await?)
                    .map_err(|_| error("Invalid Ollama model roster"))?;
            let models = value["models"]
                .as_array()
                .ok_or_else(|| error("Ollama omitted its roster"))?;
            Ok(
                json!({"driver":Self::ID,"reachable":true,"models":models.iter().filter_map(|model|model["name"].as_str()).take(256).collect::<Vec<_>>(),"capabilitiesVerified":false}),
            )
        };
        tokio::time::timeout(ROSTER_LIMIT, operation)
            .await
            .map_err(|_| Fault::new("model.idleTimeout", "Ollama probe timed out"))?
    }
}
fn canonical(model: &str) -> String {
    if model
        .rsplit('/')
        .next()
        .is_some_and(|model| model.contains(':'))
    {
        model.into()
    } else {
        format!("{model}:latest")
    }
}
struct OllamaStream {
    done: bool,
    message: Value,
    usage: Value,
    payload: NativeResponsePayload,
    model: String,
}
impl OllamaStream {
    fn new(model: &str) -> Self {
        Self {
            done: false,
            message: json!({"role":"assistant","content":""}),
            usage: Value::Null,
            payload: NativeResponsePayload {
                version: "1".into(),
                response: None,
                events: vec![],
                continuation: Value::Null,
            },
            model: model.into(),
        }
    }
    /// Newline-delimited JSON frames until the terminal frame or the end of the body.
    async fn read(&mut self, mut wire: Wire<'_>, sink: &dyn EventSink) -> Result<()> {
        let mut pending = Vec::new();
        while let Some(piece) = wire.next().await? {
            pending.extend_from_slice(piece.as_ref());
            while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                let line: Vec<_> = pending.drain(..=end).collect();
                let line = std::str::from_utf8(&line)
                    .map_err(|_| error("Invalid NDJSON UTF-8"))?
                    .trim_end_matches(['\r', '\n']);
                if !line.trim().is_empty() {
                    self.frame(line.into(), sink, true).await?;
                }
            }
            if pending.len() > MAX_FRAME {
                return Err(error("NDJSON frame exceeds its limit"));
            }
            if self.done {
                if !pending.iter().all(u8::is_ascii_whitespace) {
                    return Err(error("Data followed terminal NDJSON"));
                }
                return Ok(());
            }
        }
        let line = String::from_utf8(pending).map_err(|_| error("Invalid NDJSON UTF-8"))?;
        if !line.trim().is_empty() {
            self.frame(line, sink, true).await?;
        }
        Ok(())
    }
    async fn frame(&mut self, raw: String, sink: &dyn EventSink, streaming: bool) -> Result<()> {
        if self.done {
            return Err(error("Ollama sent data after done=true"));
        }
        if streaming
            && (raw.len() > MAX_FRAME
                || self.payload.events.len() >= armillaryCore::limits::NATIVE_STREAM_EVENTS)
        {
            return Err(error("NDJSON frame exceeds its limit"));
        }
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid native NDJSON"))?;
        if value.get("error").is_some() {
            return Err(Fault::new(
                "model.remoteError",
                "Ollama stream reported an error",
            ));
        }
        if !value["model"]
            .as_str()
            .is_some_and(|model| canonical(model) == canonical(&self.model))
        {
            return Err(error("Response model differs from the selected model"));
        }
        let done = value["done"]
            .as_bool()
            .ok_or_else(|| error("Ollama omitted done state"))?;
        if done && !matches!(value["done_reason"].as_str(), Some("stop" | "length")) {
            return Err(error("Unsupported Ollama terminal outcome"));
        }
        let delta = value["message"]
            .as_object()
            .ok_or_else(|| error("Ollama omitted its message"))?;
        for (key, value) in delta {
            if key == "role" {
                if value != "assistant" {
                    return Err(error("Unexpected Ollama response role"));
                }
                continue;
            }
            if value.is_null() {
                continue;
            }
            let slot = self
                .message
                .as_object_mut()
                .expect("object")
                .entry(key.clone())
                .or_insert(Value::Null);
            if ["content", "thinking"].contains(&key.as_str()) {
                let text = value
                    .as_str()
                    .ok_or_else(|| error("Non-text response requires another profile"))?;
                super::stream::append(slot, text)?;
                sink.emit(
                    if key == "content" {
                        "model.text"
                    } else {
                        "model.reasoning"
                    },
                    json!({"text":text}),
                )
                .await?;
            } else {
                super::stream::merge(slot, value)?;
            }
        }
        if done
            && value["done_reason"] == "length"
            && self.message["tool_calls"]
                .as_array()
                .is_some_and(|calls| !calls.is_empty())
        {
            return Err(error("Incomplete native tool calls cannot execute"));
        }
        if value.get("prompt_eval_count").is_some() || value.get("eval_count").is_some() || done {
            self.usage = value.clone();
            sink.usage(&crate::usage::ollamaChat(&value)).await?;
        }
        if streaming {
            self.payload.events.push(NativeStreamEvent {
                data: raw,
                event: None,
                id: None,
            });
        }
        self.done = done;
        Ok(())
    }
}
