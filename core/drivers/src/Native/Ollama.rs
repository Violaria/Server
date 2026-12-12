use super::*;
use crate::Recipes::{FieldConstraint, OutputBudget};
use ArmillaryProtocol::{
    ContextMeasurement, Message, ModelBinding, NativeResponsePayload, NativeStreamEvent,
};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{ModelOutcome, ModelOutput, Native::NativeResponses, ToolSpec};
use async_trait::async_trait;
use std::sync::Arc;

/// Longest wait for the complete local model roster, including a cold daemon.
const RosterLimit: Duration = Duration::from_secs(30);
pub struct OllamaDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
const ChatWire: History::ChatWire = History::ChatWire {
    Reasoning: "thinking",
    ResponseReasoning: "thinking",
    Calls: History::CallWire::Named,
};
fn Url(Endpoint: &str, Suffix: &str) -> String {
    let Base = Endpoint.trim_end_matches('/');
    // An endpoint may be configured with or without the `/api` suffix.
    format!("{}/api/{Suffix}", Base.strip_suffix("/api").unwrap_or(Base))
}
#[async_trait]
impl NativeApi for OllamaDriver {
    fn OutputSchema(&self, Schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![("/format", Schema.clone())])
    }
    const Id: &'static str = "Ollama";
    const Family: &'static str = "Ollama";
    const ImplementationDigest: &'static str =
        "7ba452f5b28fa1c499ba1e250c2e3e9bd58263afef7b230fd96e269111a097c8";
    const Format: &'static str = "ollama.chat";
    const Protocol: &'static str = "chat";
    /// Ollama API "Errors" page: 404 reports a model that does not exist locally,
    /// so nothing was loaded or run.
    const Refusals: &'static [u16] = &[404];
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
        self.ValidateInstance(Instance)?;
        let mut Resolved =
            crate::Recipes::Resolve(&self.Manifest(), Instance, Binding, Controls, |Plan| {
                Plan.Finish(&Default::default(), json!({}), vec![])
            })?;
        if Resolved
            .Parameters
            .get("stream")
            .is_some_and(|Value| !Value.is_boolean())
        {
            return Err(Fault::New("Model.Parameter", "stream must be boolean"));
        }
        if Resolved
            .Parameters
            .get("_debug_render_only")
            .is_some_and(|Value| Value != false)
        {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Render-only response requires another profile",
            ));
        }
        if Resolved
            .Parameters
            .get("think")
            .is_some_and(|Value| !Value.is_boolean() && !Value.is_string() && !Value.is_null())
        {
            return Err(Fault::New(
                "Model.Parameter",
                "think must be boolean, string or null",
            ));
        }
        if Resolved.Parameters.get("options").is_none() {
            Resolved.Parameters["options"] = json!({});
        }
        if !Resolved.Parameters["options"].is_object() {
            return Err(Fault::New(
                "Model.Parameter",
                "Ollama options must be an object",
            ));
        }
        if Resolved.Parameters["options"].get("num_ctx").is_none() {
            Resolved.Parameters["options"]["num_ctx"] = json!(Binding.ContextTokens);
        }
        if !Resolved.Parameters["options"]["num_ctx"]
            .as_u64()
            .is_some_and(|Number| {
                Number > 0 && Number <= ArmillaryServerPorts::Limits::ExactInteger
            })
        {
            return Err(Fault::New(
                "Model.Parameter",
                "Ollama context size must be positive",
            ));
        }
        // Defaults are visible in request evidence; an explicit provider truncation/
        // shifting setting is retained. The Runtime itself never drops transcript here.
        for Key in ["truncate", "shift"] {
            if Resolved.Parameters.get(Key).is_none() {
                Resolved.Parameters[Key] = json!(false);
            }
        }
        let Stream = StreamParameter(&Resolved.Parameters);
        let mut Constraints = vec![FieldConstraint {
            Pointer: "/stream",
            Value: Stream,
        }];
        let Schema = SchemaConstraints(self, Context)?;
        for (Pointer, Value) in &Schema {
            Constraints.push(FieldConstraint {
                Pointer,
                Value: Value.clone(),
            });
        }
        Resolved.Finish(
            json!({"model":Binding.ProviderModel,"messages":[],"tools":History::Tools(Tools)}),
            &Constraints,
            OutputBudget {
                Pointer: "/options/num_predict",
                Maximum: Binding.MaxOutputTokens,
                Remaining,
            },
        )
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        History::Validate(Context, Messages, Self::Format, &ChatWire)
    }
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()> {
        Request.Body["messages"] = json!(
            History::Encode(
                Context,
                Messages,
                &self.Responses,
                Self::Format,
                &ChatWire,
                Self::Media
            )
            .await?
        );
        Ok(())
    }
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        let mut Binding = Context.Binding.clone();
        Binding.ContextTokens = Binding.ContextTokens.min(
            Request.Body["options"]["num_ctx"]
                .as_u64()
                .expect("validated context"),
        );
        let Input = super::EstimatedTokens(&Request.Body)?;
        let mut Measurement = ArmillaryServerPorts::Context::Measurement(
            &Binding,
            "Utf8Estimate",
            Input,
            None,
            Output(Request),
        )?;
        Measurement.ConfiguredContextTokens = Context.Binding.ContextTokens;
        Ok(Measurement)
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        Sink.Emit("Extension.Model.Request", Request.Evidence.clone())
            .await?;
        let Streaming = Request.Body["stream"] != false;
        let Response = super::Request(
            &self.Transport,
            Context,
            &Url(&Context.Instance.Endpoint, "chat"),
            &Request,
            InferenceWait(Streaming, &Request),
        )
        .await?;
        if !Response.status().is_success() {
            return Err(crate::Transport::ResponseFailure(
                &Response,
                Self::Refusals,
                "Model.Http",
                "Native Ollama endpoint rejected the request",
            ));
        }
        let mut Parser = OllamaStream::New(&Context.Binding.ProviderModel);
        let Wire = Wire::New(Context, Response);
        if Streaming {
            Parser.Read(Wire, Sink).await?;
        } else {
            let Raw = Wire.Text().await?;
            Parser.Frame(Raw.clone(), Sink, false).await?;
            Parser.Payload.Response = Some(Raw);
        }
        if !Parser.Done {
            return Err(Error("Ollama response ended without done=true"));
        }
        let Message = Stream::Projection(&Parser.Message, &ChatWire)?;
        // A response that reports no output count is charged the size estimate of what it returned.
        let Count = Parser.Usage["eval_count"].as_u64().unwrap_or_else(|| {
            (ArmillaryServerPorts::StableJson::ToVec(&Parser.Message)
                .expect("JSON")
                .len() as u64)
                .div_ceil(4)
                .max(1)
        });
        Parser.Payload.Continuation = json!({"message":Parser.Message});
        let Message = self
            .Responses
            .Capture(Context, Message, Self::Format, &Parser.Payload)
            .await?;
        Ok(ModelOutput {
            Message,
            OutputTokens: Count,
        }
        .into())
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Endpoint = Url(&Instance.Endpoint, "tags");
        let Operation = async {
            let mut Request = self.Transport.ClientFor(&Endpoint).get(&Endpoint);
            if let Some(Secret) = self.Transport.Secret(Instance).await? {
                Request = Request.bearer_auth(Secret);
            }
            let Response = Request.send().await.map_err(|Error| {
                crate::Transport::RequestFailure(
                    Error,
                    "Model.Unavailable",
                    "Ollama endpoint could not be reached",
                )
            })?;
            if !Response.status().is_success() {
                return Err(crate::Transport::ResponseFailure(
                    &Response,
                    Self::Refusals,
                    "Model.Http",
                    "Ollama probe was rejected",
                ));
            }
            let Value: Value =
                serde_json::from_slice(&crate::BoundedBody(Response, MaxFrame).await?)
                    .map_err(|_| Error("Invalid Ollama model roster"))?;
            let Models = Value["models"]
                .as_array()
                .ok_or_else(|| Error("Ollama omitted its roster"))?;
            Ok(
                json!({"Driver":Self::Id,"Reachable":true,"Models":Models.iter().filter_map(|Model|Model["name"].as_str()).take(256).collect::<Vec<_>>(),"CapabilitiesVerified":false}),
            )
        };
        tokio::time::timeout(RosterLimit, Operation)
            .await
            .map_err(|_| Fault::New("Model.IdleTimeout", "Ollama probe timed out"))?
    }
}
fn Canonical(Model: &str) -> String {
    if Model
        .rsplit('/')
        .next()
        .is_some_and(|Model| Model.contains(':'))
    {
        Model.into()
    } else {
        format!("{Model}:latest")
    }
}
struct OllamaStream {
    Done: bool,
    Message: Value,
    Usage: Value,
    Payload: NativeResponsePayload,
    Model: String,
}
impl OllamaStream {
    fn New(Model: &str) -> Self {
        Self {
            Done: false,
            Message: json!({"role":"assistant","content":""}),
            Usage: Value::Null,
            Payload: NativeResponsePayload {
                Version: "1".into(),
                Response: None,
                Events: vec![],
                Continuation: Value::Null,
            },
            Model: Model.into(),
        }
    }
    /// Newline-delimited JSON frames until the terminal frame or the end of the body.
    async fn Read(&mut self, mut Wire: Wire<'_>, Sink: &dyn EventSink) -> Result<()> {
        let mut Pending = Vec::new();
        while let Some(Piece) = Wire.Next().await? {
            Pending.extend_from_slice(Piece.as_ref());
            while let Some(End) = Pending.iter().position(|Byte| *Byte == b'\n') {
                let Line: Vec<_> = Pending.drain(..=End).collect();
                let Line = std::str::from_utf8(&Line)
                    .map_err(|_| Error("Invalid NDJSON UTF-8"))?
                    .trim_end_matches(['\r', '\n']);
                if !Line.trim().is_empty() {
                    self.Frame(Line.into(), Sink, true).await?;
                }
            }
            if Pending.len() > MaxFrame {
                return Err(Error("NDJSON frame exceeds its limit"));
            }
            if self.Done {
                if !Pending.iter().all(u8::is_ascii_whitespace) {
                    return Err(Error("Data followed terminal NDJSON"));
                }
                return Ok(());
            }
        }
        let Line = String::from_utf8(Pending).map_err(|_| Error("Invalid NDJSON UTF-8"))?;
        if !Line.trim().is_empty() {
            self.Frame(Line, Sink, true).await?;
        }
        Ok(())
    }
    async fn Frame(&mut self, Raw: String, Sink: &dyn EventSink, Streaming: bool) -> Result<()> {
        if self.Done {
            return Err(Error("Ollama sent data after done=true"));
        }
        if Streaming
            && (Raw.len() > MaxFrame
                || self.Payload.Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents)
        {
            return Err(Error("NDJSON frame exceeds its limit"));
        }
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid native NDJSON"))?;
        if Value.get("error").is_some() {
            return Err(Fault::New(
                "Model.RemoteError",
                "Ollama stream reported an error",
            ));
        }
        if !Value["model"]
            .as_str()
            .is_some_and(|Model| Canonical(Model) == Canonical(&self.Model))
        {
            return Err(Error("Response model differs from the selected model"));
        }
        let Done = Value["done"]
            .as_bool()
            .ok_or_else(|| Error("Ollama omitted done state"))?;
        if Done && !matches!(Value["done_reason"].as_str(), Some("stop" | "length")) {
            return Err(Error("Unsupported Ollama terminal outcome"));
        }
        let Delta = Value["message"]
            .as_object()
            .ok_or_else(|| Error("Ollama omitted its message"))?;
        for (Key, Value) in Delta {
            if Key == "role" {
                if Value != "assistant" {
                    return Err(Error("Unexpected Ollama response role"));
                }
                continue;
            }
            if Value.is_null() {
                continue;
            }
            let Slot = self
                .Message
                .as_object_mut()
                .expect("object")
                .entry(Key.clone())
                .or_insert(Value::Null);
            if ["content", "thinking"].contains(&Key.as_str()) {
                let Text = Value
                    .as_str()
                    .ok_or_else(|| Error("Non-text response requires another profile"))?;
                super::Stream::Append(Slot, Text)?;
                Sink.Emit(
                    if Key == "content" {
                        "Model.Text"
                    } else {
                        "Model.Reasoning"
                    },
                    json!({"Text":Text}),
                )
                .await?;
            } else {
                super::Stream::Merge(Slot, Value)?;
            }
        }
        if Done
            && Value["done_reason"] == "length"
            && self.Message["tool_calls"]
                .as_array()
                .is_some_and(|Calls| !Calls.is_empty())
        {
            return Err(Error("Incomplete native tool calls cannot execute"));
        }
        if Value.get("prompt_eval_count").is_some() || Value.get("eval_count").is_some() || Done {
            self.Usage = Value.clone();
            Sink.Usage(&crate::Usage::OllamaChat(&Value)).await?;
        }
        if Streaming {
            self.Payload.Events.push(NativeStreamEvent {
                Data: Raw,
                Event: None,
                Id: None,
            });
        }
        self.Done = Done;
        Ok(())
    }
}
