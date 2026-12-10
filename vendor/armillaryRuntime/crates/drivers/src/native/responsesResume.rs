//! Rebuild the native parser from durable frames before resuming the same stream.
use super::*;
use armillaryCore::{
    ModelOutput,
    gateway::operations::{
        RemoteCompletion, RemoteOperationResult, RemoteStreamFrame, RemoteTermination,
    },
};
use armillaryProtocol::{ModelOperationResult, NativeStreamEvent};
use async_trait::async_trait;
struct Muted;
#[async_trait]
impl EventSink for Muted {
    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
struct Replay {
    parser: responsesStream::Responses,
    operation: ModelOperationResult,
    terminal: Option<RemoteTermination>,
    failed: bool,
    bytes: usize,
}
impl Replay {
    fn new(operation: &ModelOperationResult, tools: &Value) -> Self {
        let mut operation = operation.clone();
        operation.cursor = None;
        Self {
            parser: responsesStream::Responses::new(tools),
            operation,
            terminal: None,
            failed: false,
            bytes: 0,
        }
    }
    async fn frame(
        &mut self,
        event: NativeStreamEvent,
        sink: Option<&dyn EventSink>,
    ) -> Result<()> {
        if self.terminal.is_some() {
            return Err(error("Native data follows a terminal background frame"));
        }
        self.bytes += event.data.len();
        if self.bytes > MAX_BYTES {
            return Err(error("Background stream exceeds its cumulative byte limit"));
        }
        let value: Value = serde_json::from_str(&event.data)
            .map_err(|_| error("Invalid background event JSON"))?;
        let kind = value["type"]
            .as_str()
            .ok_or_else(|| error("Background frame type is absent"))?;
        if !kind.starts_with("response.") || event.event.as_deref().is_some_and(|name| name != kind)
        {
            return Err(error("Invalid background frame type"));
        }
        let sequence = value["sequence_number"]
            .as_u64()
            .filter(|number| *number <= armillaryCore::limits::EXACT_INTEGER)
            .ok_or_else(|| error("Background frame lacks a bounded sequence number"))?;
        if self
            .operation
            .cursor
            .as_ref()
            .is_some_and(|last| last.parse::<u64>().map_or(true, |last| sequence <= last))
        {
            return Err(error("Background frame sequence did not advance"));
        }
        if let Some(response) = value.get("response") {
            if response["object"] != "response"
                || response["id"].as_str() != Some(self.operation.remoteId.as_str())
            {
                return Err(error("Background stream changed remote response identity"));
            }
            if kind == "response.in_progress" {
                self.operation.state = "running".into();
            }
        }
        let status = match kind {
            "response.completed" => Some("completed"),
            "response.cancelled" => Some("cancelled"),
            "response.failed" => Some("failed"),
            "response.incomplete" => Some("incomplete"),
            _ => None,
        };
        if let Some(status) = status {
            let response = &value["response"];
            if response["status"] != status {
                return Err(error("Background terminal status conflicts with its event"));
            }
            self.failed = matches!(status, "failed" | "cancelled")
                || (status == "incomplete"
                    && response["incomplete_details"]["reason"] != "max_output_tokens");
            self.terminal = Some(RemoteTermination {
                origin: self.operation.origin.clone(),
                remoteId: self.operation.remoteId.clone(),
                state: status.into(),
                response: response.to_string(),
                usage: crate::usage::responsesWithTools(&response),
            });
        }
        if !self.failed {
            self.parser.event(event.clone(), &Muted).await?;
        }
        let previousCursor = self.operation.cursor.replace(sequence.to_string());
        if let Some(sink) = sink {
            sink.remoteFrame(&RemoteStreamFrame {
                operation: self.operation.clone(),
                previousCursor,
                event,
            })
            .await?;
        }
        Ok(())
    }
}
impl ResponsesDriver {
    pub(super) async fn cachedStreamTerminal(
        &self,
        operation: &ModelOperationResult,
        tools: &Value,
        events: &dyn EventSink,
    ) -> Result<Option<RemoteTermination>> {
        if !events.supportsRemoteStream() {
            return Ok(None);
        }
        let frames = events.remoteFrames(operation).await?;
        let mut replay = Replay::new(operation, tools);
        for frame in frames {
            replay.frame(frame, None).await?;
        }
        if replay.operation.cursor != operation.cursor {
            return Err(error("Incomplete native stream prefix during cancellation"));
        }
        Ok(replay.terminal)
    }

    pub(super) async fn resumeStream(
        &self,
        context: &InferenceContext<'_>,
        operation: &ModelOperationResult,
        effective: &EffectiveRequest,
        events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        if !events.supportsRemoteStream() {
            return Err(Fault::new(
                "model.operationUnsupported",
                "Background streaming requires a durable native frame journal",
            ));
        }
        if effective.body["stream"] != true {
            return Err(error(
                "A stored stream cursor conflicts with the frozen request",
            ));
        }
        let frames = events.remoteFrames(operation).await?;
        let mut replay = Replay::new(operation, &effective.body["tools"]);
        for frame in frames {
            replay.frame(frame, None).await?;
        }
        if replay.operation.cursor != operation.cursor || operation.cursor.is_none() {
            return Err(error(
                "Background stream cursor has no complete native prefix",
            ));
        }
        if replay.terminal.is_none() {
            let mut endpoint =
                reqwest::Url::parse(&crate::apiUrl(&context.instance.endpoint, "responses"))
                    .map_err(|_| error("Invalid background stream endpoint"))?;
            endpoint
                .path_segments_mut()
                .map_err(|_| error("Invalid background stream path"))?
                .pop_if_empty()
                .push(&operation.remoteId);
            if effective
                .query
                .iter()
                .any(|query| matches!(query.name.as_str(), "stream" | "starting_after"))
                || endpoint
                    .query_pairs()
                    .any(|(key, _)| matches!(key.as_ref(), "stream" | "starting_after"))
            {
                return Err(Fault::new(
                    "model.parameterOwned",
                    "Background stream cursor and mode belong to the Runtime",
                ));
            }
            endpoint
                .query_pairs_mut()
                .append_pair("stream", "true")
                .append_pair(
                    "starting_after",
                    operation.cursor.as_deref().expect("checked cursor"),
                );
            let client = self.transport.clientFor(endpoint.as_str());
            let mut builder = client.get(endpoint);
            if let Some(secret) = self.transport.secret(context.instance).await? {
                builder = builder.bearer_auth(secret);
            }
            let request = self
                .transport
                .applyModelOptions(
                    builder
                        .build()
                        .map_err(|_| error("Cannot encode stream retrieval"))?,
                    effective,
                )
                .await?;
            let idle = idle(context)?;
            let response = tokio::select! {
                biased;
                _ = context.control.cancel.cancelled() => return Err(Fault::cancelled()),
                result = tokio::time::timeout(idle, client.execute(request)) => result
                    .map_err(|_| Fault::new("model.idleTimeout", "Background stream did not return headers"))?
                    .map_err(|error| crate::transport::requestFailure(error, "model.unavailable", "Background stream endpoint could not be reached"))?,
            };
            if !response.status().is_success() {
                return Err(crate::transport::responseFailure(
                    &response,
                    responses::REFUSALS,
                    "model.http",
                    "Background stream retrieval was rejected",
                ));
            }
            let mut frames = Frames::new(context, response, replay.parser.frameLimit());
            while replay.terminal.is_none() {
                let ended = || {
                    Fault::new(
                        "model.transport",
                        "Background stream ended before its terminal frame",
                    )
                };
                for frame in frames.next().await?.ok_or_else(ended)? {
                    replay.frame(frame, Some(events)).await?;
                }
            }
        }
        let receipt = replay.terminal.expect("complete replay");
        events.usage(&receipt.usage).await?;
        if replay.failed {
            return Ok(RemoteOperationResult::Terminated {
                origin: receipt.origin,
                remoteId: receipt.remoteId,
                state: receipt.state,
                response: receipt.response,
                usage: receipt.usage,
            });
        }
        let (mut message, outputTokens, payload) = replay.parser.finish()?;
        responsesTools::publishMedia(&self.responses, context, &mut message, &payload).await?;
        let message = self
            .responses
            .capture(context, message, responses::FORMAT, &payload)
            .await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            RemoteCompletion {
                output: ModelOutput {
                    message,
                    outputTokens,
                },
                receipt,
            },
        )))
    }
}

impl ResponsesDriver {
    pub(super) async fn createdStream(
        &self,
        context: &InferenceContext<'_>,
        response: reqwest::Response,
        tools: &Value,
        sink: &dyn EventSink,
    ) -> Result<ModelOperationResult> {
        let mut wire = Frames::new(
            context,
            response,
            responsesStream::Responses::new(tools).frameLimit(),
        );
        loop {
            let frames = wire.next().await?.ok_or_else(|| {
                Fault::new(
                    "model.transport",
                    "Creation stream ended before a durable identity",
                )
            })?;
            let Some(first) = frames.first() else {
                continue;
            };
            let value: Value = serde_json::from_str(&first.data)
                .map_err(|_| error("Invalid initial background frame"))?;
            if value["type"] != "response.created" || value["response"]["object"] != "response" {
                return Err(error(
                    "Background stream must establish its response identity first",
                ));
            }
            let status = value["response"]["status"]
                .as_str()
                .ok_or_else(|| error("Missing initial background status"))?;
            if !matches!(status, "queued" | "in_progress") {
                return Err(error("Invalid initial background progress"));
            }
            let operation = ModelOperationResult {
                kind: "operation".into(),
                origin: armillaryCore::native::origin(context, responses::FORMAT)?,
                remoteId: value["response"]["id"]
                    .as_str()
                    .ok_or_else(|| error("Missing initial background ID"))?
                    .into(),
                state: if status == "queued" {
                    "queued"
                } else {
                    "running"
                }
                .into(),
                cursor: None,
            };
            armillaryCore::gateway::operations::validateProgress(&operation)?;
            let mut replay = Replay::new(&operation, tools);
            for frame in frames {
                replay.frame(frame, Some(sink)).await?;
            }
            // Every complete frame already read is durable; partial framing bytes
            // are recovered from the last saved provider sequence on GET.
            return Ok(replay.operation);
        }
    }
}
