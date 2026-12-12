//! Rebuild the native parser from durable frames before resuming the same stream.
use super::*;
use ArmillaryProtocol::{ModelOperationResult, NativeStreamEvent};
use ArmillaryServerPorts::{
    Gateway::Operations::{
        RemoteCompletion, RemoteOperationResult, RemoteStreamFrame, RemoteTermination,
    },
    ModelOutput,
};
use async_trait::async_trait;
struct Muted;
#[async_trait]
impl EventSink for Muted {
    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
struct Replay {
    Parser: ResponsesStream::Responses,
    Operation: ModelOperationResult,
    Terminal: Option<RemoteTermination>,
    Failed: bool,
    Bytes: usize,
}
impl Replay {
    fn New(Operation: &ModelOperationResult, Tools: &Value) -> Self {
        let mut Operation = Operation.clone();
        Operation.Cursor = None;
        Self {
            Parser: ResponsesStream::Responses::New(Tools),
            Operation,
            Terminal: None,
            Failed: false,
            Bytes: 0,
        }
    }
    async fn Frame(
        &mut self,
        Event: NativeStreamEvent,
        Sink: Option<&dyn EventSink>,
    ) -> Result<()> {
        if self.Terminal.is_some() {
            return Err(Error("Native data follows a terminal background frame"));
        }
        self.Bytes += Event.Data.len();
        if self.Bytes > MaxBytes {
            return Err(Error("Background stream exceeds its cumulative byte limit"));
        }
        let Value: Value = serde_json::from_str(&Event.Data)
            .map_err(|_| Error("Invalid background event JSON"))?;
        let Kind = Value["type"]
            .as_str()
            .ok_or_else(|| Error("Background frame type is absent"))?;
        if !Kind.starts_with("response.") || Event.Event.as_deref().is_some_and(|Name| Name != Kind)
        {
            return Err(Error("Invalid background frame type"));
        }
        let Sequence = Value["sequence_number"]
            .as_u64()
            .filter(|Number| *Number <= ArmillaryServerPorts::Limits::ExactInteger)
            .ok_or_else(|| Error("Background frame lacks a bounded sequence number"))?;
        if self
            .Operation
            .Cursor
            .as_ref()
            .is_some_and(|Last| Last.parse::<u64>().map_or(true, |Last| Sequence <= Last))
        {
            return Err(Error("Background frame sequence did not advance"));
        }
        if let Some(Response) = Value.get("response") {
            if Response["object"] != "response"
                || Response["id"].as_str() != Some(self.Operation.RemoteId.as_str())
            {
                return Err(Error("Background stream changed remote response identity"));
            }
            if Kind == "response.in_progress" {
                self.Operation.State = "Running".into();
            }
        }
        let Status = match Kind {
            "response.completed" => Some("completed"),
            "response.cancelled" => Some("cancelled"),
            "response.failed" => Some("failed"),
            "response.incomplete" => Some("incomplete"),
            _ => None,
        };
        if let Some(Status) = Status {
            let Response = &Value["response"];
            if Response["status"] != Status {
                return Err(Error("Background terminal status conflicts with its event"));
            }
            self.Failed = matches!(Status, "failed" | "cancelled")
                || (Status == "incomplete"
                    && Response["incomplete_details"]["reason"] != "max_output_tokens");
            self.Terminal = Some(RemoteTermination {
                Origin: self.Operation.Origin.clone(),
                RemoteId: self.Operation.RemoteId.clone(),
                State: super::Responses::RemoteState(Status).into(),
                Response: Response.to_string(),
                Usage: crate::Usage::ResponsesWithTools(&Response),
            });
        }
        if !self.Failed {
            self.Parser.Event(Event.clone(), &Muted).await?;
        }
        let PreviousCursor = self.Operation.Cursor.replace(Sequence.to_string());
        if let Some(Sink) = Sink {
            Sink.RemoteFrame(&RemoteStreamFrame {
                Operation: self.Operation.clone(),
                PreviousCursor,
                Event,
            })
            .await?;
        }
        Ok(())
    }
}
impl ResponsesDriver {
    pub(super) async fn CachedStreamTerminal(
        &self,
        Operation: &ModelOperationResult,
        Tools: &Value,
        Events: &dyn EventSink,
    ) -> Result<Option<RemoteTermination>> {
        if !Events.SupportsRemoteStream() {
            return Ok(None);
        }
        let Frames = Events.RemoteFrames(Operation).await?;
        let mut Replay = Replay::New(Operation, Tools);
        for Frame in Frames {
            Replay.Frame(Frame, None).await?;
        }
        if Replay.Operation.Cursor != Operation.Cursor {
            return Err(Error("Incomplete native stream prefix during cancellation"));
        }
        Ok(Replay.Terminal)
    }

    pub(super) async fn ResumeStream(
        &self,
        Context: &InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Effective: &EffectiveRequest,
        Events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        if !Events.SupportsRemoteStream() {
            return Err(Fault::New(
                "Model.OperationUnsupported",
                "Background streaming requires a durable native frame journal",
            ));
        }
        if Effective.Body["stream"] != true {
            return Err(Error(
                "A stored stream cursor conflicts with the frozen request",
            ));
        }
        let Frames = Events.RemoteFrames(Operation).await?;
        let mut Replay = Replay::New(Operation, &Effective.Body["tools"]);
        for Frame in Frames {
            Replay.Frame(Frame, None).await?;
        }
        if Replay.Operation.Cursor != Operation.Cursor || Operation.Cursor.is_none() {
            return Err(Error(
                "Background stream cursor has no complete native prefix",
            ));
        }
        if Replay.Terminal.is_none() {
            let mut Endpoint =
                reqwest::Url::parse(&crate::ApiUrl(&Context.Instance.Endpoint, "responses"))
                    .map_err(|_| Error("Invalid background stream endpoint"))?;
            Endpoint
                .path_segments_mut()
                .map_err(|_| Error("Invalid background stream path"))?
                .pop_if_empty()
                .push(&Operation.RemoteId);
            if Effective
                .Query
                .iter()
                .any(|Query| matches!(Query.Name.as_str(), "stream" | "starting_after"))
                || Endpoint
                    .query_pairs()
                    .any(|(Key, _)| matches!(Key.as_ref(), "stream" | "starting_after"))
            {
                return Err(Fault::New(
                    "Model.ParameterOwned",
                    "Background stream cursor and mode belong to the Runtime",
                ));
            }
            Endpoint
                .query_pairs_mut()
                .append_pair("stream", "true")
                .append_pair(
                    "starting_after",
                    Operation.Cursor.as_deref().expect("checked cursor"),
                );
            let Client = self.Transport.ClientFor(Endpoint.as_str());
            let mut Builder = Client.get(Endpoint);
            if let Some(Secret) = self.Transport.Secret(Context.Instance).await? {
                Builder = Builder.bearer_auth(Secret);
            }
            let Request = self
                .Transport
                .ApplyModelOptions(
                    Builder
                        .build()
                        .map_err(|_| Error("Cannot encode stream retrieval"))?,
                    Effective,
                )
                .await?;
            let Idle = Idle(Context)?;
            let Response = tokio::select! {
                biased;
                _ = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
                Result = tokio::time::timeout(Idle, Client.execute(Request)) => Result
                    .map_err(|_| Fault::New("Model.IdleTimeout", "Background stream did not return headers"))?
                    .map_err(|Error| crate::Transport::RequestFailure(Error, "Model.Unavailable", "Background stream endpoint could not be reached"))?,
            };
            if !Response.status().is_success() {
                return Err(crate::Transport::ResponseFailure(
                    &Response,
                    Responses::Refusals,
                    "Model.Http",
                    "Background stream retrieval was rejected",
                ));
            }
            let mut Frames = Frames::New(Context, Response, Replay.Parser.FrameLimit());
            while Replay.Terminal.is_none() {
                let Ended = || {
                    Fault::New(
                        "Model.Transport",
                        "Background stream ended before its terminal frame",
                    )
                };
                for Frame in Frames.Next().await?.ok_or_else(Ended)? {
                    Replay.Frame(Frame, Some(Events)).await?;
                }
            }
        }
        let Receipt = Replay.Terminal.expect("complete replay");
        Events.Usage(&Receipt.Usage).await?;
        if Replay.Failed {
            return Ok(RemoteOperationResult::Terminated {
                Origin: Receipt.Origin,
                RemoteId: Receipt.RemoteId,
                State: Receipt.State,
                Response: Receipt.Response,
                Usage: Receipt.Usage,
            });
        }
        let (mut Message, OutputTokens, Payload) = Replay.Parser.Finish()?;
        ResponsesTools::PublishMedia(&self.Responses, Context, &mut Message, &Payload).await?;
        let Message = self
            .Responses
            .Capture(Context, Message, Responses::ResponseFormat, &Payload)
            .await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            RemoteCompletion {
                Output: ModelOutput {
                    Message,
                    OutputTokens,
                },
                Receipt,
            },
        )))
    }
}

impl ResponsesDriver {
    pub(super) async fn CreatedStream(
        &self,
        Context: &InferenceContext<'_>,
        Response: reqwest::Response,
        Tools: &Value,
        Sink: &dyn EventSink,
    ) -> Result<ModelOperationResult> {
        let mut Wire = Frames::New(
            Context,
            Response,
            ResponsesStream::Responses::New(Tools).FrameLimit(),
        );
        loop {
            let Frames = Wire.Next().await?.ok_or_else(|| {
                Fault::New(
                    "Model.Transport",
                    "Creation stream ended before a durable identity",
                )
            })?;
            let Some(First) = Frames.first() else {
                continue;
            };
            let Value: Value = serde_json::from_str(&First.Data)
                .map_err(|_| Error("Invalid initial background frame"))?;
            if Value["type"] != "response.created" || Value["response"]["object"] != "response" {
                return Err(Error(
                    "Background stream must establish its response identity first",
                ));
            }
            let Status = Value["response"]["status"]
                .as_str()
                .ok_or_else(|| Error("Missing initial background status"))?;
            if !matches!(Status, "queued" | "in_progress") {
                return Err(Error("Invalid initial background progress"));
            }
            let Operation = ModelOperationResult {
                Kind: "Operation".into(),
                Origin: ArmillaryServerPorts::Native::Origin(Context, Responses::ResponseFormat)?,
                RemoteId: Value["response"]["id"]
                    .as_str()
                    .ok_or_else(|| Error("Missing initial background ID"))?
                    .into(),
                State: if Status == "queued" {
                    "Queued"
                } else {
                    "Running"
                }
                .into(),
                Cursor: None,
            };
            ArmillaryServerPorts::Gateway::Operations::ValidateProgress(&Operation)?;
            let mut Replay = Replay::New(&Operation, Tools);
            for Frame in Frames {
                Replay.Frame(Frame, Some(Sink)).await?;
            }
            // Every complete frame already read is durable; partial framing bytes
            // are recovered from the last saved provider sequence on GET.
            return Ok(Replay.Operation);
        }
    }
}
