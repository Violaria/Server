//! Lookup/cancellation stay on the frozen Responses instance and remote identity.
use super::*;
use ArmillaryProtocol::ModelOperationResult;
use ArmillaryServerPorts::{Gateway::Operations::RemoteOperationResult, ModelOutput, ToolSpec};

impl ResponsesDriver {
    pub(super) async fn OperationRequest(
        &self,
        Context: &InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
        Cancel: bool,
    ) -> Result<RemoteOperationResult> {
        ArmillaryServerPorts::Gateway::Operations::ValidateProgress(Operation)?;
        if ArmillaryServerPorts::Native::Origin(Context, Responses::ResponseFormat)?
            != Operation.Origin
            || matches!(Operation.RemoteId.as_str(), "." | "..")
        {
            return Err(Error(
                "Remote operation belongs to a different inference origin",
            ));
        }
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Effective = self.Prepare(
            Context.Instance,
            Context.Binding,
            Context.Controls,
            Tools,
            Remaining,
            Some(Context),
        )?;
        if Cancel
            && Operation.Cursor.is_some()
            && let Some(Receipt) = self
                .CachedStreamTerminal(Operation, &Effective.Body["tools"], Events)
                .await?
        {
            Events.Usage(&Receipt.Usage).await?;
            return Ok(RemoteOperationResult::Terminated {
                Origin: Receipt.Origin,
                RemoteId: Receipt.RemoteId,
                State: Receipt.State,
                Response: Receipt.Response,
                Usage: Receipt.Usage,
            });
        }
        if !Cancel && Operation.Cursor.is_some() {
            return self
                .ResumeStream(Context, Operation, &Effective, Events)
                .await;
        }
        let Initial = Events.RemoteInitialResponse(Operation).await?;
        let CachedTerminal = match Initial {
            Some(Raw) => {
                let Value: Value = serde_json::from_str(&Raw)
                    .map_err(|_| Error("Invalid saved initial response"))?;
                if matches!(
                    Value["status"].as_str(),
                    Some("completed" | "failed" | "cancelled" | "incomplete")
                ) {
                    Some(Raw)
                } else {
                    None
                }
            }
            None => None,
        };
        let Raw = if let Some(Raw) = CachedTerminal {
            Raw
        } else {
            let mut Endpoint =
                reqwest::Url::parse(&crate::ApiUrl(&Context.Instance.Endpoint, "responses"))
                    .map_err(|_| Error("Invalid native operation endpoint"))?;
            {
                let mut Path = Endpoint
                    .path_segments_mut()
                    .map_err(|_| Error("Invalid native operation path"))?;
                Path.pop_if_empty().push(&Operation.RemoteId);
                if Cancel {
                    Path.push("cancel");
                }
            }
            let Client = self.Transport.ClientFor(Endpoint.as_str());
            let mut Builder = if Cancel {
                Client.post(Endpoint.clone()).json(&json!({}))
            } else {
                Client.get(Endpoint.clone())
            };
            if let Some(Secret) = self.Transport.Secret(Context.Instance).await? {
                Builder = Builder.bearer_auth(Secret);
            }
            let Request = Builder
                .build()
                .map_err(|_| Error("Cannot encode native operation request"))?;
            let Request = self
                .Transport
                .ApplyModelOptions(Request, &Effective)
                .await?;
            let Idle = Idle(Context)?;
            let Response = tokio::select! {
                biased;
                _ = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
                Result = tokio::time::timeout(Idle, Client.execute(Request)) =>
                    Result.map_err(|_| Fault::New("Model.IdleTimeout", "Native operation did not return headers"))?
                        .map_err(|Error| crate::Transport::RequestFailure(Error, "Model.Unavailable", "Native operation endpoint could not be reached"))?,
            };
            if !Response.status().is_success() {
                return Err(crate::Transport::ResponseFailure(
                    &Response,
                    Responses::Refusals,
                    "Model.Http",
                    "Native operation request was rejected",
                ));
            }
            Wire::New(Context, Response).Text().await?
        };
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid native operation JSON"))?;
        if Value["object"] != "response"
            || Value["id"].as_str() != Some(Operation.RemoteId.as_str())
        {
            return Err(Error("Native operation response changed identity"));
        }
        let Status = Value["status"]
            .as_str()
            .ok_or_else(|| Error("Native operation status is absent"))?;
        if matches!(Status, "queued" | "in_progress") {
            if (Operation.State == "Running" && Status == "queued")
                || Value.get("error").is_some_and(|Value| !Value.is_null())
            {
                return Err(Error(
                    "Native operation returned inconsistent pending progress",
                ));
            }
            let mut Next = Operation.clone();
            Next.State = if Status == "queued" {
                "Queued"
            } else {
                "Running"
            }
            .into();
            return Ok(RemoteOperationResult::Pending {
                Operation: Next,
                Response: Raw,
            });
        }
        // A cancellation may race successful completion. Preserve its cost/raw
        // response but never turn this cleanup call into executable output.
        if (Cancel && Status == "completed")
            || matches!(Status, "cancelled" | "failed")
            || (Status == "incomplete"
                && Value["incomplete_details"]["reason"] != "max_output_tokens")
        {
            let Usage = crate::Usage::ResponsesWithTools(&Value);
            Events.Usage(&Usage).await?;
            return Ok(RemoteOperationResult::Terminated {
                Origin: Operation.Origin.clone(),
                RemoteId: Operation.RemoteId.clone(),
                State: super::Responses::RemoteState(Status).into(),
                Response: Raw,
                Usage,
            });
        }
        let Receipt = ArmillaryServerPorts::Gateway::Operations::RemoteTermination {
            Origin: Operation.Origin.clone(),
            RemoteId: Operation.RemoteId.clone(),
            State: super::Responses::RemoteState(Status).into(),
            Response: Raw.clone(),
            Usage: crate::Usage::ResponsesWithTools(&Value),
        };
        let mut Parser = super::ResponsesStream::Responses::New(&Effective.Body["tools"]);
        Parser.Response(Raw, Events).await?;
        let (mut Message, OutputTokens, Payload) = Parser.Finish()?;
        super::ResponsesTools::PublishMedia(&self.Responses, Context, &mut Message, &Payload)
            .await?;
        let Message = self
            .Responses
            .Capture(Context, Message, Responses::ResponseFormat, &Payload)
            .await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            ArmillaryServerPorts::Gateway::Operations::RemoteCompletion {
                Output: ModelOutput {
                    Message,
                    OutputTokens,
                },
                Receipt,
            },
        )))
    }
}
