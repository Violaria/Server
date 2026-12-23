use super::*;
use ArmillaryProtocol::{ModelInferenceResult, ModelOperationResult};
use ArmillaryServerPorts::{Gateway::Operations::RemoteInitialResponse, ModelOutcome};
impl ResponsesDriver {
    pub(super) async fn CreateBackground(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        if !Sink.SupportsRemoteStream() {
            return Err(Fault::New(
                "Model.OperationUnsupported",
                "Background creation requires a durable native response journal",
            ));
        }
        if Request.Body["background"] != true {
            return Err(Error(
                "Background creation requires an explicit frozen mode",
            ));
        }
        if Request
            .Query
            .iter()
            .any(|Query| matches!(Query.Name.as_str(), "stream" | "starting_after"))
        {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Background stream cursor and mode belong to the Runtime",
            ));
        }
        Sink.Emit("Extension.Model.Request", Request.Evidence.clone())
            .await?;
        let Endpoint = crate::ApiUrl(&Context.Instance.Endpoint, "responses");
        // The provider decides when it acknowledges a creation, so the wait for
        // its headers is bounded by the total generation limit in either mode.
        let Wait = InferenceWait(false, &Request);
        let Response = super::Request(&self.Transport, Context, &Endpoint, &Request, Wait).await?;
        if !Response.status().is_success() {
            let Failure = crate::Transport::ResponseFailure(
                &Response,
                Responses::Refusals,
                "Model.Http",
                "Background creation was rejected",
            );
            return Err(crate::Transport::Rejected(Failure, Response).await);
        }
        let Origin = ArmillaryServerPorts::Native::Origin(Context, Responses::ResponseFormat)?;
        let Operation = if Request.Body["stream"] == true {
            self.CreatedStream(Context, Response, &Request.Body["tools"], Sink)
                .await?
        } else {
            let Raw = Wire::New(Context, Response).Text().await?;
            let Value: Value = serde_json::from_str(&Raw)
                .map_err(|_| Error("Invalid background response JSON"))?;
            let Status = Value["status"]
                .as_str()
                .ok_or_else(|| Error("Background response has no status"))?;
            if Value["object"] != "response"
                || !matches!(
                    Status,
                    "queued" | "in_progress" | "completed" | "cancelled" | "failed" | "incomplete"
                )
            {
                return Err(Error("Invalid background create response"));
            }
            let Operation = ModelOperationResult {
                Kind: "Operation".into(),
                Origin,
                RemoteId: Value["id"]
                    .as_str()
                    .ok_or_else(|| Error("Background response has no ID"))?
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
            Sink.RemoteInitial(&RemoteInitialResponse {
                Operation: Operation.clone(),
                Response: Raw,
            })
            .await?;
            Operation
        };
        Ok(ModelOutcome {
            Result: ModelInferenceResult::Operation(Operation),
            OutputTokens: 0,
        })
    }
}
