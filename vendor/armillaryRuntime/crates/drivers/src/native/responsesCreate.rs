use super::*;
use armillaryCore::{ModelOutcome, gateway::operations::RemoteInitialResponse};
use armillaryProtocol::{ModelInferenceResult, ModelOperationResult};
impl ResponsesDriver {
    pub(super) async fn createBackground(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        if !sink.supportsRemoteStream() {
            return Err(Fault::new(
                "model.operationUnsupported",
                "Background creation requires a durable native response journal",
            ));
        }
        if request.body["background"] != true {
            return Err(error(
                "Background creation requires an explicit frozen mode",
            ));
        }
        if request
            .query
            .iter()
            .any(|query| matches!(query.name.as_str(), "stream" | "starting_after"))
        {
            return Err(Fault::new(
                "model.parameterOwned",
                "Background stream cursor and mode belong to the Runtime",
            ));
        }
        sink.emit("extension.model.request", request.evidence.clone())
            .await?;
        let endpoint = crate::apiUrl(&context.instance.endpoint, "responses");
        // The provider decides when it acknowledges a creation, so the wait for
        // its headers is bounded by the total generation limit in either mode.
        let wait = inferenceWait(false, &request);
        let response = super::request(&self.transport, context, &endpoint, &request, wait).await?;
        if !response.status().is_success() {
            return Err(crate::transport::responseFailure(
                &response,
                responses::REFUSALS,
                "model.http",
                "Background creation was rejected",
            ));
        }
        let origin = armillaryCore::native::origin(context, responses::FORMAT)?;
        let operation = if request.body["stream"] == true {
            self.createdStream(context, response, &request.body["tools"], sink)
                .await?
        } else {
            let raw = Wire::new(context, response).text().await?;
            let value: Value = serde_json::from_str(&raw)
                .map_err(|_| error("Invalid background response JSON"))?;
            let status = value["status"]
                .as_str()
                .ok_or_else(|| error("Background response has no status"))?;
            if value["object"] != "response"
                || !matches!(
                    status,
                    "queued" | "in_progress" | "completed" | "cancelled" | "failed" | "incomplete"
                )
            {
                return Err(error("Invalid background create response"));
            }
            let operation = ModelOperationResult {
                kind: "operation".into(),
                origin,
                remoteId: value["id"]
                    .as_str()
                    .ok_or_else(|| error("Background response has no ID"))?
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
            sink.remoteInitial(&RemoteInitialResponse {
                operation: operation.clone(),
                response: raw,
            })
            .await?;
            operation
        };
        Ok(ModelOutcome {
            result: ModelInferenceResult::Operation(operation),
            outputTokens: 0,
        })
    }
}
