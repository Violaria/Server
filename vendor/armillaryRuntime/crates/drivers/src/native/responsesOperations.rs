//! Lookup/cancellation stay on the frozen Responses instance and remote identity.
use super::*;
use armillaryCore::{ModelOutput, ToolSpec, gateway::operations::RemoteOperationResult};
use armillaryProtocol::ModelOperationResult;

impl ResponsesDriver {
    pub(super) async fn operationRequest(
        &self,
        context: &InferenceContext<'_>,
        operation: &ModelOperationResult,
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
        cancel: bool,
    ) -> Result<RemoteOperationResult> {
        armillaryCore::gateway::operations::validateProgress(operation)?;
        if armillaryCore::native::origin(context, responses::FORMAT)? != operation.origin
            || matches!(operation.remoteId.as_str(), "." | "..")
        {
            return Err(error(
                "Remote operation belongs to a different inference origin",
            ));
        }
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let effective = self.prepare(
            context.instance,
            context.binding,
            context.controls,
            tools,
            remaining,
            Some(context),
        )?;
        if cancel
            && operation.cursor.is_some()
            && let Some(receipt) = self
                .cachedStreamTerminal(operation, &effective.body["tools"], events)
                .await?
        {
            events.usage(&receipt.usage).await?;
            return Ok(RemoteOperationResult::Terminated {
                origin: receipt.origin,
                remoteId: receipt.remoteId,
                state: receipt.state,
                response: receipt.response,
                usage: receipt.usage,
            });
        }
        if !cancel && operation.cursor.is_some() {
            return self
                .resumeStream(context, operation, &effective, events)
                .await;
        }
        let initial = events.remoteInitialResponse(operation).await?;
        let cachedTerminal = match initial {
            Some(raw) => {
                let value: Value = serde_json::from_str(&raw)
                    .map_err(|_| error("Invalid saved initial response"))?;
                if matches!(
                    value["status"].as_str(),
                    Some("completed" | "failed" | "cancelled" | "incomplete")
                ) {
                    Some(raw)
                } else {
                    None
                }
            }
            None => None,
        };
        let raw = if let Some(raw) = cachedTerminal {
            raw
        } else {
            let mut endpoint =
                reqwest::Url::parse(&crate::apiUrl(&context.instance.endpoint, "responses"))
                    .map_err(|_| error("Invalid native operation endpoint"))?;
            {
                let mut path = endpoint
                    .path_segments_mut()
                    .map_err(|_| error("Invalid native operation path"))?;
                path.pop_if_empty().push(&operation.remoteId);
                if cancel {
                    path.push("cancel");
                }
            }
            let client = self.transport.clientFor(endpoint.as_str());
            let mut builder = if cancel {
                client.post(endpoint.clone()).json(&json!({}))
            } else {
                client.get(endpoint.clone())
            };
            if let Some(secret) = self.transport.secret(context.instance).await? {
                builder = builder.bearer_auth(secret);
            }
            let request = builder
                .build()
                .map_err(|_| error("Cannot encode native operation request"))?;
            let request = self
                .transport
                .applyModelOptions(request, &effective)
                .await?;
            let idle = idle(context)?;
            let response = tokio::select! {
                biased;
                _ = context.control.cancel.cancelled() => return Err(Fault::cancelled()),
                result = tokio::time::timeout(idle, client.execute(request)) =>
                    result.map_err(|_| Fault::new("model.idleTimeout", "Native operation did not return headers"))?
                        .map_err(|error| crate::transport::requestFailure(error, "model.unavailable", "Native operation endpoint could not be reached"))?,
            };
            if !response.status().is_success() {
                return Err(crate::transport::responseFailure(
                    &response,
                    responses::REFUSALS,
                    "model.http",
                    "Native operation request was rejected",
                ));
            }
            Wire::new(context, response).text().await?
        };
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid native operation JSON"))?;
        if value["object"] != "response"
            || value["id"].as_str() != Some(operation.remoteId.as_str())
        {
            return Err(error("Native operation response changed identity"));
        }
        let status = value["status"]
            .as_str()
            .ok_or_else(|| error("Native operation status is absent"))?;
        if matches!(status, "queued" | "in_progress") {
            if (operation.state == "running" && status == "queued")
                || value.get("error").is_some_and(|value| !value.is_null())
            {
                return Err(error(
                    "Native operation returned inconsistent pending progress",
                ));
            }
            let mut next = operation.clone();
            next.state = if status == "queued" {
                "queued"
            } else {
                "running"
            }
            .into();
            return Ok(RemoteOperationResult::Pending {
                operation: next,
                response: raw,
            });
        }
        // A cancellation may race successful completion. Preserve its cost/raw
        // response but never turn this cleanup call into executable output.
        if (cancel && status == "completed")
            || matches!(status, "cancelled" | "failed")
            || (status == "incomplete"
                && value["incomplete_details"]["reason"] != "max_output_tokens")
        {
            let usage = crate::usage::responsesWithTools(&value);
            events.usage(&usage).await?;
            return Ok(RemoteOperationResult::Terminated {
                origin: operation.origin.clone(),
                remoteId: operation.remoteId.clone(),
                state: status.into(),
                response: raw,
                usage,
            });
        }
        let receipt = armillaryCore::gateway::operations::RemoteTermination {
            origin: operation.origin.clone(),
            remoteId: operation.remoteId.clone(),
            state: status.into(),
            response: raw.clone(),
            usage: crate::usage::responsesWithTools(&value),
        };
        let mut parser = super::responsesStream::Responses::new(&effective.body["tools"]);
        parser.response(raw, events).await?;
        let (mut message, outputTokens, payload) = parser.finish()?;
        super::responsesTools::publishMedia(&self.responses, context, &mut message, &payload)
            .await?;
        let message = self
            .responses
            .capture(context, message, responses::FORMAT, &payload)
            .await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            armillaryCore::gateway::operations::RemoteCompletion {
                output: ModelOutput {
                    message,
                    outputTokens,
                },
                receipt,
            },
        )))
    }
}
