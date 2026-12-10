//! Existing scheduler permits also bound remote retrieval and cancellation.
use super::*;
use armillaryCore::gateway::operations::{
    RemoteOperationRequest, RemoteOperationResult, validateProgress,
};
impl ModelDrivers {
    pub(super) async fn remoteWithPermit(
        &self,
        permit: &ResourcePermit,
        request: RemoteOperationRequest<'_>,
        events: &dyn EventSink,
        cancel: bool,
    ) -> Result<RemoteOperationResult> {
        let RemoteOperationRequest {
            context,
            operation,
            tools,
            remainingTokens,
        } = request;
        let context = &context.inference();
        validateProgress(operation)?;
        self.validateControls(context.instance, context.binding, context.controls)?;
        let entry = self.entry(&context.instance.driver)?;
        if !entry
            .nativeFormats
            .contains(&operation.origin.format.as_str())
            || armillaryCore::native::origin(context, &operation.origin.format)? != operation.origin
        {
            return Err(Fault::new(
                "model.nativeUnsupported",
                "Remote operation origin differs from its frozen request",
            ));
        }
        self.transport
            .scheduler
            .validatePermit(
                permit,
                &context.instance.resourceGroup,
                context.instance.maxConcurrency,
            )
            .await?;
        let output = tokio::select! {
            biased;
            _ = context.control.cancel.cancelled() => return Err(Fault::cancelled()),
            result = async {
                if cancel { entry.driver.cancelOperation(context, operation, tools, remainingTokens, events).await }
                else { entry.driver.retrieveOperation(context, operation, tools, remainingTokens, events).await }
            } => result?,
        };
        match &output {
            RemoteOperationResult::Pending {
                operation: next,
                response,
            } => {
                armillaryCore::gateway::operations::validateSuccessor(
                    &armillaryCore::gateway::operations::RemoteOperation {
                        attemptId: String::new(),
                        operation: operation.clone(),
                        cancelReason: None,
                        updatedAtUnixMs: 0,
                    },
                    next,
                )?;
                checkRaw(response)?;
            }
            RemoteOperationResult::Completed(completion) => {
                ModelOutcome::from(ModelOutput {
                    message: completion.output.message.clone(),
                    outputTokens: completion.output.outputTokens,
                })
                .validate(context, remainingTokens)?;
                if completion.receipt.origin != operation.origin
                    || completion.receipt.remoteId != operation.remoteId
                    || !matches!(
                        completion.receipt.state.as_str(),
                        "completed" | "incomplete"
                    )
                {
                    return Err(Fault::new(
                        "model.nativeUnsupported",
                        "Completion changed remote identity or state",
                    ));
                }
                if completion
                    .output
                    .message
                    .native
                    .as_ref()
                    .is_some_and(|native| {
                        !entry.nativeFormats.contains(&native.origin.format.as_str())
                    })
                {
                    return Err(Fault::new(
                        "model.nativeUnsupported",
                        "Undeclared completion format",
                    ));
                }
                armillaryCore::gateway::validateUsage(&completion.receipt.usage)?;
                checkRaw(&completion.receipt.response)?;
            }
            RemoteOperationResult::Terminated {
                origin,
                remoteId,
                state,
                response,
                usage,
            } => {
                if origin != &operation.origin
                    || remoteId != &operation.remoteId
                    || !matches!(
                        state.as_str(),
                        "completed" | "incomplete" | "cancelled" | "failed"
                    )
                {
                    return Err(Fault::new(
                        "model.nativeUnsupported",
                        "Termination changed remote identity or state",
                    ));
                }
                armillaryCore::gateway::validateUsage(usage)?;
                checkRaw(response)?;
            }
        }
        Ok(output)
    }
}
fn checkRaw(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > armillaryCore::limits::NATIVE_RAW_RESPONSE_BYTES {
        return Err(Fault::new(
            "model.nativeLimit",
            "Remote receipt exceeds its byte bound",
        ));
    }
    Ok(())
}
