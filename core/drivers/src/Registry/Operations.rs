//! Existing scheduler permits also bound remote retrieval and cancellation.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    RemoteOperationRequest, RemoteOperationResult, ValidateProgress,
};
impl ModelDrivers {
    pub(super) async fn RemoteWithPermit(
        &self,
        Permit: &ResourcePermit,
        Request: RemoteOperationRequest<'_>,
        Events: &dyn EventSink,
        Cancel: bool,
    ) -> Result<RemoteOperationResult> {
        let RemoteOperationRequest {
            Context,
            Operation,
            Tools,
            RemainingTokens,
        } = Request;
        let Context = &Context.Inference();
        ValidateProgress(Operation)?;
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
        let Entry = self.Entry(&Context.Instance.Driver)?;
        if !Entry
            .NativeFormats
            .contains(&Operation.Origin.Format.as_str())
            || ArmillaryServerPorts::Native::Origin(Context, &Operation.Origin.Format)?
                != Operation.Origin
        {
            return Err(Fault::New(
                "Model.NativeUnsupported",
                "Remote operation origin differs from its frozen request",
            ));
        }
        self.Transport
            .Scheduler
            .ValidatePermit(
                Permit,
                &Context.Instance.ResourceGroup,
                Context.Instance.MaxConcurrency,
            )
            .await?;
        let Output = tokio::select! {
            biased;
            _ = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
            Result = async {
                if Cancel { Entry.Driver.CancelOperation(Context, Operation, Tools, RemainingTokens, Events).await }
                else { Entry.Driver.RetrieveOperation(Context, Operation, Tools, RemainingTokens, Events).await }
            } => Result?,
        };
        match &Output {
            RemoteOperationResult::Pending {
                Operation: Next,
                Response,
            } => {
                ArmillaryServerPorts::Gateway::Operations::ValidateSuccessor(
                    &ArmillaryServerPorts::Gateway::Operations::RemoteOperation {
                        AttemptId: String::new(),
                        Operation: Operation.clone(),
                        CancelReason: None,
                        UpdatedAtUnixMs: 0,
                    },
                    Next,
                )?;
                CheckRaw(Response)?;
            }
            RemoteOperationResult::Completed(Completion) => {
                ModelOutcome::from(ModelOutput {
                    Message: Completion.Output.Message.clone(),
                    OutputTokens: Completion.Output.OutputTokens,
                })
                .Validate(Context, RemainingTokens)?;
                if Completion.Receipt.Origin != Operation.Origin
                    || Completion.Receipt.RemoteId != Operation.RemoteId
                    || !matches!(
                        Completion.Receipt.State.as_str(),
                        "Completed" | "Incomplete"
                    )
                {
                    return Err(Fault::New(
                        "Model.NativeUnsupported",
                        "Completion changed remote identity or state",
                    ));
                }
                if Completion
                    .Output
                    .Message
                    .Native
                    .as_ref()
                    .is_some_and(|Native| {
                        !Entry.NativeFormats.contains(&Native.Origin.Format.as_str())
                    })
                {
                    return Err(Fault::New(
                        "Model.NativeUnsupported",
                        "Undeclared completion format",
                    ));
                }
                ArmillaryServerPorts::Gateway::ValidateUsage(&Completion.Receipt.Usage)?;
                CheckRaw(&Completion.Receipt.Response)?;
            }
            RemoteOperationResult::Terminated {
                Origin,
                RemoteId,
                State,
                Response,
                Usage,
            } => {
                if Origin != &Operation.Origin
                    || RemoteId != &Operation.RemoteId
                    || !matches!(
                        State.as_str(),
                        "Completed" | "Incomplete" | "Cancelled" | "Failed"
                    )
                {
                    return Err(Fault::New(
                        "Model.NativeUnsupported",
                        "Termination changed remote identity or state",
                    ));
                }
                ArmillaryServerPorts::Gateway::ValidateUsage(Usage)?;
                CheckRaw(Response)?;
            }
        }
        Ok(Output)
    }
}
fn CheckRaw(Value: &str) -> Result<()> {
    if Value.is_empty() || Value.len() > ArmillaryServerPorts::Limits::NativeRawResponseBytes {
        return Err(Fault::New(
            "Model.NativeLimit",
            "Remote receipt exceeds its byte bound",
        ));
    }
    Ok(())
}
