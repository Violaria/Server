//! Dispatch of an approved, revalidated tool call. Its journal owns durable state.
use crate::{
    Attempts::{self, Outcome, ReceiptPort},
    Fault, Result,
};
use ArmillaryProtocol::{ToolCall, ToolDefinition, ToolPreview, ToolResult};
use serde_json::json;
use std::future::Future;

pub struct PreparedCall<'a> {
    pub Call: &'a ToolCall,
    pub Definition: &'a ToolDefinition,
    pub Preview: Option<&'a ToolPreview>,
}

pub trait ExecutionPort: Sync {
    fn BeforeDriver(&self) -> impl Future<Output = Result<()>> + Send;
    fn Invoke(
        &self,
        Prepared: &PreparedCall<'_>,
    ) -> impl Future<Output = Result<ToolResult>> + Send;
    fn RequiresReconciliation(&self, Definition: &ToolDefinition) -> bool;
}

pub type Completion = Outcome<ToolResult, Option<Fault>>;

pub fn FailureResult(Call: &ToolCall, Error: Fault) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Error": Error}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}

pub fn ValidateResult(
    Call: &ToolCall,
    Preview: Option<&ToolPreview>,
    Result: ToolResult,
) -> crate::Result<ToolResult> {
    if Result.CallId != Call.Id || Result.Name != Call.Name {
        return Err(Fault::New(
            "Tool.ResultMismatch",
            "Executor returned a different call identity",
        ));
    }
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result))
        .map_err(|Error| Fault::New("Tool.InvalidResult", Error))?;
    if (!Result.IsError && Preview.is_some() && Result.Receipt.is_none())
        || Result
            .Receipt
            .as_ref()
            .is_some_and(|Receipt| Some(Receipt.Preview()) != Preview)
    {
        return Err(Fault::New(
            "Tool.ReceiptMismatch",
            "Result does not confirm the prepared change",
        ));
    }
    Ok(Result)
}

impl PreparedCall<'_> {
    pub async fn Dispatch(
        &self,
        Port: &(impl ExecutionPort + ReceiptPort<Self, Reply = ToolResult, Error = Fault>),
    ) -> Result<Completion> {
        if self.Definition.Name != self.Call.Name {
            return Err(Fault::New(
                "Tool.CallConflict",
                "The prepared tool name changed",
            ));
        }
        if let Some(Preview) = self.Preview {
            crate::ValidatePreview(Preview)?;
        }
        Attempts::Dispatch(Port, self, async {
            Port.BeforeDriver().await?;
            let Outcome = Port
                .Invoke(self)
                .await
                .and_then(|Result| ValidateResult(self.Call, self.Preview, Result));
            match Outcome {
                Ok(Result) => Ok((Result, None)),
                Err(Error) if Port.RequiresReconciliation(self.Definition) => Err(Fault::New(
                    "Tool.EffectUnknown",
                    "Tool ended without a confirmed effect result",
                )
                .Param("CallId", self.Call.Id.clone())
                .Param("Cause", Error.Code)),
                Err(Error) => Ok((FailureResult(self.Call, Error.clone()), Some(Error))),
            }
        })
        .await
    }
}
