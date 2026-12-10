//! Dispatch of an approved, revalidated tool call. Its journal owns durable state.
use crate::{Fault, Result};
use ArmillaryProtocol::{ToolCall, ToolDefinition, ToolPreview, ToolResult};
use serde_json::json;
use std::future::Future;

pub struct PreparedCall<'a> {
    pub Call: &'a ToolCall,
    pub Definition: &'a ToolDefinition,
    pub Preview: Option<&'a ToolPreview>,
}

pub trait ExecutionPort: Sync {
    /// The journal atomically verifies authority and either records the attempt or returns its result.
    fn Begin(
        &self,
        Prepared: &PreparedCall<'_>,
    ) -> impl Future<Output = Result<Option<ToolResult>>> + Send;
    fn BeforeDriver(&self) -> impl Future<Output = Result<()>> + Send;
    fn Invoke(
        &self,
        Prepared: &PreparedCall<'_>,
    ) -> impl Future<Output = Result<ToolResult>> + Send;
    fn RequiresReconciliation(&self, Definition: &ToolDefinition) -> bool;
    fn Record(&self, Result: &ToolResult) -> impl Future<Output = crate::Result<()>> + Send;
}

pub enum Completion {
    Replay(ToolResult),
    Executed {
        Result: ToolResult,
        Failure: Option<Fault>,
    },
}

pub fn FailureResult(Call: &ToolCall, Error: Fault) -> ToolResult {
    ToolResult {
        skill: None,
        callId: Call.id.clone(),
        name: Call.name.clone(),
        content: json!({"error": Error}),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}

impl PreparedCall<'_> {
    fn ValidateResult(&self, Result: ToolResult) -> crate::Result<ToolResult> {
        if Result.callId != self.Call.id || Result.name != self.Call.name {
            return Err(Fault::new(
                "tool.resultMismatch",
                "Executor returned a different call identity",
            ));
        }
        ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result))
            .map_err(|Error| Fault::new("tool.invalidResult", Error))?;
        if (!Result.isError && self.Preview.is_some() && Result.receipt.is_none())
            || Result
                .receipt
                .as_ref()
                .is_some_and(|Receipt| Some(Receipt.Preview()) != self.Preview)
        {
            return Err(Fault::new(
                "tool.receiptMismatch",
                "Result does not confirm the prepared change",
            ));
        }
        Ok(Result)
    }

    pub async fn Dispatch(&self, Port: &impl ExecutionPort) -> Result<Completion> {
        if let Some(Saved) = Port.Begin(self).await? {
            return Ok(Completion::Replay(Saved));
        }
        Port.BeforeDriver().await?;
        let Outcome = Port
            .Invoke(self)
            .await
            .and_then(|Result| self.ValidateResult(Result));
        let (Result, Failure) = match Outcome {
            Ok(Result) => (Result, None),
            Err(Error) if Port.RequiresReconciliation(self.Definition) => {
                return Err(Fault::new(
                    "tool.effectUnknown",
                    "Tool ended without a confirmed effect result",
                )
                .param("callId", self.Call.id.clone())
                .param("cause", Error.code));
            }
            Err(Error) => (FailureResult(self.Call, Error.clone()), Some(Error)),
        };
        Port.Record(&Result).await?;
        Ok(Completion::Executed { Result, Failure })
    }
}
