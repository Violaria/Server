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
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Error": Error}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}

impl PreparedCall<'_> {
    fn ValidateResult(&self, Result: ToolResult) -> crate::Result<ToolResult> {
        if Result.CallId != self.Call.Id || Result.Name != self.Call.Name {
            return Err(Fault::New(
                "Tool.ResultMismatch",
                "Executor returned a different call identity",
            ));
        }
        ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result))
            .map_err(|Error| Fault::New("Tool.InvalidResult", Error))?;
        if (!Result.IsError && self.Preview.is_some() && Result.Receipt.is_none())
            || Result
                .Receipt
                .as_ref()
                .is_some_and(|Receipt| Some(Receipt.Preview()) != self.Preview)
        {
            return Err(Fault::New(
                "Tool.ReceiptMismatch",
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
                return Err(Fault::New(
                    "Tool.EffectUnknown",
                    "Tool ended without a confirmed effect result",
                )
                .Param("CallId", self.Call.Id.clone())
                .Param("Cause", Error.Code));
            }
            Err(Error) => (FailureResult(self.Call, Error.clone()), Some(Error)),
        };
        Port.Record(&Result).await?;
        Ok(Completion::Executed { Result, Failure })
    }
}
