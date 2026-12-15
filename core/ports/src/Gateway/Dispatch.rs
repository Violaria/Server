//! Native adapters retain rendering. Gateway receives only identities and a
//! checked resource grant; this port does not introduce another request compiler.
use crate::{
    CapabilityOutput, EventSink, ModelOutcome, ModelOutput, ResourcePermit, ResourceScheduler,
    Result, SessionContext, ToolSpec,
};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub struct DriverInfo {
    pub Manifest: DriverManifest,
    pub Digest: String,
    pub NativeFormats: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRequestCheck {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub RequestedTier: Option<String>,
    /// Hash of the adapter's effective native body and request option references.
    /// It must exclude diagnostics, clocks and secret contents.
    pub Digest: String,
    pub OutputTokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub SequenceOutputTokens: Option<u64>,
}
impl ModelRequestCheck {
    /// Output tokens one sequence reserves in the context window: the
    /// per-sequence allowance when the request samples several sequences,
    /// else the whole output allowance.
    pub fn ContextOutputTokens(&self) -> u64 {
        match self.SequenceOutputTokens {
            Some(Explicit) => Explicit,
            // Without a separate sequence budget, reserve the output budget.
            None => self.OutputTokens,
        }
    }
    pub fn Validate(&self, Maximum: u64) -> Result<()> {
        if !crate::MemoryIndexContracts::IsDigest(&self.Digest)
            || self.OutputTokens == 0
            || self
                .SequenceOutputTokens
                .is_some_and(|Tokens| Tokens == 0 || Tokens > self.OutputTokens)
            || self.OutputTokens > Maximum
        {
            return Err(super::Invalid(
                "Driver preflight returned an invalid identity or output allowance",
            ));
        }
        Ok(())
    }
}

#[async_trait]
pub trait ModelDispatch: Send + Sync {
    async fn RetrieveOperationGranted(
        &self,
        _Permit: &ResourcePermit,
        _Request: super::Operations::RemoteOperationRequest<'_>,
        _Events: &dyn EventSink,
    ) -> Result<super::Operations::RemoteOperationResult> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Driver cannot retrieve remote inference",
        ))
    }
    async fn CancelOperationGranted(
        &self,
        _Permit: &ResourcePermit,
        _Request: super::Operations::RemoteOperationRequest<'_>,
        _Events: &dyn EventSink,
    ) -> Result<super::Operations::RemoteOperationResult> {
        Err(crate::Fault::New(
            "Model.OperationUnsupported",
            "Driver cannot cancel remote inference",
        ))
    }

    async fn GenerateResultMeasuredGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &crate::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.GenerateMeasuredGranted(Permit, Context, Messages, Tools, Remaining, Events)
            .await
            .map(Into::into)
    }

    /// Usage one context measurement consumes; a backend that meters none
    /// reports no quantities.
    fn MeasurementUsage(&self, _Context: &crate::InferenceContext<'_>) -> Result<GatewayUsage> {
        Ok(super::Accounting::ObservedUsage(None))
    }
    async fn GenerateMeasuredGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &crate::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.GenerateGranted(Permit, Context, Messages, Tools, Remaining, Events)
            .await
    }

    fn Scheduler(&self) -> Arc<ResourceScheduler>;
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo>;
    fn CheckRequest(
        &self,
        Context: &crate::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelRequestCheck>;
    async fn MeasureGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &crate::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement>;
    async fn GenerateGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &crate::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}

#[async_trait]
pub trait CapabilityDispatch: Send + Sync {
    fn RateCharge(&self, Resolved: &ResolvedCapability, Input: &Value)
    -> Result<crate::RateCharge>;
    fn NativeUsage(&self, _Resolved: &ResolvedCapability, Usage: &Value) -> Result<GatewayUsage> {
        Ok(super::Accounting::OpaqueUsage(Usage))
    }
    fn Scheduler(&self) -> Arc<ResourceScheduler>;
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo>;
    fn CheckRequest(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Service: bool,
    ) -> Result<String>;
    async fn InvokeGranted(
        &self,
        Permit: &ResourcePermit,
        Context: Option<&SessionContext>,
        Cancel: &CancellationToken,
        Resolved: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput>;
}

/// Instance discovery has no Session or fabricated model binding.
#[async_trait]
pub trait ProbeDispatch: Send + Sync {
    fn QuotaBounds(&self, _Instance: &BackendInstance) -> Result<Vec<super::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn Scheduler(&self) -> Arc<ResourceScheduler>;
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo>;
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()>;
    /// Usage one probe consumes; a backend that meters none reports no quantities.
    fn Usage(&self, _Instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(super::Accounting::ObservedUsage(None))
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value>;
}
