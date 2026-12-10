//! Native adapters retain rendering. Gateway receives only identities and a
//! checked resource grant; this port does not introduce another request compiler.
use crate::{
    CapabilityOutput, EventSink, ModelOutcome, ModelOutput, ResourceScheduler, Result,
    SessionContext, ToolSpec, resources::ResourcePermit,
};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub struct DriverInfo {
    pub manifest: DriverManifest,
    pub digest: String,
    pub nativeFormats: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRequestCheck {
    /// Hash of the adapter's effective native body and request option references.
    /// It must exclude diagnostics, clocks and secret contents.
    pub digest: String,
    pub outputTokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequenceOutputTokens: Option<u64>,
}
impl ModelRequestCheck {
    /// Output tokens one sequence reserves in the context window: the
    /// per-sequence allowance when the request samples several sequences,
    /// else the whole output allowance.
    pub fn contextOutputTokens(&self) -> u64 {
        self.sequenceOutputTokens.unwrap_or(self.outputTokens)
    }
    pub fn validate(&self, maximum: u64) -> Result<()> {
        if !crate::memoryIndex::isDigest(&self.digest)
            || self.outputTokens == 0
            || self
                .sequenceOutputTokens
                .is_some_and(|tokens| tokens == 0 || tokens > self.outputTokens)
            || self.outputTokens > maximum
        {
            return Err(super::invalid(
                "Driver preflight returned an invalid identity or output allowance",
            ));
        }
        Ok(())
    }
}

#[async_trait]
pub trait ModelDispatch: Send + Sync {
    async fn retrieveOperationGranted(
        &self,
        _permit: &ResourcePermit,
        _request: super::operations::RemoteOperationRequest<'_>,
        _events: &dyn EventSink,
    ) -> Result<super::operations::RemoteOperationResult> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Driver cannot retrieve remote inference",
        ))
    }
    async fn cancelOperationGranted(
        &self,
        _permit: &ResourcePermit,
        _request: super::operations::RemoteOperationRequest<'_>,
        _events: &dyn EventSink,
    ) -> Result<super::operations::RemoteOperationResult> {
        Err(crate::Fault::new(
            "model.operationUnsupported",
            "Driver cannot cancel remote inference",
        ))
    }

    async fn generateResultMeasuredGranted(
        &self,
        permit: &ResourcePermit,
        context: &crate::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.generateMeasuredGranted(permit, context, messages, tools, remaining, events)
            .await
            .map(Into::into)
    }

    /// Usage one context measurement consumes; a backend that meters none
    /// reports no quantities.
    fn measurementUsage(&self, _context: &crate::InferenceContext<'_>) -> Result<GatewayUsage> {
        Ok(super::accounting::observedUsage(None))
    }
    async fn generateMeasuredGranted(
        &self,
        permit: &ResourcePermit,
        context: &crate::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.generateGranted(permit, context, messages, tools, remaining, events)
            .await
    }

    fn scheduler(&self) -> Arc<ResourceScheduler>;
    fn driverInfo(&self, id: &str) -> Result<DriverInfo>;
    fn checkRequest(
        &self,
        context: &crate::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ModelRequestCheck>;
    async fn measureGranted(
        &self,
        permit: &ResourcePermit,
        context: &crate::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement>;
    async fn generateGranted(
        &self,
        permit: &ResourcePermit,
        context: &crate::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}

#[async_trait]
pub trait CapabilityDispatch: Send + Sync {
    fn nativeUsage(&self, _resolved: &ResolvedCapability, usage: &Value) -> Result<GatewayUsage> {
        Ok(super::accounting::opaqueUsage(usage))
    }
    fn scheduler(&self) -> Arc<ResourceScheduler>;
    fn driverInfo(&self, id: &str) -> Result<DriverInfo>;
    fn checkRequest(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        service: bool,
    ) -> Result<String>;
    async fn invokeGranted(
        &self,
        permit: &ResourcePermit,
        context: Option<&SessionContext>,
        cancel: &CancellationToken,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput>;
}

/// Instance discovery has no Session or fabricated model binding.
#[async_trait]
pub trait ProbeDispatch: Send + Sync {
    fn quotaBounds(&self, _instance: &BackendInstance) -> Result<Vec<super::ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn scheduler(&self) -> Arc<ResourceScheduler>;
    fn driverInfo(&self, id: &str) -> Result<DriverInfo>;
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()>;
    /// Usage one probe consumes; a backend that meters none reports no quantities.
    fn usage(&self, _instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(super::accounting::observedUsage(None))
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value>;
}
