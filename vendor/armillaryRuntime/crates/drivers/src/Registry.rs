//! Native API adapters share dispatch and resource limits, not request semantics.
use crate::HttpTransport;
use ArmillaryCore::{
    EventSink, Fault, InferenceContext, LanguageModel, ModelOutcome, ModelOutput, Result,
    SessionContext, ToolSpec,
};
use ArmillaryCore::{
    ResourcePermit,
    Gateway::Dispatch::{DriverInfo, ModelDispatch, ModelRequestCheck},
};
use ArmillaryProtocol::{
    BackendInstance, ContextMeasurement, DriverManifest, GatewayUsage, Message, ModelBinding,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

#[async_trait]
pub trait ModelDriver: Send + Sync {
    async fn retrieveOperation(
        &self,
        _context: &InferenceContext<'_>,
        _operation: &ArmillaryProtocol::ModelOperationResult,
        _tools: &[ToolSpec],
        _remaining: u64,
        _events: &dyn EventSink,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteOperationResult> {
        Err(Fault::new(
            "model.operationUnsupported",
            "Driver cannot retrieve remote inference",
        ))
    }
    async fn cancelOperation(
        &self,
        _context: &InferenceContext<'_>,
        _operation: &ArmillaryProtocol::ModelOperationResult,
        _tools: &[ToolSpec],
        _remaining: u64,
        _events: &dyn EventSink,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteOperationResult> {
        Err(Fault::new(
            "model.operationUnsupported",
            "Driver cannot cancel remote inference",
        ))
    }
    /// Extended result path; existing drivers keep their single-message contract.
    async fn inferResult(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.infer(context, messages, tools, remaining, events)
            .await
            .map(Into::into)
    }
    async fn inferResultMeasured(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.inferMeasured(context, messages, tools, remaining, events)
            .await
            .map(Into::into)
    }

    fn measurementUsage(&self) -> ArmillaryProtocol::GatewayUsage {
        ArmillaryProtocol::GatewayUsage {
            quantities: vec![],
            raw: None,
        }
    }
    /// Called only after the gateway has measured this exact prepared request.
    async fn inferMeasured(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.infer(context, messages, tools, remaining, events)
            .await
    }

    /// Render/check the complete native request without I/O. Use the same Recipe
    /// compiler and rendering path as measure/infer; unknown native fields survive.
    fn preflight(
        &self,
        _context: &InferenceContext<'_>,
        _messages: &[Message],
        _tools: &[ToolSpec],
        _remaining: u64,
    ) -> Result<ModelRequestCheck> {
        Err(Fault::new(
            "model.preflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Whether this driver can require output to satisfy a JSON Schema.
    fn acceptsOutputSchema(&self) -> bool {
        false
    }
    /// The native request this driver would send for `context`, compiled
    /// without I/O and with the source of each field. Messages are rendered
    /// at send time and are not part of it.
    fn previewRequest(
        &self,
        _context: &InferenceContext<'_>,
        _tools: &[ToolSpec],
        _remaining: u64,
    ) -> Result<crate::Recipes::EffectiveRequest> {
        Err(Fault::new(
            "model.preflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Formats explicitly decoded by this adapter; absent support cannot degrade to text.
    fn nativeFormats(&self) -> &'static [&'static str] {
        &[]
    }
    fn manifest(&self) -> DriverManifest;
    fn implementationDigest(&self) -> String;
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()>;
    fn validateBinding(&self, instance: &BackendInstance, binding: &ModelBinding) -> Result<()>;
    fn probeQuotaBounds(
        &self,
        _instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryCore::Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn probeUsage(&self, _instance: &BackendInstance) -> GatewayUsage {
        GatewayUsage {
            quantities: vec![],
            raw: None,
        }
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value>;
    // The registry owns the shared resource permit and cancellation. Adapters
    // must not acquire that permit again or retain detached inference work.
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement>;
    async fn infer(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}

struct Registered {
    nativeFormats: &'static [&'static str],
    driver: Arc<dyn ModelDriver>,
    manifest: DriverManifest,
    digest: String,
}

pub struct ModelDrivers {
    entries: BTreeMap<String, Registered>,
    pub transport: Arc<HttpTransport>,
}

mod Operations;

impl ModelDrivers {
    pub fn withNativeResponses(
        transport: Arc<HttpTransport>,
        mut additional: Vec<Arc<dyn ModelDriver>>,
        responses: Arc<ArmillaryCore::Native::NativeResponses>,
    ) -> Result<Self> {
        additional.extend(crate::Native::builtIn(&transport, &responses));
        Self::new(transport, additional)
    }
    pub fn new(transport: Arc<HttpTransport>, drivers: Vec<Arc<dyn ModelDriver>>) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for driver in drivers {
            let manifest = driver.manifest();
            ArmillaryProtocol::ValidateDocument("DriverManifest", &json!(manifest))
                .map_err(|error| Fault::new("driver.manifest", error))?;
            if !manifest
                .capabilities
                .iter()
                .any(|capability| capability == "chat")
            {
                return Err(Fault::new(
                    "driver.capability",
                    "Model driver must declare chat capability",
                ));
            }
            let digest = driver.implementationDigest();
            if digest.is_empty() || digest.len() > 256 {
                return Err(Fault::new(
                    "driver.digest",
                    "Model driver requires a bounded implementation identity",
                ));
            }
            let key = manifest.id.clone();
            if entries
                .insert(
                    key,
                    Registered {
                        nativeFormats: driver.nativeFormats(),
                        driver,
                        manifest,
                        digest,
                    },
                )
                .is_some()
            {
                return Err(Fault::new(
                    "driver.duplicate",
                    "Model driver IDs must be unique",
                ));
            }
        }
        Ok(Self { entries, transport })
    }
    fn entry(&self, id: &str) -> Result<&Registered> {
        self.entries.get(id).ok_or_else(|| {
            Fault::new("driver.missing", "Model driver is not registered").param("driver", id)
        })
    }
    pub fn contains(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        let entry = self.entry(&context.instance.driver)?;
        for message in messages {
            ArmillaryCore::Native::validateHistory(context, message)?;
            if let Some(native) = &message.native
                && native.replay == "exact"
            {
                if !entry.nativeFormats.contains(&native.origin.format.as_str()) {
                    return Err(Fault::new(
                        "model.nativeUnsupported",
                        "Driver cannot decode this native continuation format",
                    ));
                }
                ArmillaryCore::Native::validateReplay(context, message, &native.origin.format)?;
            }
        }
        Ok(())
    }
    pub fn manifests(&self) -> Vec<DriverManifest> {
        self.entries
            .values()
            .map(|entry| entry.manifest.clone())
            .collect()
    }
    pub fn implementationDigest(&self, id: &str) -> Result<&str> {
        Ok(&self.entry(id)?.digest)
    }
    pub fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.resourceGroup.is_empty()
            || instance.resourceGroup.len() > ArmillaryCore::Limits::RESOURCE_GROUP_NAME_BYTES
            || !(1..=ArmillaryCore::Limits::RESOURCE_GROUP_CAPACITY)
                .contains(&instance.maxConcurrency)
        {
            return Err(Fault::new(
                "instance.capacity",
                format!(
                    "Model resource group requires capacity 1..{}",
                    ArmillaryCore::Limits::RESOURCE_GROUP_CAPACITY
                ),
            ));
        }
        let entry = self.entry(&instance.driver)?;
        crate::Recipes::validateInstance(&entry.manifest, instance)?;
        entry.driver.validateInstance(instance)
    }
    pub fn validateBinding(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> Result<()> {
        self.validateInstance(instance)?;
        if binding.instance.id != instance.id || binding.instance.revision != instance.revision {
            return Err(Fault::new(
                "binding.instance",
                "Model binding does not match the resolved instance revision",
            ));
        }
        if !binding
            .capabilities
            .iter()
            .any(|capability| capability == "chat")
        {
            return Err(Fault::new(
                "binding.capability",
                "Model binding must declare chat capability",
            ));
        }
        let entry = self.entry(&instance.driver)?;
        crate::Recipes::validateBinding(&entry.manifest, instance, binding)?;
        entry.driver.validateBinding(instance, binding)
    }
    pub fn validateControls(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
        controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    ) -> Result<()> {
        self.validateBinding(instance, binding)?;
        crate::Recipes::validateControls(binding, controls)
    }
    /// Whether a driver can require output to satisfy a JSON Schema.
    pub fn acceptsOutputSchema(&self, driver: &str) -> Result<bool> {
        Ok(self.entry(driver)?.driver.acceptsOutputSchema())
    }
    /// The native request a driver would send, compiled without dispatch.
    pub fn previewRequest(
        &self,
        context: &InferenceContext<'_>,
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<crate::Recipes::EffectiveRequest> {
        self.validateControls(context.instance, context.binding, context.controls)?;
        self.entry(&context.instance.driver)?
            .driver
            .previewRequest(context, tools, remaining)
    }
    pub fn probeQuotaBounds(
        &self,
        instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryCore::Gateway::Ledger::QuotaBound>> {
        self.entry(&instance.driver)?
            .driver
            .probeQuotaBounds(instance)
    }
    pub fn probeUsage(&self, instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(self.entry(&instance.driver)?.driver.probeUsage(instance))
    }
    pub async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        self.entry(&instance.driver)?.driver.probe(instance).await
    }
    async fn inferWithPermit(
        &self,
        permit: &ResourcePermit,
        request: Inference<'_>,
        events: &dyn EventSink,
        measured: bool,
    ) -> Result<ModelOutput> {
        self.inferResultWithPermit(permit, request, events, measured)
            .await?
            .intoMessage()
    }
    async fn inferResultWithPermit(
        &self,
        permit: &ResourcePermit,
        request: Inference<'_>,
        events: &dyn EventSink,
        measured: bool,
    ) -> Result<ModelOutcome> {
        let Inference {
            context,
            messages,
            tools,
            remaining,
        } = request;

        self.validateHistory(context, messages)?;
        self.validateControls(context.instance, context.binding, context.controls)?;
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
            _ = context.control.cancel.cancelled() => Err(Fault::cancelled()),
            value = async {
                let driver=&self.entry(&context.instance.driver)?.driver;
                if measured { driver.inferResultMeasured(context,messages,tools,remaining,events).await }
                else { driver.inferResult(context,messages,tools,remaining,events).await }
            } => value,
        }?;
        output.validate(context, remaining)?;
        let formats = self.entry(&context.instance.driver)?.nativeFormats;
        for message in output.messages() {
            if message
                .native
                .as_ref()
                .is_some_and(|native| !formats.contains(&native.origin.format.as_str()))
            {
                return Err(Fault::new(
                    "model.nativeUnsupported",
                    "Driver returned an undeclared native response format",
                ));
            }
        }
        if let ArmillaryProtocol::ModelInferenceResult::Operation(result) = &output.result
            && !formats.contains(&result.origin.format.as_str())
        {
            return Err(Fault::new(
                "model.nativeUnsupported",
                "Driver returned an undeclared operation format",
            ));
        }
        Ok(output)
    }
    async fn permit(&self, context: &InferenceContext<'_>) -> Result<ResourcePermit> {
        self.validateControls(context.instance, context.binding, context.controls)?;
        let instance = context.instance;
        self.transport
            .scheduler
            .acquire(
                &instance.resourceGroup,
                instance.maxConcurrency,
                &context.control.cancel,
            )
            .await
    }
}

#[async_trait]
impl LanguageModel for ModelDrivers {
    async fn measureContext(
        &self,
        context: &SessionContext,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement> {
        let context = &context.inference();
        self.validateHistory(context, messages)?;
        let permit = self.permit(context).await?;
        self.measureGranted(&permit, context, messages, tools, remaining)
            .await
    }
    async fn generate(
        &self,
        context: &SessionContext,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let context = &context.inference();
        self.validateHistory(context, messages)?;
        let permit = self.permit(context).await?;
        self.generateGranted(&permit, context, messages, tools, remaining, events)
            .await
    }
}

#[async_trait]
impl ModelDispatch for ModelDrivers {
    async fn retrieveOperationGranted(
        &self,
        permit: &ResourcePermit,
        request: ArmillaryCore::Gateway::Operations::RemoteOperationRequest<'_>,
        events: &dyn EventSink,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteOperationResult> {
        self.remoteWithPermit(permit, request, events, false).await
    }
    async fn cancelOperationGranted(
        &self,
        permit: &ResourcePermit,
        request: ArmillaryCore::Gateway::Operations::RemoteOperationRequest<'_>,
        events: &dyn EventSink,
    ) -> Result<ArmillaryCore::Gateway::Operations::RemoteOperationResult> {
        self.remoteWithPermit(permit, request, events, true).await
    }

    async fn generateResultMeasuredGranted(
        &self,
        permit: &ResourcePermit,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.inferResultWithPermit(
            permit,
            Inference {
                context,
                messages,
                tools,
                remaining,
            },
            events,
            true,
        )
        .await
    }

    fn measurementUsage(
        &self,
        context: &InferenceContext<'_>,
    ) -> Result<ArmillaryProtocol::GatewayUsage> {
        Ok(self
            .entry(&context.instance.driver)?
            .driver
            .measurementUsage())
    }
    async fn generateMeasuredGranted(
        &self,
        permit: &ResourcePermit,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.inferWithPermit(
            permit,
            Inference {
                context,
                messages,
                tools,
                remaining,
            },
            events,
            true,
        )
        .await
    }

    fn scheduler(&self) -> Arc<ArmillaryCore::ResourceScheduler> {
        self.transport.scheduler.clone()
    }
    fn driverInfo(&self, id: &str) -> Result<DriverInfo> {
        let entry = self.entry(id)?;
        Ok(DriverInfo {
            manifest: entry.manifest.clone(),
            digest: entry.digest.clone(),
            nativeFormats: entry
                .nativeFormats
                .iter()
                .map(|format| (*format).into())
                .collect(),
        })
    }
    fn checkRequest(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ModelRequestCheck> {
        self.validateControls(context.instance, context.binding, context.controls)?;
        self.validateHistory(context, messages)?;
        let check = self
            .entry(&context.instance.driver)?
            .driver
            .preflight(context, messages, tools, remaining)?;
        check.validate(remaining.min(context.binding.maxOutputTokens))?;
        Ok(check)
    }
    async fn measureGranted(
        &self,
        permit: &ResourcePermit,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement> {
        self.validateHistory(context, messages)?;
        self.validateControls(context.instance, context.binding, context.controls)?;
        self.transport
            .scheduler
            .validatePermit(
                permit,
                &context.instance.resourceGroup,
                context.instance.maxConcurrency,
            )
            .await?;
        tokio::select! {
            biased;
            _ = context.control.cancel.cancelled() => Err(Fault::cancelled()),
            value = self.entry(&context.instance.driver)?.driver.measure(context, messages, tools, remaining) => value,
        }
    }
    async fn generateGranted(
        &self,
        permit: &ResourcePermit,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.inferWithPermit(
            permit,
            Inference {
                context,
                messages,
                tools,
                remaining,
            },
            events,
            false,
        )
        .await
    }
}

/// One inference the registry runs under an acquired permit.
struct Inference<'a> {
    context: &'a InferenceContext<'a>,
    messages: &'a [Message],
    tools: &'a [ToolSpec],
    remaining: u64,
}
