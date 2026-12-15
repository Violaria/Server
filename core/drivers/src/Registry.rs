//! Native API adapters share dispatch and resource limits, not request semantics.
use crate::HttpTransport;
use ArmillaryProtocol::{
    BackendInstance, ContextMeasurement, DriverManifest, GatewayUsage, Message, ModelBinding,
};
use ArmillaryServerPorts::{
    EventSink, Fault, InferenceContext, LanguageModel, ModelOutcome, ModelOutput, Result,
    SessionContext, ToolSpec,
};
use ArmillaryServerPorts::{
    Gateway::Dispatch::{DriverInfo, ModelDispatch, ModelRequestCheck},
    ResourcePermit,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

#[async_trait]
pub trait ModelDriver: Send + Sync {
    async fn RetrieveOperation(
        &self,
        _Context: &InferenceContext<'_>,
        _Operation: &ArmillaryProtocol::ModelOperationResult,
        _Tools: &[ToolSpec],
        _Remaining: u64,
        _Events: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "Driver cannot retrieve remote inference",
        ))
    }
    async fn CancelOperation(
        &self,
        _Context: &InferenceContext<'_>,
        _Operation: &ArmillaryProtocol::ModelOperationResult,
        _Tools: &[ToolSpec],
        _Remaining: u64,
        _Events: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "Driver cannot cancel remote inference",
        ))
    }
    /// Extended result path; existing drivers keep their single-message contract.
    async fn InferResult(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.Infer(Context, Messages, Tools, Remaining, Events)
            .await
            .map(Into::into)
    }
    async fn InferResultMeasured(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.InferMeasured(Context, Messages, Tools, Remaining, Events)
            .await
            .map(Into::into)
    }

    fn MeasurementUsage(&self) -> ArmillaryProtocol::GatewayUsage {
        ArmillaryProtocol::GatewayUsage {
            ReportedTier: None,
            Quantities: vec![],
            Raw: None,
        }
    }
    /// Called only after the gateway has measured this exact prepared request.
    async fn InferMeasured(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.Infer(Context, Messages, Tools, Remaining, Events)
            .await
    }

    /// Render/check the complete native request without I/O. Use the same Recipe
    /// compiler and rendering path as measure/infer; unknown native fields survive.
    fn Preflight(
        &self,
        _Context: &InferenceContext<'_>,
        _Messages: &[Message],
        _Tools: &[ToolSpec],
        _Remaining: u64,
    ) -> Result<ModelRequestCheck> {
        Err(Fault::New(
            "Model.PreflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Whether this driver can require output to satisfy a JSON Schema.
    fn AcceptsOutputSchema(&self) -> bool {
        false
    }
    /// The native request this driver would send for `context`, compiled
    /// without I/O and with the source of each field. Messages are rendered
    /// at send time and are not part of it.
    fn PreviewRequest(
        &self,
        _Context: &InferenceContext<'_>,
        _Tools: &[ToolSpec],
        _Remaining: u64,
    ) -> Result<crate::Recipes::EffectiveRequest> {
        Err(Fault::New(
            "Model.PreflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Formats explicitly decoded by this adapter; absent support cannot degrade to text.
    fn NativeFormats(&self) -> &'static [&'static str] {
        &[]
    }
    fn Manifest(&self) -> DriverManifest;
    fn ImplementationDigest(&self) -> String;
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()>;
    fn ValidateBinding(&self, Instance: &BackendInstance, Binding: &ModelBinding) -> Result<()>;
    fn ProbeQuotaBounds(
        &self,
        _Instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryServerPorts::Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn ProbeUsage(&self, _Instance: &BackendInstance) -> GatewayUsage {
        GatewayUsage {
            ReportedTier: None,
            Quantities: vec![],
            Raw: None,
        }
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value>;
    // The registry owns the shared resource permit and cancellation. Adapters
    // must not acquire that permit again or retain detached inference work.
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement>;
    async fn Infer(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput>;
}

struct Registered {
    NativeFormats: &'static [&'static str],
    Driver: Arc<dyn ModelDriver>,
    Manifest: DriverManifest,
    Digest: String,
}

pub struct ModelDrivers {
    Entries: BTreeMap<String, Registered>,
    pub Transport: Arc<HttpTransport>,
}

mod Operations;

impl ModelDrivers {
    pub fn WithNativeResponses(
        Transport: Arc<HttpTransport>,
        mut Additional: Vec<Arc<dyn ModelDriver>>,
        Responses: Arc<ArmillaryServerPorts::Native::NativeResponses>,
    ) -> Result<Self> {
        Additional.extend(crate::Native::BuiltIn(&Transport, &Responses));
        Self::New(Transport, Additional)
    }
    pub fn New(Transport: Arc<HttpTransport>, Drivers: Vec<Arc<dyn ModelDriver>>) -> Result<Self> {
        let mut Entries = BTreeMap::new();
        for Driver in Drivers {
            let Manifest = Driver.Manifest();
            ArmillaryProtocol::ValidateDocument("DriverManifest", &json!(Manifest))
                .map_err(|Error| Fault::New("Driver.Manifest", Error))?;
            if !Manifest
                .Capabilities
                .iter()
                .any(|Capability| Capability == "Chat")
            {
                return Err(Fault::New(
                    "Driver.Capability",
                    "Model driver must declare chat capability",
                ));
            }
            let Digest = Driver.ImplementationDigest();
            if Digest.is_empty() || Digest.len() > 256 {
                return Err(Fault::New(
                    "Driver.Digest",
                    "Model driver requires a bounded implementation identity",
                ));
            }
            let Key = Manifest.Id.clone();
            if Entries
                .insert(
                    Key,
                    Registered {
                        NativeFormats: Driver.NativeFormats(),
                        Driver,
                        Manifest,
                        Digest,
                    },
                )
                .is_some()
            {
                return Err(Fault::New(
                    "Driver.Duplicate",
                    "Model driver IDs must be unique",
                ));
            }
        }
        Ok(Self { Entries, Transport })
    }
    fn Entry(&self, Id: &str) -> Result<&Registered> {
        self.Entries.get(Id).ok_or_else(|| {
            Fault::New("Driver.Missing", "Model driver is not registered").Param("Driver", Id)
        })
    }
    pub fn Contains(&self, Id: &str) -> bool {
        self.Entries.contains_key(Id)
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        let Entry = self.Entry(&Context.Instance.Driver)?;
        for Message in Messages {
            ArmillaryServerPorts::Native::ValidateHistory(Context, Message)?;
            if let Some(Native) = &Message.Native
                && Native.Replay == "Exact"
            {
                if !Entry.NativeFormats.contains(&Native.Origin.Format.as_str()) {
                    return Err(Fault::New(
                        "Model.NativeUnsupported",
                        "Driver cannot decode this native continuation format",
                    ));
                }
                ArmillaryServerPorts::Native::ValidateReplay(
                    Context,
                    Message,
                    &Native.Origin.Format,
                )?;
            }
        }
        Ok(())
    }
    pub fn Manifests(&self) -> Vec<DriverManifest> {
        self.Entries
            .values()
            .map(|Entry| Entry.Manifest.clone())
            .collect()
    }
    pub fn ImplementationDigest(&self, Id: &str) -> Result<&str> {
        Ok(&self.Entry(Id)?.Digest)
    }
    pub fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.ResourceGroup.is_empty()
            || Instance.ResourceGroup.len() > ArmillaryServerPorts::Limits::ResourceGroupNameBytes
            || !(1..=ArmillaryServerPorts::Limits::ResourceGroupCapacity)
                .contains(&Instance.MaxConcurrency)
        {
            return Err(Fault::New(
                "Instance.Capacity",
                format!(
                    "Model resource group requires capacity 1..{}",
                    ArmillaryServerPorts::Limits::ResourceGroupCapacity
                ),
            ));
        }
        let Entry = self.Entry(&Instance.Driver)?;
        crate::Recipes::ValidateInstance(&Entry.Manifest, Instance)?;
        Entry.Driver.ValidateInstance(Instance)
    }
    pub fn ValidateBinding(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> Result<()> {
        self.ValidateInstance(Instance)?;
        if Binding.Instance.Id != Instance.Id {
            return Err(Fault::New(
                "Binding.Instance",
                "Model binding does not name the resolved instance",
            ));
        }
        if !Binding
            .Capabilities
            .iter()
            .any(|Capability| Capability == "Chat")
        {
            return Err(Fault::New(
                "Binding.Capability",
                "Model binding must declare chat capability",
            ));
        }
        let Entry = self.Entry(&Instance.Driver)?;
        crate::Recipes::ValidateBinding(&Entry.Manifest, Instance, Binding)?;
        Entry.Driver.ValidateBinding(Instance, Binding)
    }
    pub fn ValidateControls(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ArmillaryServerPorts::ModelControls::ControlValues>,
    ) -> Result<()> {
        self.ValidateBinding(Instance, Binding)?;
        crate::Recipes::ValidateControls(Binding, Controls)
    }
    /// Whether a driver can require output to satisfy a JSON Schema.
    pub fn AcceptsOutputSchema(&self, Driver: &str) -> Result<bool> {
        Ok(self.Entry(Driver)?.Driver.AcceptsOutputSchema())
    }
    /// The native request a driver would send, compiled without dispatch.
    pub fn PreviewRequest(
        &self,
        Context: &InferenceContext<'_>,
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<crate::Recipes::EffectiveRequest> {
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
        self.Entry(&Context.Instance.Driver)?
            .Driver
            .PreviewRequest(Context, Tools, Remaining)
    }
    pub fn ProbeQuotaBounds(
        &self,
        Instance: &BackendInstance,
    ) -> Result<Vec<ArmillaryServerPorts::Gateway::Ledger::QuotaBound>> {
        self.Entry(&Instance.Driver)?
            .Driver
            .ProbeQuotaBounds(Instance)
    }
    pub fn ProbeUsage(&self, Instance: &BackendInstance) -> Result<GatewayUsage> {
        Ok(self.Entry(&Instance.Driver)?.Driver.ProbeUsage(Instance))
    }
    pub async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        self.Entry(&Instance.Driver)?.Driver.Probe(Instance).await
    }
    async fn InferWithPermit(
        &self,
        Permit: &ResourcePermit,
        Request: Inference<'_>,
        Events: &dyn EventSink,
        Measured: bool,
    ) -> Result<ModelOutput> {
        self.InferResultWithPermit(Permit, Request, Events, Measured)
            .await?
            .IntoMessage()
    }
    async fn InferResultWithPermit(
        &self,
        Permit: &ResourcePermit,
        Request: Inference<'_>,
        Events: &dyn EventSink,
        Measured: bool,
    ) -> Result<ModelOutcome> {
        let Inference {
            Context,
            Messages,
            Tools,
            Remaining,
        } = Request;

        self.ValidateHistory(Context, Messages)?;
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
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
            _ = Context.Control.Cancel.cancelled() => Err(Fault::Cancelled()),
            Value = async {
                let Driver=&self.Entry(&Context.Instance.Driver)?.Driver;
                if Measured { Driver.InferResultMeasured(Context,Messages,Tools,Remaining,Events).await }
                else { Driver.InferResult(Context,Messages,Tools,Remaining,Events).await }
            } => Value,
        }?;
        Output.Validate(Context, Remaining)?;
        let Formats = self.Entry(&Context.Instance.Driver)?.NativeFormats;
        for Message in Output.Messages() {
            if Message
                .Native
                .as_ref()
                .is_some_and(|Native| !Formats.contains(&Native.Origin.Format.as_str()))
            {
                return Err(Fault::New(
                    "Model.NativeUnsupported",
                    "Driver returned an undeclared native response format",
                ));
            }
        }
        if let ArmillaryProtocol::ModelInferenceResult::Operation(Result) = &Output.Result
            && !Formats.contains(&Result.Origin.Format.as_str())
        {
            return Err(Fault::New(
                "Model.NativeUnsupported",
                "Driver returned an undeclared operation format",
            ));
        }
        Ok(Output)
    }
    async fn Permit(&self, Context: &InferenceContext<'_>) -> Result<ResourcePermit> {
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
        let Instance = Context.Instance;
        self.Transport
            .Scheduler
            .Acquire(
                &Instance.ResourceGroup,
                Instance.MaxConcurrency,
                &Context.Control.Cancel,
            )
            .await
    }
}

#[async_trait]
impl LanguageModel for ModelDrivers {
    async fn MeasureContext(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        let Context = &Context.Inference();
        self.ValidateHistory(Context, Messages)?;
        let Permit = self.Permit(Context).await?;
        self.MeasureGranted(&Permit, Context, Messages, Tools, Remaining)
            .await
    }
    async fn Generate(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let Context = &Context.Inference();
        self.ValidateHistory(Context, Messages)?;
        let Permit = self.Permit(Context).await?;
        self.GenerateGranted(&Permit, Context, Messages, Tools, Remaining, Events)
            .await
    }
}

#[async_trait]
impl ModelDispatch for ModelDrivers {
    async fn RetrieveOperationGranted(
        &self,
        Permit: &ResourcePermit,
        Request: ArmillaryServerPorts::Gateway::Operations::RemoteOperationRequest<'_>,
        Events: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult> {
        self.RemoteWithPermit(Permit, Request, Events, false).await
    }
    async fn CancelOperationGranted(
        &self,
        Permit: &ResourcePermit,
        Request: ArmillaryServerPorts::Gateway::Operations::RemoteOperationRequest<'_>,
        Events: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult> {
        self.RemoteWithPermit(Permit, Request, Events, true).await
    }

    async fn GenerateResultMeasuredGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        self.InferResultWithPermit(
            Permit,
            Inference {
                Context,
                Messages,
                Tools,
                Remaining,
            },
            Events,
            true,
        )
        .await
    }

    fn MeasurementUsage(
        &self,
        Context: &InferenceContext<'_>,
    ) -> Result<ArmillaryProtocol::GatewayUsage> {
        Ok(self
            .Entry(&Context.Instance.Driver)?
            .Driver
            .MeasurementUsage())
    }
    async fn GenerateMeasuredGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.InferWithPermit(
            Permit,
            Inference {
                Context,
                Messages,
                Tools,
                Remaining,
            },
            Events,
            true,
        )
        .await
    }

    fn Scheduler(&self) -> Arc<ArmillaryServerPorts::ResourceScheduler> {
        self.Transport.Scheduler.clone()
    }
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo> {
        let Entry = self.Entry(Id)?;
        Ok(DriverInfo {
            Manifest: Entry.Manifest.clone(),
            Digest: Entry.Digest.clone(),
            NativeFormats: Entry
                .NativeFormats
                .iter()
                .map(|Format| (*Format).into())
                .collect(),
        })
    }
    fn CheckRequest(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelRequestCheck> {
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
        self.ValidateHistory(Context, Messages)?;
        let Check = self
            .Entry(&Context.Instance.Driver)?
            .Driver
            .Preflight(Context, Messages, Tools, Remaining)?;
        Check.Validate(Remaining.min(Context.Binding.MaxOutputTokens))?;
        Ok(Check)
    }
    async fn MeasureGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        self.ValidateHistory(Context, Messages)?;
        self.ValidateControls(Context.Instance, Context.Binding, Context.Controls)?;
        self.Transport
            .Scheduler
            .ValidatePermit(
                Permit,
                &Context.Instance.ResourceGroup,
                Context.Instance.MaxConcurrency,
            )
            .await?;
        tokio::select! {
            biased;
            _ = Context.Control.Cancel.cancelled() => Err(Fault::Cancelled()),
            Value = self.Entry(&Context.Instance.Driver)?.Driver.Measure(Context, Messages, Tools, Remaining) => Value,
        }
    }
    async fn GenerateGranted(
        &self,
        Permit: &ResourcePermit,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.InferWithPermit(
            Permit,
            Inference {
                Context,
                Messages,
                Tools,
                Remaining,
            },
            Events,
            false,
        )
        .await
    }
}

/// One inference the registry runs under an acquired permit.
struct Inference<'a> {
    Context: &'a InferenceContext<'a>,
    Messages: &'a [Message],
    Tools: &'a [ToolSpec],
    Remaining: u64,
}
