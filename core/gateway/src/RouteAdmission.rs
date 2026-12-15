//! Astra admissible(): ask the same capability and native questions of
//! every candidate before resource admission. Rendering stays with the adapter.
use crate::*;
use ArmillaryServerPorts::{
    Gateway::Dispatch::{CapabilityDispatch, ModelDispatch, ModelRequestCheck},
    InferenceOwner, InferenceScope, SessionContext, ToolSpec,
};
mod Remote;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn Refused(Reason: GatewayRejection, Code: &str) -> Fault {
    Fault::New(
        "Gateway.CandidateRejected",
        "Candidate does not support this inference request",
    )
    .Param("Reason", json!(Reason))
    .Param("Cause", Code)
}
pub fn Rejection(Error: &Fault) -> GatewayRejection {
    // A fault that carries no rejection reason did not come from a candidate check: the candidate counts as unready.
    serde_json::from_value(Error.Params["Reason"].clone()).unwrap_or(GatewayRejection::Unready)
}
fn NativeFailure(Error: Fault) -> Fault {
    let Reason = if Error.Code.starts_with("Model.Native") {
        GatewayRejection::Continuation
    } else if Error.Code.contains("Profile") {
        GatewayRejection::NativeProfile
    } else if Error.Code.contains("Context") || Error.Code.starts_with("Budget.") {
        GatewayRejection::Context
    } else if Error.Code.ends_with(".PreflightUnsupported")
        || Error.Code == "Driver.Missing"
        || Error.Code.ends_with(".DriverChanged")
    {
        GatewayRejection::Unready
    } else if Error.Code.contains("Capability") {
        GatewayRejection::Capability
    } else {
        GatewayRejection::Parameters
    };
    Refused(Reason, &Error.Code)
}
fn Common(
    Target: &GatewayFrozenTarget,
    Policy: &GatewayPolicy,
    Requirements: &GatewayNativeRequirements,
) -> Result<()> {
    ValidateDocument("GatewayFrozenTarget", &json!(Target))
        .map_err(|_| Invalid("Frozen candidate does not match the protocol"))?;
    ValidateDocument("GatewayNativeRequirements", &json!(Requirements)).map_err(Invalid)?;
    ValidateDocument("GatewayPolicy", &json!(Policy)).map_err(Invalid)?;
    let Instance = InstancePolicy(Target);
    if !Instance.Enabled {
        return Err(Refused(
            GatewayRejection::Disabled,
            "Gateway.InstanceDisabled",
        ));
    }
    // A policy belongs to an instance ID and serves every revision of it.
    if Instance.Instance.Id != TargetIdentity(Target).Instance.Id {
        return Err(Invalid("Candidate policy does not own its instance"));
    }
    Ok(())
}

/// Queue bounds of one fixed-target admission.
pub struct FixedQueue {
    pub MaxQueueMs: u64,
    pub MaxQueued: u64,
}
/// Admission terms of a fixed target: a binding, capability or instance that
/// no Route maps.
pub struct FixedAdmission {
    pub InstancePolicy: GatewayInstancePolicy,
    pub Policy: GatewayPolicy,
    /// The published instance policy revision, recorded in the route decision.
    pub Published: Option<VersionRef>,
}
/// The fixed-target rule. The call is admitted to exactly its own instance:
/// one attempt and no alternative endpoint. An instance without a published
/// policy is enabled.
pub fn FixedAdmission(
    Instance: &VersionRef,
    Published: Option<GatewayInstancePolicy>,
    Queue: FixedQueue,
) -> FixedAdmission {
    let Reference = Published
        .as_ref()
        .map(|Policy| Version(&Policy.Id, Policy.Revision));
    // An instance without a published policy is admitted under the fixed rule stated above.
    let InstancePolicy = Published.unwrap_or_else(|| GatewayInstancePolicy {
        Id: "fixed".into(),
        Revision: 1,
        Instance: ConfigRef {
            Id: Instance.Id.clone(),
        },
        Enabled: true,
        Rate: None,
        QuotaGroup: None,
        Circuit: None,
        Probe: None,
    });
    let Policy = GatewayPolicy {
        Id: "fixed".into(),
        Revision: 1,
        Retry: GatewayRetryPolicy {
            MaxAttempts: 1,
            AllowFallback: false,
            BackoffMs: None,
        },
        MaxQueueMs: Queue.MaxQueueMs,
        MaxQueued: Queue.MaxQueued,
    };
    FixedAdmission {
        InstancePolicy,
        Policy,
        Published: Reference,
    }
}

/// An owned request cannot be edited between measurement and generation.
/// Uses of a provider tool assumed for a cost quota when its declaration sets no limit.
pub const ProviderToolUses: u64 = 5;
pub struct PreparedModel {
    pub(crate) Backend: Arc<dyn ModelDispatch>,
    pub(crate) Scope: InferenceScope,
    pub(crate) OriginalRequest:
        Option<ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest>,
    pub(crate) Messages: Vec<Message>,
    pub(crate) Tools: Vec<ToolSpec>,
    pub(crate) Check: ModelRequestCheck,
    pub(crate) InputDigest: String,
    pub(crate) Target: GatewayTargetIdentity,
    pub(crate) Policy: GatewayPolicy,
    pub(crate) Frozen: GatewayFrozenTarget,
    pub(crate) Requirements: GatewayNativeRequirements,
    pub(crate) Measurement: std::sync::Mutex<Option<ContextMeasurement>>,
}
pub struct ModelInput<'a> {
    pub Owner: InferenceOwner<'a>,
    pub Messages: &'a [Message],
    pub Tools: &'a [ToolSpec],
    pub Remaining: u64,
}

/// Every candidate is checked by the same adapter-backed path. Rejections carry
/// stable reasons; raw provider parameters are never copied into error messages.
pub struct ModelPool {
    pub Admissions: Vec<CandidateAdmission>,
    pub Prepared: BTreeMap<String, PreparedModel>,
}
impl ModelPool {
    pub fn EffectiveRequestDigests(&self) -> BTreeMap<String, String> {
        self.Prepared
            .iter()
            .map(|(Id, Prepared)| (Id.clone(), Prepared.Check.Digest.clone()))
            .collect()
    }
}
pub fn AdmitModelRoute(
    Backend: Arc<dyn ModelDispatch>,
    Snapshot: &GatewayRouteSnapshot,
    Input: ModelInput<'_>,
) -> Result<ModelPool> {
    ValidateSnapshot(Snapshot)?;
    let mut Pool = ModelPool {
        Admissions: vec![],
        Prepared: BTreeMap::new(),
    };
    for Target in &Snapshot.Targets {
        let Id = TargetId(Target).to_owned();
        let Outcome = match Target {
            GatewayFrozenTarget::Model(Target) => PreparedModel::Admit(
                Backend.clone(),
                Target,
                &Snapshot.Policy,
                &Snapshot.Route.Requirements,
                ModelInput {
                    Owner: Input.Owner,
                    Messages: Input.Messages,
                    Tools: Input.Tools,
                    Remaining: Input.Remaining,
                },
            ),
            _ => Err(Refused(GatewayRejection::Capability, "Model.TargetKind")),
        };
        let Reason = match Outcome {
            Ok(Value) => {
                Pool.Prepared.insert(Id.clone(), Value);
                None
            }
            Err(Error) => Some(Rejection(&Error)),
        };
        Pool.Admissions.push(CandidateAdmission {
            Id,
            Rejection: Reason,
        });
    }
    Ok(Pool)
}
/// The same static requirements apply during a model change and live admission.
pub fn CheckModelRequirements(
    Binding: &ModelBinding,
    Requirements: &GatewayNativeRequirements,
    Info: &ArmillaryServerPorts::Gateway::Dispatch::DriverInfo,
) -> Result<()> {
    if Requirements.EmbeddingFingerprint.is_some()
        || Requirements.Capabilities.iter().any(|Capability| {
            !Binding.Capabilities.contains(Capability)
                || !Info.Manifest.Capabilities.contains(Capability)
        })
    {
        return Err(Refused(GatewayRejection::Capability, "Model.Capability"));
    }
    if !Requirements.Profiles.is_empty()
        && Binding
            .Recipe
            .as_ref()
            .map(|Options| &Options.Profile)
            .is_none_or(|Profile| !Requirements.Profiles.contains(Profile))
    {
        return Err(Refused(GatewayRejection::NativeProfile, "Model.Profile"));
    }
    if Requirements
        .ContinuationFormats
        .iter()
        .any(|Format| !Info.NativeFormats.contains(Format))
    {
        return Err(Refused(
            GatewayRejection::Continuation,
            "Model.NativeFormat",
        ));
    }
    if Requirements
        .MinimumContextTokens
        .is_some_and(|Tokens| Binding.ContextTokens < Tokens)
    {
        return Err(Refused(GatewayRejection::Context, "Model.ContextCapacity"));
    }
    Ok(())
}
impl PreparedModel {
    pub fn Admit(
        Backend: Arc<dyn ModelDispatch>,
        Target: &GatewayFrozenModelTarget,
        Policy: &GatewayPolicy,
        Requirements: &GatewayNativeRequirements,
        Input: ModelInput<'_>,
    ) -> Result<Self> {
        let Frozen = GatewayFrozenTarget::Model(Target.clone());
        Common(&Frozen, Policy, Requirements)?;
        let Identity = TargetIdentity(&Frozen);
        let Info = Backend
            .DriverInfo(&Identity.Driver)
            .map_err(NativeFailure)?;
        if Info.Digest != Target.DriverDigest {
            return Err(Refused(GatewayRejection::Unready, "Model.DriverChanged"));
        }
        CheckModelRequirements(&Target.Model.Binding, Requirements, &Info)?;
        if matches!(Input.Owner, InferenceOwner::Call(_))
            && Identity.Profile.as_deref() == Some("Background")
        {
            // A direct call has no Session to recover a background operation into.
            return Err(Refused(GatewayRejection::NativeProfile, "Model.Profile"));
        }
        let Scope = Input
            .Owner
            .WithModel(&Target.Model.Binding, &Target.Model.Instance);
        let Check = Backend
            .CheckRequest(
                &Scope.Inference(),
                Input.Messages,
                Input.Tools,
                Input.Remaining,
            )
            .map_err(NativeFailure)?;
        Check.Validate(Input.Remaining.min(Target.Model.Binding.MaxOutputTokens))?;
        if Check.ContextOutputTokens() > Target.Model.Binding.ContextTokens {
            return Err(Refused(GatewayRejection::Context, "Model.ContextCapacity"));
        }
        let (OriginalRequest, InputDigest) = match Input.Owner {
            InferenceOwner::Session(Context) => {
                let Request = ArmillaryServerPorts::Inference::ModelRequest {
                    Context,
                    Messages: Input.Messages,
                    Tools: Input.Tools,
                    RemainingTokens: Input.Remaining,
                };
                (
                    (Identity.Profile.as_deref() == Some("Background")
                        || Identity.Driver == "Armillary")
                        .then(|| {
                            ArmillaryServerPorts::Gateway::Operations::RemoteModelRequest::Capture(
                                Request,
                            )
                        }),
                    Request.Digest(),
                )
            }
            InferenceOwner::Call(Call) => (
                None,
                ArmillaryServerPorts::StableJson::Digest(&serde_json::json!({
                    "Call": Call.CallId, "Principal": Call.PrincipalId, "System": Call.System,
                    "Controls": Call.Controls, "Messages": Input.Messages, "Tools": Input.Tools,
                    "Remaining": Input.Remaining,
                })),
            ),
        };
        let Prepared = Self {
            Backend,
            Scope,
            OriginalRequest,
            Messages: Input.Messages.to_vec(),
            Tools: Input.Tools.to_vec(),
            Check,
            InputDigest,
            Target: Identity,
            Policy: Policy.clone(),
            Frozen,
            Requirements: Requirements.clone(),
            Measurement: std::sync::Mutex::new(None),
        };
        Prepared.Recheck()?;
        Ok(Prepared)
    }
    pub fn ModelSelection(
        &self,
    ) -> Option<&ArmillaryServerPorts::Gateway::Selection::ModelSelection> {
        self.Scope.Inference().GatewaySelection
    }
    /// The Session of a background operation; only a Session can own one.
    pub(crate) fn RemoteSession(&self) -> Result<&SessionContext> {
        self.Scope.BoundSession().ok_or_else(|| {
            Fault::New(
                "Model.OperationUnsupported",
                "Only a Session owns a background model operation",
            )
        })
    }
    pub fn Target(&self) -> &GatewayTargetIdentity {
        &self.Target
    }
    pub fn RequestDigest(&self) -> &str {
        &self.InputDigest
    }
    pub fn EffectiveRequestDigest(&self) -> &str {
        &self.Check.Digest
    }
    pub fn RequestedTier(&self) -> Option<String> {
        self.Check.RequestedTier.clone()
    }
    pub fn OutputTokens(&self) -> u64 {
        self.Check.OutputTokens
    }
    /// The most uses of each priced kind of provider tool this request
    /// declares, by usage metric: the declaration's `max_uses`, or
    /// `ProviderToolUses` where the provider takes no limit.
    pub fn ProviderToolUses(&self) -> std::collections::BTreeMap<String, u64> {
        let Context = self.Scope.Inference();
        let mut Uses = std::collections::BTreeMap::new();
        if Context.ModelTools == ArmillaryServerPorts::NativeTools::ModelToolMode::Disabled {
            return Uses;
        }
        for Tool in Context.Binding.Parameters["tools"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let Some(Fields) = Tool.as_object() else {
                continue;
            };
            let Name = Fields
                .get("name")
                .or_else(|| Fields.get("type"))
                .and_then(serde_json::Value::as_str)
                .or_else(|| Fields.keys().next().map(String::as_str))
                .unwrap_or_default();
            let Metric = if Name.starts_with("web_search")
                || ["googleSearch", "google_search", "deepseek_web_search"].contains(&Name)
            {
                "WebSearch"
            } else if Name.starts_with("web_fetch")
                || ["urlContext", "url_context", "deepseek_read_url"].contains(&Name)
            {
                "WebFetch"
            } else if Name == "code_execution" {
                "CodeExecution"
            } else if Name == "x_search" {
                "XSearch"
            } else if Name == "code_interpreter" {
                // OpenAI bills each container session the code interpreter opens.
                "CodeContainers"
            } else {
                continue;
            };
            let Limit = match Fields.get("max_uses").and_then(serde_json::Value::as_u64) {
                Some(Explicit) => Explicit,
                // Use the tool budget when no call limit was requested.
                None => ProviderToolUses,
            };
            *Uses.entry(Metric.to_owned()).or_default() += Limit;
        }
        Uses
    }
    pub(crate) fn Recheck(&self) -> Result<()> {
        if self.Backend.DriverInfo(&self.Target.Driver)?.Digest != self.Target.DriverDigest
            || self.Backend.CheckRequest(
                &self.Scope.Inference(),
                &self.Messages,
                &self.Tools,
                self.Check.OutputTokens,
            )? != self.Check
        {
            return Err(Fault::New(
                "Gateway.RequestChanged",
                "Native request or driver changed after admission",
            ));
        }
        Ok(())
    }
}

pub struct PreparedCapability {
    pub(crate) Backend: Arc<dyn CapabilityDispatch>,
    pub(crate) Resolved: ResolvedCapability,
    pub(crate) Context: Option<SessionContext>,
    pub(crate) Cancel: CancellationToken,
    pub(crate) Input: serde_json::Value,
    pub(crate) Digest: String,
    pub(crate) InputDigest: String,
    pub(crate) Target: GatewayTargetIdentity,
    pub(crate) Policy: GatewayPolicy,
    pub(crate) Frozen: GatewayFrozenTarget,
    pub(crate) Requirements: GatewayNativeRequirements,
}
pub struct CapabilityInput<'a> {
    pub Context: Option<&'a SessionContext>,
    pub Cancel: &'a CancellationToken,
    pub Value: &'a serde_json::Value,
}
pub struct CapabilityPool {
    pub Admissions: Vec<CandidateAdmission>,
    pub Prepared: BTreeMap<String, PreparedCapability>,
}
impl CapabilityPool {
    pub fn EffectiveRequestDigests(&self) -> BTreeMap<String, String> {
        self.Prepared
            .iter()
            .map(|(Id, Prepared)| (Id.clone(), Prepared.Digest.clone()))
            .collect()
    }
}
pub fn AdmitCapabilityRoute(
    Backend: Arc<dyn CapabilityDispatch>,
    Snapshot: &GatewayRouteSnapshot,
    Input: CapabilityInput<'_>,
) -> Result<CapabilityPool> {
    ValidateSnapshot(Snapshot)?;
    let mut Pool = CapabilityPool {
        Admissions: vec![],
        Prepared: BTreeMap::new(),
    };
    for Target in &Snapshot.Targets {
        let Id = TargetId(Target).to_owned();
        let Outcome = match Target {
            GatewayFrozenTarget::Capability(Target) => PreparedCapability::Admit(
                Backend.clone(),
                Target,
                &Snapshot.Policy,
                &Snapshot.Route.Requirements,
                CapabilityInput {
                    Context: Input.Context,
                    Cancel: Input.Cancel,
                    Value: Input.Value,
                },
            ),
            _ => Err(Refused(
                GatewayRejection::Capability,
                "Capability.TargetKind",
            )),
        };
        let Reason = match Outcome {
            Ok(Value) => {
                Pool.Prepared.insert(Id.clone(), Value);
                None
            }
            Err(Error) => Some(Rejection(&Error)),
        };
        Pool.Admissions.push(CandidateAdmission {
            Id,
            Rejection: Reason,
        });
    }
    Ok(Pool)
}
impl PreparedCapability {
    pub fn Admit(
        Backend: Arc<dyn CapabilityDispatch>,
        Target: &GatewayFrozenCapabilityTarget,
        Policy: &GatewayPolicy,
        Requirements: &GatewayNativeRequirements,
        Input: CapabilityInput<'_>,
    ) -> Result<Self> {
        let Frozen = GatewayFrozenTarget::Capability(Target.clone());
        Common(&Frozen, Policy, Requirements)?;
        let Identity = TargetIdentity(&Frozen);
        let Resolved = &Target.Capability;
        let Info = Backend
            .DriverInfo(&Identity.Driver)
            .map_err(NativeFailure)?;
        if Info.Digest != Resolved.DriverDigest {
            return Err(Refused(
                GatewayRejection::Unready,
                "Capability.DriverChanged",
            ));
        }
        if Requirements.Capabilities.iter().any(|Capability| {
            Capability != &Resolved.Capability.Id
                || !Info.Manifest.Capabilities.contains(Capability)
        }) {
            return Err(Refused(GatewayRejection::Capability, "Capability.Mismatch"));
        }
        if !Requirements.Profiles.is_empty()
            || !Requirements.ContinuationFormats.is_empty()
            || Requirements.MinimumContextTokens.is_some()
        {
            return Err(Refused(
                GatewayRejection::NativeProfile,
                "Capability.ModelRequirement",
            ));
        }
        if Requirements
            .EmbeddingFingerprint
            .as_ref()
            .is_some_and(|Fingerprint| Identity.EmbeddingFingerprint.as_ref() != Some(Fingerprint))
        {
            return Err(Refused(
                GatewayRejection::EmbeddingFingerprint,
                "Memory.IndexInvalid",
            ));
        }
        let Digest = Backend
            .CheckRequest(Resolved, Input.Value, Input.Context.is_none())
            .map_err(NativeFailure)?;
        Ok(Self {
            Backend,
            Resolved: Resolved.clone(),
            Context: Input.Context.cloned(),
            Cancel: // A call outside a Session has no Run control; it is cancelled by its own token.
Input
                .Context.map_or_else(|| Input.Cancel.clone(), |Context| Context.Control.Cancel.clone()),
            Input: Input.Value.clone(),
            Digest,
            InputDigest: ArmillaryServerPorts::StableJson::Digest(
                &json!({"Context":Input.Context.map(|Context|(&Context.Snapshot,&Context.SessionId,&Context.RunId,&Context.WorkspaceId)),"Input":Input.Value}),
            ),
            Target: Identity,
            Policy: Policy.clone(),
            Frozen,
            Requirements: Requirements.clone(),
        })
    }
    pub fn Target(&self) -> &GatewayTargetIdentity {
        &self.Target
    }
    pub fn RequestDigest(&self) -> &str {
        &self.InputDigest
    }
    pub fn EffectiveRequestDigest(&self) -> &str {
        &self.Digest
    }
    pub(crate) fn Recheck(&self) -> Result<()> {
        if self.Backend.DriverInfo(&self.Target.Driver)?.Digest != self.Target.DriverDigest
            || self
                .Backend
                .CheckRequest(&self.Resolved, &self.Input, self.Context.is_none())?
                != self.Digest
        {
            return Err(Fault::New(
                "Gateway.RequestChanged",
                "Capability request or driver changed after admission",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn NativeFailureNamesTheRejectionOfEachFaultFamily() {
        let Expected = [
            ("Model.NativeContinuation", GatewayRejection::Continuation),
            ("Model.PreflightUnsupported", GatewayRejection::Unready),
            ("Capability.PreflightUnsupported", GatewayRejection::Unready),
            ("Capability.DriverChanged", GatewayRejection::Unready),
            ("Driver.Missing", GatewayRejection::Unready),
            ("Capability.Unavailable", GatewayRejection::Capability),
            ("Budget.Exhausted", GatewayRejection::Context),
            ("Request.Invalid", GatewayRejection::Parameters),
        ];
        for (Code, Reason) in Expected {
            let Fault = NativeFailure(Fault::New(Code, "refused"));
            assert_eq!(Fault.Params["Reason"], json!(Reason), "{Code}");
        }
    }
}
