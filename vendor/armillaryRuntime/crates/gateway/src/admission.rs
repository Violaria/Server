//! Astra admissible(): ask the same locality, capability and native questions of
//! every candidate before resource admission. Rendering stays with the adapter.
use crate::*;
use armillaryCore::{
    InferenceOwner, InferenceScope, SessionContext, ToolSpec,
    gateway::dispatch::{CapabilityDispatch, ModelDispatch, ModelRequestCheck},
};
mod remote;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn refused(reason: GatewayRejection, code: &str) -> Fault {
    Fault::new(
        "gateway.candidateRejected",
        "Candidate does not support this inference request",
    )
    .param("reason", json!(reason))
    .param("cause", code)
}
pub fn rejection(error: &Fault) -> GatewayRejection {
    // A fault that carries no rejection reason did not come from a candidate check: the candidate counts as unready.
    serde_json::from_value(error.params["reason"].clone()).unwrap_or(GatewayRejection::Unready)
}
fn nativeFailure(error: Fault) -> Fault {
    let reason = if error.code.starts_with("model.native") {
        GatewayRejection::Continuation
    } else if error.code.contains("profile") {
        GatewayRejection::NativeProfile
    } else if error.code.contains("context") || error.code.starts_with("budget.") {
        GatewayRejection::Context
    } else if error.code.ends_with(".preflightUnsupported")
        || error.code == "driver.missing"
        || error.code.ends_with(".driverChanged")
    {
        GatewayRejection::Unready
    } else if error.code.contains("capability") {
        GatewayRejection::Capability
    } else {
        GatewayRejection::Parameters
    };
    refused(reason, &error.code)
}
fn common(
    target: &GatewayFrozenTarget,
    policy: &GatewayPolicy,
    requirements: &GatewayNativeRequirements,
) -> Result<()> {
    validate("GatewayFrozenTarget", &json!(target))
        .map_err(|_| invalid("Frozen candidate does not match the protocol"))?;
    validate("GatewayNativeRequirements", &json!(requirements)).map_err(invalid)?;
    validate("GatewayPolicy", &json!(policy)).map_err(invalid)?;
    let instance = instancePolicy(target);
    if !instance.enabled {
        return Err(refused(
            GatewayRejection::Disabled,
            "gateway.instanceDisabled",
        ));
    }
    if localityRank(&instance.locality) > localityRank(&policy.maximumLocality) {
        return Err(refused(GatewayRejection::Locality, "gateway.locality"));
    }
    // A policy belongs to an instance ID and serves every revision of it.
    if instance.instance.id != targetIdentity(target).instance.id {
        return Err(invalid("Candidate policy does not own its instance"));
    }
    Ok(())
}

/// Queue bounds of one fixed-target admission.
pub struct FixedQueue {
    pub maxQueueMs: u64,
    pub maxQueued: u64,
}
/// Admission terms of a fixed target: a binding, capability or instance that
/// no Route maps.
pub struct FixedAdmission {
    pub instancePolicy: GatewayInstancePolicy,
    pub policy: GatewayPolicy,
    /// The published instance policy revision, recorded in the route decision.
    pub published: Option<VersionRef>,
}
/// The fixed-target rule. The call is admitted to exactly its own instance:
/// one attempt, no alternative endpoint, and the instance's own locality as
/// the ceiling. An instance without a published policy is enabled and
/// classified `external`, the most restrictive locality.
pub fn fixedAdmission(
    instance: &VersionRef,
    published: Option<GatewayInstancePolicy>,
    queue: FixedQueue,
) -> FixedAdmission {
    let reference = published
        .as_ref()
        .map(|policy| version(&policy.id, policy.revision));
    // An instance without a published policy is admitted under the fixed rule stated above.
    let instancePolicy = published.unwrap_or_else(|| GatewayInstancePolicy {
        id: "fixed".into(),
        revision: 1,
        instance: instance.clone(),
        enabled: true,
        locality: GatewayLocality::External,
        quotaGroup: None,
        circuit: None,
        probe: None,
    });
    let policy = GatewayPolicy {
        id: "fixed".into(),
        revision: 1,
        maximumLocality: instancePolicy.locality.clone(),
        retry: GatewayRetryPolicy {
            maxAttempts: 1,
            allowFallback: false,
            backoffMs: None,
        },
        maxQueueMs: queue.maxQueueMs,
        maxQueued: queue.maxQueued,
    };
    FixedAdmission {
        instancePolicy,
        policy,
        published: reference,
    }
}

/// An owned request cannot be edited between measurement and generation.
/// Uses of a provider tool assumed for a cost quota when its declaration sets no limit.
pub const PROVIDER_TOOL_USES: u64 = 5;
pub struct PreparedModel {
    pub(crate) backend: Arc<dyn ModelDispatch>,
    pub(crate) scope: InferenceScope,
    pub(crate) originalRequest: Option<armillaryCore::gateway::operations::RemoteModelRequest>,
    pub(crate) messages: Vec<Message>,
    pub(crate) tools: Vec<ToolSpec>,
    pub(crate) check: ModelRequestCheck,
    pub(crate) inputDigest: String,
    pub(crate) target: GatewayTargetIdentity,
    pub(crate) policy: GatewayPolicy,
    pub(crate) frozen: GatewayFrozenTarget,
    pub(crate) requirements: GatewayNativeRequirements,
    pub(crate) measurement: std::sync::Mutex<Option<ContextMeasurement>>,
}
pub struct ModelInput<'a> {
    pub owner: InferenceOwner<'a>,
    pub messages: &'a [Message],
    pub tools: &'a [ToolSpec],
    pub remaining: u64,
}

/// Every candidate is checked by the same adapter-backed path. Rejections carry
/// stable reasons; raw provider parameters are never copied into error messages.
pub struct ModelPool {
    pub admissions: Vec<CandidateAdmission>,
    pub prepared: BTreeMap<String, PreparedModel>,
}
impl ModelPool {
    pub fn effectiveRequestDigests(&self) -> BTreeMap<String, String> {
        self.prepared
            .iter()
            .map(|(id, prepared)| (id.clone(), prepared.check.digest.clone()))
            .collect()
    }
}
pub fn admitModelRoute(
    backend: Arc<dyn ModelDispatch>,
    snapshot: &GatewayRouteSnapshot,
    input: ModelInput<'_>,
) -> Result<ModelPool> {
    validateSnapshot(snapshot)?;
    let mut pool = ModelPool {
        admissions: vec![],
        prepared: BTreeMap::new(),
    };
    for target in &snapshot.targets {
        let id = targetId(target).to_owned();
        let outcome = match target {
            GatewayFrozenTarget::Model(target) => PreparedModel::admit(
                backend.clone(),
                target,
                &snapshot.policy,
                &snapshot.route.requirements,
                ModelInput {
                    owner: input.owner,
                    messages: input.messages,
                    tools: input.tools,
                    remaining: input.remaining,
                },
            ),
            _ => Err(refused(GatewayRejection::Capability, "model.targetKind")),
        };
        let reason = match outcome {
            Ok(value) => {
                pool.prepared.insert(id.clone(), value);
                None
            }
            Err(error) => Some(rejection(&error)),
        };
        pool.admissions.push(CandidateAdmission {
            id,
            rejection: reason,
        });
    }
    Ok(pool)
}
impl PreparedModel {
    pub fn admit(
        backend: Arc<dyn ModelDispatch>,
        target: &GatewayFrozenModelTarget,
        policy: &GatewayPolicy,
        requirements: &GatewayNativeRequirements,
        input: ModelInput<'_>,
    ) -> Result<Self> {
        let frozen = GatewayFrozenTarget::Model(target.clone());
        common(&frozen, policy, requirements)?;
        let identity = targetIdentity(&frozen);
        let info = backend
            .driverInfo(&identity.driver)
            .map_err(nativeFailure)?;
        if info.digest != target.driverDigest {
            return Err(refused(GatewayRejection::Unready, "model.driverChanged"));
        }
        if requirements.embeddingFingerprint.is_some()
            || requirements.capabilities.iter().any(|capability| {
                !target.model.binding.capabilities.contains(capability)
                    || !info.manifest.capabilities.contains(capability)
            })
        {
            return Err(refused(GatewayRejection::Capability, "model.capability"));
        }
        if !requirements.profiles.is_empty()
            && identity
                .profile
                .as_ref()
                .is_none_or(|profile| !requirements.profiles.contains(profile))
        {
            return Err(refused(GatewayRejection::NativeProfile, "model.profile"));
        }
        if requirements
            .continuationFormats
            .iter()
            .any(|format| !info.nativeFormats.contains(format))
        {
            return Err(refused(
                GatewayRejection::Continuation,
                "model.nativeFormat",
            ));
        }
        if requirements
            .minimumContextTokens
            .is_some_and(|tokens| target.model.binding.contextTokens < tokens)
        {
            return Err(refused(GatewayRejection::Context, "model.contextCapacity"));
        }
        if matches!(input.owner, InferenceOwner::Call(_))
            && identity.profile.as_deref() == Some("background")
        {
            // A direct call has no Session to recover a background operation into.
            return Err(refused(GatewayRejection::NativeProfile, "model.profile"));
        }
        let scope = input
            .owner
            .withModel(&target.model.binding, &target.model.instance);
        let check = backend
            .checkRequest(
                &scope.inference(),
                input.messages,
                input.tools,
                input.remaining,
            )
            .map_err(nativeFailure)?;
        check.validate(input.remaining.min(target.model.binding.maxOutputTokens))?;
        if check.contextOutputTokens() > target.model.binding.contextTokens {
            return Err(refused(GatewayRejection::Context, "model.contextCapacity"));
        }
        let (originalRequest, inputDigest) = match input.owner {
            InferenceOwner::Session(context) => {
                let request = armillaryCore::inference::ModelRequest {
                    context,
                    messages: input.messages,
                    tools: input.tools,
                    remainingTokens: input.remaining,
                };
                (
                    (identity.profile.as_deref() == Some("background")).then(|| {
                        armillaryCore::gateway::operations::RemoteModelRequest::capture(request)
                    }),
                    request.digest(),
                )
            }
            InferenceOwner::Call(call) => (
                None,
                armillaryCore::stableJson::digest(&serde_json::json!({
                    "call": call.callId, "principal": call.principalId, "system": call.system,
                    "controls": call.controls, "messages": input.messages, "tools": input.tools,
                    "remaining": input.remaining,
                })),
            ),
        };
        let prepared = Self {
            backend,
            scope,
            originalRequest,
            messages: input.messages.to_vec(),
            tools: input.tools.to_vec(),
            check,
            inputDigest,
            target: identity,
            policy: policy.clone(),
            frozen,
            requirements: requirements.clone(),
            measurement: std::sync::Mutex::new(None),
        };
        prepared.recheck()?;
        Ok(prepared)
    }
    pub fn modelSelection(&self) -> Option<&armillaryCore::gateway::selection::ModelSelection> {
        self.scope.inference().gatewaySelection
    }
    /// The Session of a background operation; only a Session can own one.
    pub(crate) fn remoteSession(&self) -> Result<&SessionContext> {
        self.scope.session().ok_or_else(|| {
            Fault::new(
                "model.operationUnsupported",
                "Only a Session owns a background model operation",
            )
        })
    }
    pub fn target(&self) -> &GatewayTargetIdentity {
        &self.target
    }
    pub fn requestDigest(&self) -> &str {
        &self.inputDigest
    }
    pub fn effectiveRequestDigest(&self) -> &str {
        &self.check.digest
    }
    pub fn outputTokens(&self) -> u64 {
        self.check.outputTokens
    }
    /// The most uses of each priced kind of provider tool this request
    /// declares, by usage metric: the declaration's `max_uses`, or
    /// `PROVIDER_TOOL_USES` where the provider takes no limit.
    pub fn providerToolUses(&self) -> std::collections::BTreeMap<String, u64> {
        let context = self.scope.inference();
        let mut uses = std::collections::BTreeMap::new();
        if context.modelTools == armillaryCore::nativeTools::ModelToolMode::Disabled {
            return uses;
        }
        for tool in context.binding.parameters["tools"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let Some(fields) = tool.as_object() else {
                continue;
            };
            let name = fields
                .get("name")
                .or_else(|| fields.get("type"))
                .and_then(serde_json::Value::as_str)
                .or_else(|| fields.keys().next().map(String::as_str))
                .unwrap_or_default();
            let metric = if name.starts_with("web_search")
                || ["googleSearch", "google_search", "deepseek_web_search"].contains(&name)
            {
                "webSearch"
            } else if name.starts_with("web_fetch")
                || ["urlContext", "url_context", "deepseek_read_url"].contains(&name)
            {
                "webFetch"
            } else {
                continue;
            };
            let limit = fields
                .get("max_uses")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(PROVIDER_TOOL_USES);
            *uses.entry(metric.to_owned()).or_default() += limit;
        }
        uses
    }
    pub(crate) fn recheck(&self) -> Result<()> {
        if self.backend.driverInfo(&self.target.driver)?.digest != self.target.driverDigest
            || self.backend.checkRequest(
                &self.scope.inference(),
                &self.messages,
                &self.tools,
                self.check.outputTokens,
            )? != self.check
        {
            return Err(Fault::new(
                "gateway.requestChanged",
                "Native request or driver changed after admission",
            ));
        }
        Ok(())
    }
}

pub struct PreparedCapability {
    pub(crate) backend: Arc<dyn CapabilityDispatch>,
    pub(crate) resolved: ResolvedCapability,
    pub(crate) context: Option<SessionContext>,
    pub(crate) cancel: CancellationToken,
    pub(crate) input: serde_json::Value,
    pub(crate) digest: String,
    pub(crate) inputDigest: String,
    pub(crate) target: GatewayTargetIdentity,
    pub(crate) policy: GatewayPolicy,
    pub(crate) frozen: GatewayFrozenTarget,
    pub(crate) requirements: GatewayNativeRequirements,
}
pub struct CapabilityInput<'a> {
    pub context: Option<&'a SessionContext>,
    pub cancel: &'a CancellationToken,
    pub value: &'a serde_json::Value,
}
pub struct CapabilityPool {
    pub admissions: Vec<CandidateAdmission>,
    pub prepared: BTreeMap<String, PreparedCapability>,
}
impl CapabilityPool {
    pub fn effectiveRequestDigests(&self) -> BTreeMap<String, String> {
        self.prepared
            .iter()
            .map(|(id, prepared)| (id.clone(), prepared.digest.clone()))
            .collect()
    }
}
pub fn admitCapabilityRoute(
    backend: Arc<dyn CapabilityDispatch>,
    snapshot: &GatewayRouteSnapshot,
    input: CapabilityInput<'_>,
) -> Result<CapabilityPool> {
    validateSnapshot(snapshot)?;
    let mut pool = CapabilityPool {
        admissions: vec![],
        prepared: BTreeMap::new(),
    };
    for target in &snapshot.targets {
        let id = targetId(target).to_owned();
        let outcome = match target {
            GatewayFrozenTarget::Capability(target) => PreparedCapability::admit(
                backend.clone(),
                target,
                &snapshot.policy,
                &snapshot.route.requirements,
                CapabilityInput {
                    context: input.context,
                    cancel: input.cancel,
                    value: input.value,
                },
            ),
            _ => Err(refused(
                GatewayRejection::Capability,
                "capability.targetKind",
            )),
        };
        let reason = match outcome {
            Ok(value) => {
                pool.prepared.insert(id.clone(), value);
                None
            }
            Err(error) => Some(rejection(&error)),
        };
        pool.admissions.push(CandidateAdmission {
            id,
            rejection: reason,
        });
    }
    Ok(pool)
}
impl PreparedCapability {
    pub fn admit(
        backend: Arc<dyn CapabilityDispatch>,
        target: &GatewayFrozenCapabilityTarget,
        policy: &GatewayPolicy,
        requirements: &GatewayNativeRequirements,
        input: CapabilityInput<'_>,
    ) -> Result<Self> {
        let frozen = GatewayFrozenTarget::Capability(target.clone());
        common(&frozen, policy, requirements)?;
        let identity = targetIdentity(&frozen);
        let resolved = &target.capability;
        let info = backend
            .driverInfo(&identity.driver)
            .map_err(nativeFailure)?;
        if info.digest != resolved.driverDigest {
            return Err(refused(
                GatewayRejection::Unready,
                "capability.driverChanged",
            ));
        }
        if requirements.capabilities.iter().any(|capability| {
            capability != &resolved.capability.id
                || !info.manifest.capabilities.contains(capability)
        }) {
            return Err(refused(GatewayRejection::Capability, "capability.mismatch"));
        }
        if !requirements.profiles.is_empty()
            || !requirements.continuationFormats.is_empty()
            || requirements.minimumContextTokens.is_some()
        {
            return Err(refused(
                GatewayRejection::NativeProfile,
                "capability.modelRequirement",
            ));
        }
        if requirements
            .embeddingFingerprint
            .as_ref()
            .is_some_and(|fingerprint| identity.embeddingFingerprint.as_ref() != Some(fingerprint))
        {
            return Err(refused(
                GatewayRejection::EmbeddingFingerprint,
                "memory.indexInvalid",
            ));
        }
        let digest = backend
            .checkRequest(resolved, input.value, input.context.is_none())
            .map_err(nativeFailure)?;
        Ok(Self {
            backend,
            resolved: resolved.clone(),
            context: input.context.cloned(),
            cancel: input
                .context
                .map(|context| context.control.cancel.clone())
                // A call outside a Session has no Run control; it is cancelled by its own token.
                .unwrap_or_else(|| input.cancel.clone()),
            input: input.value.clone(),
            digest,
            inputDigest: armillaryCore::stableJson::digest(
                &json!({"context":input.context.map(|context|(&context.snapshot,&context.sessionId,&context.runId,&context.workspaceId)),"input":input.value}),
            ),
            target: identity,
            policy: policy.clone(),
            frozen,
            requirements: requirements.clone(),
        })
    }
    pub fn target(&self) -> &GatewayTargetIdentity {
        &self.target
    }
    pub fn requestDigest(&self) -> &str {
        &self.inputDigest
    }
    pub fn effectiveRequestDigest(&self) -> &str {
        &self.digest
    }
    pub(crate) fn recheck(&self) -> Result<()> {
        if self.backend.driverInfo(&self.target.driver)?.digest != self.target.driverDigest
            || self
                .backend
                .checkRequest(&self.resolved, &self.input, self.context.is_none())?
                != self.digest
        {
            return Err(Fault::new(
                "gateway.requestChanged",
                "Capability request or driver changed after admission",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nativeFailureNamesTheRejectionOfEachFaultFamily() {
        let expected = [
            ("model.nativeContinuation", GatewayRejection::Continuation),
            ("model.preflightUnsupported", GatewayRejection::Unready),
            ("capability.preflightUnsupported", GatewayRejection::Unready),
            ("capability.driverChanged", GatewayRejection::Unready),
            ("driver.missing", GatewayRejection::Unready),
            ("capability.unavailable", GatewayRejection::Capability),
            ("budget.exhausted", GatewayRejection::Context),
            ("request.invalid", GatewayRejection::Parameters),
        ];
        for (code, reason) in expected {
            let fault = nativeFailure(Fault::new(code, "refused"));
            assert_eq!(fault.params["reason"], json!(reason), "{code}");
        }
    }
}
