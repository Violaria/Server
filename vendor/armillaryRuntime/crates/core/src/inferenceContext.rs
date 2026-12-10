//! What one model inference needs, apart from its messages and tools: the
//! model it targets, the control values it compiles, the worker's control,
//! and the owner it belongs to. Drivers read only this; what is particular to
//! a Session reaches them through the owner.
use crate::{
    Control, SessionContext, gateway::selection::ModelSelection, modelControls::ControlValues,
    nativeTools::ModelToolMode,
};
use armillaryProtocol::{BackendInstance, ModelBinding, NativeToolPermission};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub struct InferenceContext<'a> {
    pub binding: &'a ModelBinding,
    pub instance: &'a BackendInstance,
    /// Client control values; absent ones take the Recipe defaults.
    pub controls: Option<&'a ControlValues>,
    /// Internal purpose restriction; auxiliary inference cannot invoke provider tools.
    pub modelTools: ModelToolMode,
    /// Host-owned candidate choice, never accepted from client or model JSON.
    pub gatewaySelection: Option<&'a ModelSelection>,
    pub control: &'a Arc<Control>,
    pub owner: InferenceOwner<'a>,
}

/// Whom an inference belongs to. The owner decides the system preamble, the
/// identity native responses record, and where their artifacts are kept.
#[derive(Clone, Copy)]
pub enum InferenceOwner<'a> {
    Session(&'a SessionContext),
    Call(&'a CallContext),
}

/// A client's direct model call: the principal and call it belongs to, the
/// candidate model chosen for it, its control values and system text.
#[derive(Clone)]
pub struct CallContext {
    pub principalId: String,
    pub callId: String,
    pub binding: ModelBinding,
    pub instance: BackendInstance,
    pub controls: Option<ControlValues>,
    pub system: Option<String>,
    pub control: Arc<Control>,
    /// The JSON Schema the call's output must satisfy.
    pub outputSchema: Option<serde_json::Value>,
    /// The completed calls this call continues, oldest first; their native
    /// responses may be replayed in this call.
    pub lineage: Vec<String>,
}

impl CallContext {
    /// The inference context of this call's model.
    pub fn inference(&self) -> InferenceContext<'_> {
        InferenceContext {
            binding: &self.binding,
            instance: &self.instance,
            controls: self.controls.as_ref(),
            modelTools: ModelToolMode::Authorized,
            gatewaySelection: None,
            control: &self.control,
            owner: InferenceOwner::Call(self),
        }
    }
}

/// An inference owner kept beyond the borrow it was admitted with, holding
/// the candidate model the gateway admitted.
#[derive(Clone)]
pub enum InferenceScope {
    Session(Box<SessionContext>),
    Call(Box<CallContext>),
}

impl InferenceOwner<'_> {
    /// This owner with `binding` and `instance` as its model.
    pub fn withModel(&self, binding: &ModelBinding, instance: &BackendInstance) -> InferenceScope {
        match *self {
            InferenceOwner::Session(session) => {
                let mut session = Box::new(session.clone());
                session.snapshot.binding = binding.clone();
                session.snapshot.instance = instance.clone();
                InferenceScope::Session(session)
            }
            InferenceOwner::Call(call) => {
                let mut call = Box::new(call.clone());
                call.binding = binding.clone();
                call.instance = instance.clone();
                InferenceScope::Call(call)
            }
        }
    }
    /// The inference context of the owner's own model.
    pub fn inference(&self) -> InferenceContext<'_> {
        match *self {
            InferenceOwner::Session(session) => session.inference(),
            InferenceOwner::Call(call) => call.inference(),
        }
    }
}

impl InferenceScope {
    pub fn owner(&self) -> InferenceOwner<'_> {
        match self {
            InferenceScope::Session(session) => InferenceOwner::Session(session),
            InferenceScope::Call(call) => InferenceOwner::Call(call),
        }
    }
    pub fn inference(&self) -> InferenceContext<'_> {
        match self {
            InferenceScope::Session(session) => session.inference(),
            InferenceScope::Call(call) => call.inference(),
        }
    }
    pub fn session(&self) -> Option<&SessionContext> {
        match self {
            InferenceScope::Session(session) => Some(session),
            InferenceScope::Call(_) => None,
        }
    }
}

impl InferenceContext<'_> {
    /// The Session an inference belongs to, if a Session owns it.
    pub fn session(&self) -> Option<&SessionContext> {
        match self.owner {
            InferenceOwner::Session(session) => Some(session),
            InferenceOwner::Call(_) => None,
        }
    }
    /// The execution a native response records as its origin.
    pub fn execution(&self) -> &str {
        match self.owner {
            InferenceOwner::Session(session) => &session.runId,
            InferenceOwner::Call(call) => &call.callId,
        }
    }
    /// The JSON Schema the output must satisfy, which a direct call may state.
    pub fn outputSchema(&self) -> Option<&serde_json::Value> {
        match self.owner {
            InferenceOwner::Session(_) => None,
            InferenceOwner::Call(call) => call.outputSchema.as_ref(),
        }
    }
    /// The system text that precedes the conversation.
    pub fn system(&self) -> Option<&str> {
        match self.owner {
            InferenceOwner::Session(session) => session
                .snapshot
                .prompts
                .get("system")
                .map(|prompt| prompt.content.as_str()),
            InferenceOwner::Call(call) => call.system.as_deref(),
        }
    }
    /// Whether this owner lets the model invoke provider tool `tool` of `driver`.
    /// A Session authorizes tools through its Agent Recipe; a direct call runs
    /// the tools its Model Recipe enables.
    pub fn authorizesNativeTool(&self, driver: &str, tool: &serde_json::Value) -> bool {
        match self.owner {
            InferenceOwner::Session(session) => session
                .snapshot
                .recipe
                .permissions
                .nativeTools
                .iter()
                .flatten()
                .any(|permission: &NativeToolPermission| {
                    permission.driver == *driver && *tool == permission.tool
                }),
            InferenceOwner::Call(_) => true,
        }
    }
    /// Whether this inference may read an artifact of `owner`: its own, or a
    /// predecessor's when a call continues earlier calls.
    pub fn ownsArtifact(&self, owner: &armillaryProtocol::ArtifactOwner) -> bool {
        match self.owner {
            InferenceOwner::Session(session) => {
                *owner == crate::sessionArtifacts(&session.sessionId)
            }
            InferenceOwner::Call(call) => {
                owner.kind == "call"
                    && (owner.id == call.callId || call.lineage.contains(&owner.id))
            }
        }
    }
    /// The owner of the artifacts native responses and media are kept in.
    pub fn artifactOwner(&self) -> armillaryProtocol::ArtifactOwner {
        match self.owner {
            InferenceOwner::Session(session) => crate::sessionArtifacts(&session.sessionId),
            InferenceOwner::Call(call) => crate::callArtifacts(&call.callId),
        }
    }
}

impl SessionContext {
    /// The inference context of this Session's frozen model.
    pub fn inference(&self) -> InferenceContext<'_> {
        InferenceContext {
            binding: &self.snapshot.binding,
            instance: &self.snapshot.instance,
            controls: self.modelControls.as_ref(),
            modelTools: self.modelTools,
            gatewaySelection: self.gatewaySelection.as_deref(),
            control: &self.control,
            owner: InferenceOwner::Session(self),
        }
    }
}
