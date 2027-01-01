//! What one model inference needs, apart from its messages and tools: the
//! model it targets, the control values it compiles, the worker's control,
//! and the owner it belongs to. Drivers read only this; what is particular to
//! a Session reaches them through the owner.
use crate::{
    Control, Gateway::Selection::ModelSelection, ModelControls::ControlValues,
    NativeTools::ModelToolMode, SessionContext,
};
use ArmillaryProtocol::{BackendInstance, ModelBinding, NativeToolPermission};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub struct InferenceContext<'a> {
    /// A context sizing pass must not consume single-use inputs.
    pub Measuring: bool,
    pub Binding: &'a ModelBinding,
    pub Instance: &'a BackendInstance,
    /// Client control values; absent ones take the Recipe defaults.
    pub Controls: Option<&'a ControlValues>,
    /// Internal purpose restriction; auxiliary inference cannot invoke provider tools.
    pub ModelTools: ModelToolMode,
    /// Host-owned candidate choice, never accepted from client or model JSON.
    pub GatewaySelection: Option<&'a ModelSelection>,
    pub Control: &'a Arc<Control>,
    pub Owner: InferenceOwner<'a>,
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
    pub Via: Vec<String>,
    pub AllowedNativeTools: Option<Vec<NativeToolPermission>>,
    pub PrincipalId: String,
    pub CallId: String,
    pub Binding: ModelBinding,
    pub Instance: BackendInstance,
    pub Controls: Option<ControlValues>,
    pub System: Option<String>,
    pub Control: Arc<Control>,
    /// The JSON Schema the call's output must satisfy.
    pub OutputSchema: Option<serde_json::Value>,
    /// The completed calls this call continues, oldest first; their native
    /// responses may be replayed in this call.
    pub Lineage: Vec<String>,
}

impl CallContext {
    /// The inference context of this call's model.
    pub fn Inference(&self) -> InferenceContext<'_> {
        InferenceContext {
            Measuring: false,
            Binding: &self.Binding,
            Instance: &self.Instance,
            Controls: self.Controls.as_ref(),
            ModelTools: ModelToolMode::Authorized,
            GatewaySelection: None,
            Control: &self.Control,
            Owner: InferenceOwner::Call(self),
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
    pub fn WithModel(&self, Binding: &ModelBinding, Instance: &BackendInstance) -> InferenceScope {
        match *self {
            InferenceOwner::Session(Session) => {
                let mut Session = Box::new(Session.clone());
                Session.Snapshot.Binding = Binding.clone();
                Session.Snapshot.Instance = Instance.clone();
                InferenceScope::Session(Session)
            }
            InferenceOwner::Call(Call) => {
                let mut Call = Box::new(Call.clone());
                Call.Binding = Binding.clone();
                Call.Instance = Instance.clone();
                InferenceScope::Call(Call)
            }
        }
    }
    /// The inference context of the owner's own model.
    pub fn Inference(&self) -> InferenceContext<'_> {
        match *self {
            InferenceOwner::Session(Session) => Session.Inference(),
            InferenceOwner::Call(Call) => Call.Inference(),
        }
    }
}

impl InferenceScope {
    pub fn Owner(&self) -> InferenceOwner<'_> {
        match self {
            InferenceScope::Session(Session) => InferenceOwner::Session(Session),
            InferenceScope::Call(Call) => InferenceOwner::Call(Call),
        }
    }
    pub fn Inference(&self) -> InferenceContext<'_> {
        match self {
            InferenceScope::Session(Session) => Session.Inference(),
            InferenceScope::Call(Call) => Call.Inference(),
        }
    }
    pub fn BoundSession(&self) -> Option<&SessionContext> {
        match self {
            InferenceScope::Session(Session) => Some(Session),
            InferenceScope::Call(_) => None,
        }
    }
}

impl InferenceContext<'_> {
    /// The Session an inference belongs to, if a Session owns it.
    pub fn Session(&self) -> Option<&SessionContext> {
        match self.Owner {
            InferenceOwner::Session(Session) => Some(Session),
            InferenceOwner::Call(_) => None,
        }
    }
    /// The execution a native response records as its origin.
    pub fn Execution(&self) -> &str {
        match self.Owner {
            InferenceOwner::Session(Session) => &Session.RunId,
            InferenceOwner::Call(Call) => &Call.CallId,
        }
    }
    /// The JSON Schema the output must satisfy, which a direct call may state.
    pub fn OutputSchema(&self) -> Option<&serde_json::Value> {
        match self.Owner {
            InferenceOwner::Session(_) => None,
            InferenceOwner::Call(Call) => Call.OutputSchema.as_ref(),
        }
    }
    /// The system text that precedes the conversation.
    pub fn System(&self) -> Option<&str> {
        match self.Owner {
            InferenceOwner::Session(Session) => Session
                .Snapshot
                .Prompts
                .get("System")
                .map(|Prompt| Prompt.Content.as_str()),
            InferenceOwner::Call(Call) => Call.System.as_deref(),
        }
    }
    /// Whether this owner lets the model invoke provider tool `tool` of `driver`.
    /// A Session authorizes tools through its Agent Recipe; a direct call runs
    /// the tools its Model Recipe enables.
    pub fn AuthorizesNativeTool(&self, Driver: &str, Tool: &serde_json::Value) -> bool {
        match self.Owner {
            InferenceOwner::Session(Session) => Session
                .Snapshot
                .Recipe
                .Permissions
                .NativeTools
                .iter()
                .flatten()
                .any(|Permission: &NativeToolPermission| {
                    Permission.Driver == *Driver && *Tool == Permission.Tool
                }),
            InferenceOwner::Call(Call) => Call.AllowedNativeTools.as_ref().is_none_or(|Allowed| {
                Allowed
                    .iter()
                    .any(|P| P.Driver == Driver && P.Tool == *Tool)
            }),
        }
    }
    /// Whether this inference may read an artifact of `owner`: its own, or a
    /// predecessor's when a call continues earlier calls.
    pub fn OwnsArtifact(&self, Owner: &ArmillaryProtocol::ArtifactOwner) -> bool {
        match self.Owner {
            InferenceOwner::Session(Session) => {
                *Owner == crate::SessionArtifacts(&Session.SessionId)
            }
            InferenceOwner::Call(Call) => {
                Owner.Kind == "Call"
                    && (Owner.Id == Call.CallId || Call.Lineage.contains(&Owner.Id))
            }
        }
    }
    /// The owner of the artifacts native responses and media are kept in.
    pub fn ArtifactOwner(&self) -> ArmillaryProtocol::ArtifactOwner {
        match self.Owner {
            InferenceOwner::Session(Session) => crate::SessionArtifacts(&Session.SessionId),
            InferenceOwner::Call(Call) => crate::CallArtifacts(&Call.CallId),
        }
    }
}

impl SessionContext {
    /// The inference context of this Session's frozen model.
    pub fn Inference(&self) -> InferenceContext<'_> {
        InferenceContext {
            Measuring: false,
            Binding: &self.Snapshot.Binding,
            Instance: &self.Snapshot.Instance,
            Controls: self.ModelControls.as_ref(),
            ModelTools: self.ModelTools,
            GatewaySelection: self.GatewaySelection.as_deref(),
            Control: &self.Control,
            Owner: InferenceOwner::Session(self),
        }
    }
}
