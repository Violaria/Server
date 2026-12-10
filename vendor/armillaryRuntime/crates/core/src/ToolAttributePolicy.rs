//! Reading and building the attributes a tool definition carries. Policy reads
//! these declarations from the definition; no policy names a tool.
use crate::{Fault, Result};
use ArmillaryProtocol::{
    SideEffect, ToolApproval, ToolApprovalKind, ToolAttributes, ToolScope, WorkflowRetrySafety,
};

/// A tool presented under `displayKey` that is captured, approved as its
/// Recipe says, grantable everywhere and recorded by its caller only. A call
/// that names no pinned definition is recorded with these under its own name.
pub fn plain(displayKey: &str) -> ToolAttributes {
    declared(displayKey, ToolApprovalKind::Effect, ToolScope::Both)
}
/// `approval` is `never` for a read that no Recipe needs to gate, even when its
/// outcome is reconciled, and `effect` for a tool gated when the Recipe lists it.
pub fn declared(displayKey: &str, approval: ToolApprovalKind, scope: ToolScope) -> ToolAttributes {
    ToolAttributes {
        displayKey: displayKey.into(),
        approval: ToolApproval {
            kind: approval,
            fault: None,
        },
        scope,
        capture: true,
        selfRecorded: false,
        retrySafety: None,
        isolation: None,
    }
}
/// A tool that a Recipe allowing it must also list for approval. `fault` is
/// the code a Recipe or call without that approval is refused with.
pub fn alwaysApproved(displayKey: &str, fault: &str, scope: ToolScope) -> ToolAttributes {
    ToolAttributes {
        approval: ToolApproval {
            kind: ToolApprovalKind::Always,
            fault: Some(fault.into()),
        },
        ..declared(displayKey, ToolApprovalKind::Always, scope)
    }
}
/// What a tool configured from outside declares: its `sideEffect` alone
/// decides whether a Recipe may gate it.
pub fn byEffect(displayKey: &str, effect: &SideEffect) -> ToolAttributes {
    let approval = if *effect == SideEffect::None {
        ToolApprovalKind::Never
    } else {
        ToolApprovalKind::Effect
    };
    declared(displayKey, approval, ToolScope::Both)
}

pub trait ToolAttributeRules: Sized {
    /// The same declaration for a tool whose calls and results stay out of
    /// verbatim memory capture.
    fn uncaptured(self) -> Self;
    /// The same declaration for a tool that keeps its own durable, idempotent
    /// record of each call under the identity of the execution that made it.
    /// Such a call is recovered from that record: a caller does not scope its
    /// id again, and in a delegated execution its effect waits for no prepared
    /// preview and no approval the Recipe does not list.
    fn selfRecorded(self) -> Self;
    /// The same declaration for a read that a workflow may repeat after a
    /// confirmed failure: calling it again has no effect beyond the read.
    fn readOnlyRetry(self) -> Self;
    /// Whether a delegated execution must hold a prepared preview and a live
    /// approval before it dispatches a call with this `effect`.
    fn gatesDelegatedEffect(&self, effect: &SideEffect) -> bool;
    /// Whether a workflow node that may cause effects must find the tool
    /// listed for approval before it selects it with this `effect`.
    fn gatesNodeEffect(&self, effect: &SideEffect) -> bool;
    /// Refuses a tool that always needs approval when `approved` does not list it.
    fn requireApproval(&self, name: &str, approved: &[String]) -> Result<()>;
    /// Refuses a tool a delegated Agent may not be granted.
    fn requireDelegable(&self, name: &str) -> Result<()>;
}
impl ToolAttributeRules for ToolAttributes {
    fn uncaptured(mut self) -> Self {
        self.capture = false;
        self
    }
    fn selfRecorded(mut self) -> Self {
        self.selfRecorded = true;
        self
    }
    fn readOnlyRetry(mut self) -> Self {
        self.retrySafety = Some(WorkflowRetrySafety::ReadOnly);
        self
    }
    fn gatesDelegatedEffect(&self, effect: &SideEffect) -> bool {
        *effect != SideEffect::None && !self.selfRecorded
    }
    fn gatesNodeEffect(&self, effect: &SideEffect) -> bool {
        *effect != SideEffect::None && self.approval.kind != ToolApprovalKind::Never
    }
    fn requireApproval(&self, name: &str, approved: &[String]) -> Result<()> {
        if self.approval.kind != ToolApprovalKind::Always
            || approved.iter().any(|approvedName| approvedName == name)
        {
            return Ok(());
        }
        let fault = self
            .approval
            .fault
            .as_deref()
            .expect("an always-approved tool names its fault");
        Err(Fault::new(fault, "This tool requires explicit approval").param("tool", name))
    }
    fn requireDelegable(&self, name: &str) -> Result<()> {
        if self.scope == ToolScope::Main {
            return Err(Fault::new(
                "agent.permission",
                "This tool acts on main-Session state and cannot be granted to an Agent",
            )
            .param("tool", name));
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn anAlwaysApprovedToolIsRefusedWithItsOwnFaultUnlessListed() {
        let tool = alwaysApproved("command", "permission.execApproval", ToolScope::Both);
        assert_eq!(
            tool.requireApproval("Exec", &[]).unwrap_err().code,
            "permission.execApproval"
        );
        tool.requireApproval("Exec", &["Exec".into()]).unwrap();
        plain("Read").requireApproval("Read", &[]).unwrap();
    }

    #[test]
    fn onlyMainScopedToolsAreWithheldFromAgents() {
        let main = declared("skill", ToolApprovalKind::Never, ToolScope::Main);
        assert_eq!(
            main.requireDelegable("Skill").unwrap_err().code,
            "agent.permission"
        );
        plain("Read").requireDelegable("Read").unwrap();
        assert!(!main.clone().uncaptured().capture);
    }

    #[test]
    fn onlyEffectsWithoutAnOwnRecordAreGatedInDelegatedExecutions() {
        let write = plain("Write");
        assert!(write.gatesDelegatedEffect(&SideEffect::Reconcile));
        assert!(!write.gatesDelegatedEffect(&SideEffect::None));
        let control =
            declared("agent.start", ToolApprovalKind::Effect, ToolScope::Both).selfRecorded();
        assert!(!control.gatesDelegatedEffect(&SideEffect::Idempotent));
    }

    #[test]
    fn aNodeEffectIsGatedUnlessItsToolNeverNeedsApproval() {
        let control =
            declared("agent.start", ToolApprovalKind::Effect, ToolScope::Both).selfRecorded();
        assert!(control.gatesNodeEffect(&SideEffect::Idempotent));
        let research = declared("research.search", ToolApprovalKind::Never, ToolScope::Both)
            .uncaptured()
            .selfRecorded();
        assert!(!research.gatesNodeEffect(&SideEffect::Reconcile));
        assert!(!plain("Read").gatesNodeEffect(&SideEffect::None));
    }

    #[test]
    fn onlyAnExplicitDeclarationAllowsRetry() {
        assert_eq!(plain("Read").retrySafety, None);
        assert_eq!(byEffect("mcp.read", &SideEffect::None).retrySafety, None);
        assert_eq!(
            plain("Read").readOnlyRetry().retrySafety,
            Some(WorkflowRetrySafety::ReadOnly)
        );
    }
}
